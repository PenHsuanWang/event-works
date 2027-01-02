import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { OperationsApiClient } from '../api/client';
import type { PortalRuntimeConfig } from '../config/runtimeConfig';
import { SessionBearerAuthProvider } from './bearerProvider';
import { OidcPkceAuthProvider } from './oidcProvider';
import type { AuthProviderAdapter, AuthSession } from './types';

export interface AuthContextValue {
  mode: 'oidc_pkce' | 'session_bearer';
  initializing: boolean;
  session: AuthSession | null;
  authError: string | null;
  apiClient: OperationsApiClient;
  signIn: (bearerToken?: string) => Promise<void>;
  completeOidcCallback: () => Promise<void>;
  signOut: () => Promise<void>;
  handleUnauthorized: () => void;
}

const AuthContext = createContext<AuthContextValue | null>(null);

export interface AuthProviderProps {
  config: PortalRuntimeConfig;
  adapterOverride?: AuthProviderAdapter;
  apiBaseUrl?: string;
  children: ReactNode;
}

export function AuthProvider({
  config,
  adapterOverride,
  apiBaseUrl,
  children,
}: AuthProviderProps) {
  const queryClient = useQueryClient();
  const adapter = useMemo<AuthProviderAdapter>(() => {
    if (adapterOverride) {
      return adapterOverride;
    }
    if (config.auth_mode === 'oidc_pkce') {
      if (!config.oidc) {
        throw new Error('OIDC config is required for oidc_pkce mode');
      }
      return new OidcPkceAuthProvider(config.oidc);
    }
    return new SessionBearerAuthProvider();
  }, [adapterOverride, config]);

  const [initializing, setInitializing] = useState(true);
  const [session, setSession] = useState<AuthSession | null>(null);
  const [authError, setAuthError] = useState<string | null>(null);

  const purgeSessionCache = useCallback(() => {
    void queryClient.cancelQueries();
    queryClient.clear();
  }, [queryClient]);

  const applySession = useCallback(
    (next: AuthSession | null) => {
      setSession((prev) => {
        const prevIdentity = prev ? `${prev.principal.issuer}|${prev.principal.subject}` : null;
        const nextIdentity = next ? `${next.principal.issuer}|${next.principal.subject}` : null;
        if (prevIdentity !== nextIdentity) {
          purgeSessionCache();
        }
        return next;
      });
    },
    [purgeSessionCache],
  );

  const handleUnauthorized = useCallback(() => {
    void adapter.signOut();
    purgeSessionCache();
    setSession(null);
    setAuthError('Your session expired or was rejected (HTTP 401). Please sign in again.');
  }, [adapter, purgeSessionCache]);

  const apiClient = useMemo(
    () =>
      new OperationsApiClient({
        baseUrl: apiBaseUrl,
        getAccessToken: () => adapter.getAccessToken(),
        onUnauthorized: handleUnauthorized,
      }),
    [adapter, apiBaseUrl, handleUnauthorized],
  );

  useEffect(() => {
    let cancelled = false;
    adapter
      .init()
      .then((initialSession) => {
        if (!cancelled) {
          applySession(initialSession);
          setInitializing(false);
        }
      })
      .catch((err: unknown) => {
        if (!cancelled) {
          setAuthError(err instanceof Error ? err.message : 'Authentication initialization failed');
          setInitializing(false);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [adapter, applySession]);

  const signIn = useCallback(
    async (bearerToken?: string) => {
      setAuthError(null);
      try {
        const next = await adapter.signIn(bearerToken);
        if (next) {
          applySession(next);
        }
      } catch (err: unknown) {
        setAuthError(err instanceof Error ? err.message : 'Sign-in failed');
        throw err;
      }
    },
    [adapter, applySession],
  );

  const inflightCallbackRef = useRef<{ url: string; promise: Promise<void> } | null>(null);

  const completeOidcCallback = useCallback(async () => {
    if (!adapter.handleCallback) {
      return;
    }
    const currentUrl = typeof window !== 'undefined' ? window.location.href : '';
    if (inflightCallbackRef.current && inflightCallbackRef.current.url === currentUrl) {
      return inflightCallbackRef.current.promise;
    }
    setAuthError(null);
    const promise = (async () => {
      try {
        const next = await adapter.handleCallback!();
        applySession(next);
      } finally {
        if (inflightCallbackRef.current?.url === currentUrl) {
          inflightCallbackRef.current = null;
        }
      }
    })();
    inflightCallbackRef.current = { url: currentUrl, promise };
    return promise;
  }, [adapter, applySession]);

  const signOut = useCallback(async () => {
    inflightCallbackRef.current = null;
    setAuthError(null);
    await adapter.signOut();
    applySession(null);
  }, [adapter, applySession]);

  const value = useMemo<AuthContextValue>(
    () => ({
      mode: adapter.mode,
      initializing,
      session,
      authError,
      apiClient,
      signIn,
      completeOidcCallback,
      signOut,
      handleUnauthorized,
    }),
    [
      adapter.mode,
      initializing,
      session,
      authError,
      apiClient,
      signIn,
      completeOidcCallback,
      signOut,
      handleUnauthorized,
    ],
  );

  return <AuthContext.Provider value={value}>{children}</AuthContext.Provider>;
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) {
    throw new Error('useAuth must be used within an AuthProvider');
  }
  return ctx;
}
