import { UserManager, WebStorageStateStore } from 'oidc-client-ts';
import type { OidcRuntimeConfig } from '../config/runtimeConfig';
import {
  buildSessionKey,
  inspectAccessTokenForHints,
  type AuthProviderAdapter,
  type AuthSession,
} from './types';

/**
 * Pure in-memory Storage implementation so OIDC access tokens are never written
 * to browser localStorage or sessionStorage by default (Decision AE-1).
 */
class InMemoryStorage implements Storage {
  private readonly store = new Map<string, string>();

  get length(): number {
    return this.store.size;
  }

  clear(): void {
    this.store.clear();
  }

  getItem(key: string): string | null {
    return this.store.get(key) ?? null;
  }

  key(index: number): string | null {
    return Array.from(this.store.keys())[index] ?? null;
  }

  removeItem(key: string): void {
    this.store.delete(key);
  }

  setItem(key: string, value: string): void {
    this.store.set(key, value);
  }
}

export class OidcPkceAuthProvider implements AuthProviderAdapter {
  readonly mode = 'oidc_pkce' as const;
  private readonly manager: UserManager;
  private readonly memoryStorage = new InMemoryStorage();
  private epoch = 0;

  constructor(cfg: OidcRuntimeConfig) {
    this.manager = new UserManager({
      authority: cfg.authority,
      client_id: cfg.client_id,
      redirect_uri: cfg.redirect_uri,
      post_logout_redirect_uri: cfg.post_logout_redirect_uri,
      response_type: 'code',
      scope: cfg.scope,
      extraQueryParams: cfg.audience ? { audience: cfg.audience } : undefined,
      userStore: new WebStorageStateStore({ store: this.memoryStorage }),
      // PKCE transient state uses ephemeral memory store where supported; never persist tokens in localStorage.
      stateStore: new WebStorageStateStore({ store: this.memoryStorage }),
      automaticSilentRenew: false,
      loadUserInfo: false,
    });
  }

  private toSession(accessToken: string): AuthSession {
    const principal = inspectAccessTokenForHints(accessToken);
    this.epoch += 1;
    return {
      sessionKey: buildSessionKey(principal, this.epoch),
      principal,
    };
  }

  async init(): Promise<AuthSession | null> {
    const user = await this.manager.getUser();
    if (!user || user.expired || !user.access_token) {
      return null;
    }
    return this.toSession(user.access_token);
  }

  async getAccessToken(): Promise<string | null> {
    const user = await this.manager.getUser();
    if (!user || user.expired || !user.access_token) {
      return null;
    }
    // Defensive check: ensure an ID token is never sent as Bearer access token.
    inspectAccessTokenForHints(user.access_token);
    return user.access_token;
  }

  async signIn(): Promise<AuthSession | null> {
    await this.manager.signinRedirect();
    return null;
  }

  async handleCallback(): Promise<AuthSession | null> {
    const user = await this.manager.signinRedirectCallback();
    if (!user.access_token) {
      throw new Error('OIDC token response did not include an access_token');
    }
    return this.toSession(user.access_token);
  }

  async signOut(): Promise<void> {
    await this.manager.removeUser();
    this.memoryStorage.clear();
    this.epoch += 1;
  }
}
