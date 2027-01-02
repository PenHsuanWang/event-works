import { StrictMode } from 'react';
import { render, screen, waitFor } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';
import { MemoryRouter, Route, Routes } from 'react-router';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { createPortalQueryClient } from '../../../src/app/queryClient';
import { AuthProvider } from '../../../src/auth/AuthContext';
import {
  OIDC_TX_STATE_PREFIX,
  OidcPkceAuthProvider,
  SessionTransactionStateStore,
} from '../../../src/auth/oidcProvider';
import type { AuthProviderAdapter } from '../../../src/auth/types';
import { OidcCallbackPage } from '../../../src/features/auth/OidcCallbackPage';

const server = setupServer();
beforeAll(() => server.listen({ onUnhandledRequest: 'error' }));
afterEach(() => {
  server.resetHandlers();
  window.localStorage.clear();
  window.sessionStorage.clear();
});
afterAll(() => server.close());

function makeSyntheticJwt(header: Record<string, unknown>, payload: Record<string, unknown>): string {
  const encode = (obj: Record<string, unknown>) =>
    btoa(JSON.stringify(obj)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  return `${encode(header)}.${encode(payload)}.synthetic_sig`;
}

describe('F01 & R01: OIDC PKCE transaction stateStore and callback lifecycle', () => {
  it('stores short-lived transaction state under ew.oidc.tx., enforces TTL, one-time removal, and rejects tokens', async () => {
    let nowMs = 1_700_000_000_000;
    const store = new SessionTransactionStateStore({
      storage: window.sessionStorage,
      ttlMs: 60_000,
      now: () => nowMs,
    });

    await store.set('tx-1', JSON.stringify({ id: 'tx-1', code_verifier: 'v1' }));
    expect(window.localStorage.length).toBe(0);
    expect(window.sessionStorage.getItem(`${OIDC_TX_STATE_PREFIX}tx-1`)).not.toBeNull();
    expect(await store.get('tx-1')).toContain('code_verifier');

    // One-time consumption on remove()
    const consumed = await store.remove('tx-1');
    expect(consumed).toContain('code_verifier');
    expect(await store.get('tx-1')).toBeNull();
    expect(await store.remove('tx-1')).toBeNull();

    // TTL expiration & pruning
    await store.set('tx-exp', JSON.stringify({ id: 'tx-exp' }));
    nowMs += 60_001;
    expect(await store.get('tx-exp')).toBeNull();
    expect(window.sessionStorage.getItem(`${OIDC_TX_STATE_PREFIX}tx-exp`)).toBeNull();

    // Token persistence guard
    await expect(
      store.set('bad', JSON.stringify({ access_token: 'secret-token' })),
    ).rejects.toThrow(/Refusing to persist OIDC tokens/);
  });

  it('recovers PKCE transaction state across a brand-new provider instance, rejects expired/replayed state, and never persists tokens', async () => {
    const authority = 'https://idp.unit.invalid';
    const redirectUri = 'http://localhost:3000/auth/callback';
    const oidcConfig = {
      authority,
      client_id: 'ew-ops-portal',
      redirect_uri: redirectUri,
      scope: 'openid profile',
      audience: 'eventworks-api',
    };

    let tokenRequestCount = 0;
    let lastCodeVerifier: string | null = null;
    let expectedNonce: string | null = null;
    const nowSec = Math.floor(Date.now() / 1000);

    server.use(
      http.get(`${authority}/.well-known/openid-configuration`, () =>
        HttpResponse.json({
          issuer: authority,
          authorization_endpoint: `${authority}/authorize`,
          token_endpoint: `${authority}/token`,
          jwks_uri: `${authority}/jwks`,
        }),
      ),
      http.post(`${authority}/token`, async ({ request }) => {
        tokenRequestCount += 1;
        const body = new URLSearchParams(await request.text());
        lastCodeVerifier = body.get('code_verifier');
        const accessToken = makeSyntheticJwt(
          { alg: 'RS256', typ: 'at+jwt', kid: 'k1' },
          {
            iss: authority,
            aud: 'eventworks-api',
            sub: 'oidc-alice',
            roles: ['global-ops'],
            iat: nowSec - 5,
            exp: nowSec + 1800,
          },
        );
        const idToken = makeSyntheticJwt(
          { alg: 'RS256', typ: 'JWT', kid: 'k1' },
          {
            iss: authority,
            aud: oidcConfig.client_id,
            sub: 'oidc-alice',
            nonce: expectedNonce ?? undefined,
            iat: nowSec - 5,
            exp: nowSec + 1800,
          },
        );
        return HttpResponse.json({
          access_token: accessToken,
          id_token: idToken,
          token_type: 'Bearer',
          expires_in: 1800,
          scope: 'openid profile',
        });
      }),
    );

    // 1. Provider A starts sign-in redirect; capture the redirect URL instead of navigating jsdom.
    let nowMs = Date.now();
    const providerA = new OidcPkceAuthProvider(oidcConfig, {
      transactionStorage: window.sessionStorage,
      transactionTtlMs: 300_000,
      now: () => nowMs,
    });

    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const mgrA = (providerA as any).manager;
    const signinRequest = await mgrA._client.createSigninRequest({});
    const authUrl = new URL(signinRequest.url);
    const state = authUrl.searchParams.get('state');
    expectedNonce = authUrl.searchParams.get('nonce');
    expect(state).toBeTruthy();
    expect(authUrl.searchParams.get('code_challenge_method')).toBe('S256');
    expect(window.sessionStorage.getItem(`${OIDC_TX_STATE_PREFIX}${state}`)).not.toBeNull();
    expect(window.localStorage.length).toBe(0);

    // 2. Simulate full-page reload: brand-new Provider B recovers transaction state from sessionStorage.
    const providerB = new OidcPkceAuthProvider(oidcConfig, {
      transactionStorage: window.sessionStorage,
      transactionTtlMs: 300_000,
      now: () => nowMs,
    });

    const callbackUrl = `${redirectUri}?code=auth-code-1&state=${encodeURIComponent(state!)}`;
    // Concurrent duplicate callback calls on same provider must deduplicate into 1 token exchange.
    const [session1, session2] = await Promise.all([
      providerB.handleCallback(callbackUrl),
      providerB.handleCallback(callbackUrl),
    ]);

    expect(session1?.principal.subject).toBe('oidc-alice');
    expect(session2?.principal.subject).toBe('oidc-alice');
    expect(tokenRequestCount).toBe(1);
    expect(lastCodeVerifier).toBeTruthy();

    // Transaction state consumed & cleared; tokens remain strictly in-memory.
    expect(window.sessionStorage.length).toBe(0);
    expect(window.localStorage.length).toBe(0);
    expect(await providerB.getAccessToken()).toBeTruthy();

    // 3. Replaying the same state on a fresh provider must fail (state was consumed one-time).
    const providerC = new OidcPkceAuthProvider(oidcConfig, {
      transactionStorage: window.sessionStorage,
      transactionTtlMs: 300_000,
      now: () => nowMs,
    });
    await expect(providerC.handleCallback(callbackUrl)).rejects.toThrow();
    expect(tokenRequestCount).toBe(1);

    // 4. Expired transaction state must be rejected.
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const req2 = await (providerC as any).manager._client.createSigninRequest({});
    const state2 = new URL(req2.url).searchParams.get('state')!;
    nowMs += 300_001;
    const providerD = new OidcPkceAuthProvider(oidcConfig, {
      transactionStorage: window.sessionStorage,
      transactionTtlMs: 300_000,
      now: () => nowMs,
    });
    await expect(
      providerD.handleCallback(`${redirectUri}?code=auth-code-2&state=${encodeURIComponent(state2)}`),
    ).rejects.toThrow();
    expect(window.sessionStorage.length).toBe(0);
    expect(tokenRequestCount).toBe(1);
  });

  it('deduplicates OidcCallbackPage exchange under React StrictMode double-effect mounts (R01)', async () => {
    const handleCallbackSpy = vi.fn(async () => {
      await new Promise((r) => setTimeout(r, 10));
      return {
        sessionKey: 'https://idp.test|strict-ops|1',
        principal: { issuer: 'https://idp.test', subject: 'strict-ops', roles: ['global-ops'], scopes: [] },
      };
    });

    const adapter: AuthProviderAdapter = {
      mode: 'oidc_pkce',
      async init() {
        return null;
      },
      async getAccessToken() {
        return null;
      },
      async signIn() {
        return null;
      },
      handleCallback: handleCallbackSpy,
      async signOut() {},
    };

    const queryClient = createPortalQueryClient();
    render(
      <StrictMode>
        <QueryClientProvider client={queryClient}>
          <AuthProvider
            config={{
              auth_mode: 'oidc_pkce',
              oidc: {
                authority: 'https://idp.test',
                client_id: 'ew-ops',
                redirect_uri: 'http://localhost/auth/callback',
                scope: 'openid',
              },
            }}
            adapterOverride={adapter}
          >
            <MemoryRouter initialEntries={['/auth/callback?code=c1&state=s1']}>
              <Routes>
                <Route path="/auth/callback" element={<OidcCallbackPage />} />
                <Route path="/overview" element={<div data-testid="overview-landed">Overview OK</div>} />
              </Routes>
            </MemoryRouter>
          </AuthProvider>
        </QueryClientProvider>
      </StrictMode>,
    );

    await waitFor(() => expect(screen.getByTestId('overview-landed')).toBeInTheDocument());
    expect(handleCallbackSpy).toHaveBeenCalledTimes(1);
  });
});
