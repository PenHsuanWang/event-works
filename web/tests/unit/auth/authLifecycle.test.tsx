import { act, render, screen } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { describe, expect, it } from 'vitest';
import { createPortalQueryClient } from '../../../src/app/queryClient';
import { AuthProvider, useAuth } from '../../../src/auth/AuthContext';
import { inspectAccessTokenForHints } from '../../../src/auth/types';

function makeSyntheticJwt(header: Record<string, unknown>, payload: Record<string, unknown>): string {
  const encode = (obj: Record<string, unknown>) =>
    btoa(JSON.stringify(obj)).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  return `${encode(header)}.${encode(payload)}.synthetic_sig`;
}

describe('auth lifecycle and cache isolation', () => {
  it('rejects ID tokens and non-access JWT types defensively', () => {
    const idTokenByTyp = makeSyntheticJwt({ alg: 'RS256', typ: 'id+jwt' }, { iss: 'https://idp.test', sub: 'alice' });
    expect(() => inspectAccessTokenForHints(idTokenByTyp)).toThrow(/non-access/);

    const idTokenByNonce = makeSyntheticJwt(
      { alg: 'RS256', typ: 'at+jwt' },
      { iss: 'https://idp.test', sub: 'alice', nonce: 'n1' },
    );
    expect(() => inspectAccessTokenForHints(idTokenByNonce)).toThrow(/ID token/);

    const validAt = makeSyntheticJwt(
      { alg: 'RS256', typ: 'at+jwt' },
      { iss: 'https://idp.test', sub: 'alice', roles: ['ops'] },
    );
    const hints = inspectAccessTokenForHints(validAt);
    expect(hints.subject).toBe('alice');
    expect(hints.roles).toEqual(['ops']);
  });

  it('keeps tokens strictly in memory and purges TanStack Query cache on principal switch and sign-out', async () => {
    window.localStorage.clear();
    window.sessionStorage.clear();
    const queryClient = createPortalQueryClient();
    let capturedAuth: ReturnType<typeof useAuth> | null = null;

    function Probe() {
      const auth = useAuth();
      capturedAuth = auth;
      return <div data-testid="subject">{auth.session?.principal.subject ?? 'signed-out'}</div>;
    }

    render(
      <QueryClientProvider client={queryClient}>
        <AuthProvider config={{ auth_mode: 'session_bearer' }}>
          <Probe />
        </AuthProvider>
      </QueryClientProvider>,
    );

    const aliceToken = makeSyntheticJwt(
      { alg: 'RS256', typ: 'at+jwt' },
      { iss: 'https://idp.test', sub: 'alice' },
    );
    const bobToken = makeSyntheticJwt(
      { alg: 'RS256', typ: 'at+jwt' },
      { iss: 'https://idp.test', sub: 'bob' },
    );

    await act(async () => {
      await capturedAuth!.signIn(aliceToken);
    });
    expect(screen.getByTestId('subject')).toHaveTextContent('alice');
    expect(window.localStorage.length).toBe(0);
    expect(window.sessionStorage.length).toBe(0);

    queryClient.setQueryData(['alice-cached-key'], { secret: 'alice-only' });
    expect(queryClient.getQueryData(['alice-cached-key'])).toBeDefined();

    // Principal switch must purge all cached queries immediately.
    await act(async () => {
      await capturedAuth!.signIn(bobToken);
    });
    expect(screen.getByTestId('subject')).toHaveTextContent('bob');
    expect(queryClient.getQueryData(['alice-cached-key'])).toBeUndefined();

    // Sign out must clear session and cache.
    queryClient.setQueryData(['bob-cached-key'], { secret: 'bob-only' });
    await act(async () => {
      await capturedAuth!.signOut();
    });
    expect(screen.getByTestId('subject')).toHaveTextContent('signed-out');
    expect(queryClient.getQueryData(['bob-cached-key'])).toBeUndefined();
    expect(window.localStorage.length).toBe(0);
    expect(window.sessionStorage.length).toBe(0);
  });
});
