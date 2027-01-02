import {
  buildSessionKey,
  inspectAccessTokenForHints,
  type AuthProviderAdapter,
  type AuthSession,
} from './types';

/**
 * Explicit non-production in-memory Bearer token provider for isolated local
 * development and automated Playwright E2E tests (Decision AE-1).
 * Never persists tokens to localStorage or sessionStorage.
 */
export class SessionBearerAuthProvider implements AuthProviderAdapter {
  readonly mode = 'session_bearer' as const;
  private token: string | null = null;
  private epoch = 0;

  async init(): Promise<AuthSession | null> {
    return null;
  }

  async getAccessToken(): Promise<string | null> {
    return this.token;
  }

  async signIn(bearerToken?: string): Promise<AuthSession | null> {
    if (!bearerToken || bearerToken.trim() === '') {
      throw new Error('A signed Bearer access token is required');
    }
    const trimmed = bearerToken.trim();
    const principal = inspectAccessTokenForHints(trimmed);
    this.token = trimmed;
    this.epoch += 1;
    return {
      sessionKey: buildSessionKey(principal, this.epoch),
      principal,
    };
  }

  async signOut(): Promise<void> {
    this.token = null;
    this.epoch += 1;
  }
}
