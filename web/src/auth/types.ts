export interface PrincipalDisplayHints {
  issuer: string;
  subject: string;
  expiresAt?: number;
  roles: string[];
  scopes: string[];
}

export interface AuthSession {
  /** Non-secret session isolation key prefixed onto every TanStack Query key. */
  sessionKey: string;
  /** Non-authoritative display hints only; server authorization is always authoritative. */
  principal: PrincipalDisplayHints;
}

export interface AuthProviderAdapter {
  readonly mode: 'oidc_pkce' | 'session_bearer';
  init(): Promise<AuthSession | null>;
  getAccessToken(): Promise<string | null>;
  signIn(bearerToken?: string): Promise<AuthSession | null>;
  handleCallback?(): Promise<AuthSession | null>;
  signOut(): Promise<void>;
}

const FORBIDDEN_TOKEN_TYPES = new Set([
  'id+jwt',
  'application/id+jwt',
  'logout+jwt',
  'application/logout+jwt',
  'secevent+jwt',
  'application/secevent+jwt',
]);

function decodeBase64UrlJson(segment: string): Record<string, unknown> {
  const padded = segment.replace(/-/g, '+').replace(/_/g, '/').padEnd(Math.ceil(segment.length / 4) * 4, '=');
  const decoded = atob(padded);
  const parsed: unknown = JSON.parse(decoded);
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new Error('JWT segment is not a JSON object');
  }
  return parsed as Record<string, unknown>;
}

/**
 * Inspects a JWT access token strictly for client-side display hints and
 * defensive ID-token rejection. Never used for authorization decisions.
 */
export function inspectAccessTokenForHints(token: string): PrincipalDisplayHints {
  const trimmed = token.trim();
  const parts = trimmed.split('.');
  if (parts.length !== 3 || !parts[0] || !parts[1] || !parts[2]) {
    throw new Error('Access token must be a compact 3-segment JWT');
  }
  const header = decodeBase64UrlJson(parts[0]);
  const payload = decodeBase64UrlJson(parts[1]);

  const typ = typeof header['typ'] === 'string' ? header['typ'].toLowerCase() : '';
  if (FORBIDDEN_TOKEN_TYPES.has(typ)) {
    throw new Error('Refusing non-access JWT token type');
  }
  if ('nonce' in payload || 'at_hash' in payload || 'c_hash' in payload) {
    throw new Error('Refusing OIDC ID token as API access token');
  }

  const issuer = typeof payload['iss'] === 'string' ? payload['iss'] : 'unknown-issuer';
  const subject = typeof payload['sub'] === 'string' ? payload['sub'] : 'unknown-subject';
  const expiresAt = typeof payload['exp'] === 'number' ? payload['exp'] : undefined;

  const roles: string[] = [];
  if (Array.isArray(payload['roles'])) {
    for (const r of payload['roles']) {
      if (typeof r === 'string' && r.trim() !== '') {
        roles.push(r);
      }
    }
  }
  const scopes: string[] = [];
  if (typeof payload['scope'] === 'string') {
    for (const s of payload['scope'].split(/\s+/)) {
      if (s !== '') {
        scopes.push(s);
      }
    }
  }

  return { issuer, subject, expiresAt, roles, scopes };
}

export function buildSessionKey(hints: PrincipalDisplayHints, epoch: number): string {
  return `${hints.issuer}|${hints.subject}|${epoch}`;
}
