export type AuthMode = 'oidc_pkce' | 'session_bearer';

export interface OidcRuntimeConfig {
  authority: string;
  client_id: string;
  redirect_uri: string;
  post_logout_redirect_uri?: string;
  scope: string;
  audience?: string;
}

export interface PortalRuntimeConfig {
  auth_mode: AuthMode;
  oidc?: OidcRuntimeConfig;
  environment_label?: string;
  external_metrics_url?: string;
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v);
}

function validateSafeHttpUrl(raw: unknown, fieldName: string, allowHttpLoopbackOnly: boolean): string {
  if (typeof raw !== 'string' || raw.trim() === '' || raw.trim() !== raw) {
    throw new Error(`Invalid runtime config: ${fieldName} must be a non-empty trimmed URL`);
  }
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    throw new Error(`Invalid runtime config: ${fieldName} is not a valid URL`);
  }
  if (parsed.username || parsed.password) {
    throw new Error(`Invalid runtime config: ${fieldName} must not embed credentials`);
  }
  if (parsed.protocol === 'https:') {
    return raw;
  }
  if (parsed.protocol === 'http:') {
    const host = parsed.hostname.toLowerCase();
    const isLoopback = host === '127.0.0.1' || host === 'localhost' || host === '[::1]' || host === '::1';
    if (!allowHttpLoopbackOnly || isLoopback) {
      return raw;
    }
    throw new Error(`Invalid runtime config: ${fieldName} requires https for non-loopback hosts`);
  }
  throw new Error(`Invalid runtime config: ${fieldName} must use https or loopback http`);
}

function validateNonEmptyString(raw: unknown, fieldName: string, maxLen = 256): string {
  if (typeof raw !== 'string' || raw.trim() === '' || raw.trim() !== raw || raw.length > maxLen) {
    throw new Error(`Invalid runtime config: ${fieldName} must be a non-empty trimmed string (<= ${maxLen} chars)`);
  }
  return raw;
}

export function parsePortalRuntimeConfig(raw: unknown): PortalRuntimeConfig {
  if (!isPlainObject(raw)) {
    throw new Error('Invalid runtime config: root must be a JSON object');
  }
  const authMode = raw['auth_mode'];
  if (authMode !== 'oidc_pkce' && authMode !== 'session_bearer') {
    throw new Error('Invalid runtime config: auth_mode must be "oidc_pkce" or "session_bearer"');
  }

  let oidc: OidcRuntimeConfig | undefined;
  if (authMode === 'oidc_pkce') {
    const rawOidc = raw['oidc'];
    if (!isPlainObject(rawOidc)) {
      throw new Error('Invalid runtime config: oidc object is required when auth_mode is "oidc_pkce"');
    }
    const authority = validateSafeHttpUrl(rawOidc['authority'], 'oidc.authority', true);
    const clientId = validateNonEmptyString(rawOidc['client_id'], 'oidc.client_id');
    const redirectUri = validateSafeHttpUrl(rawOidc['redirect_uri'], 'oidc.redirect_uri', true);
    const scope = validateNonEmptyString(rawOidc['scope'], 'oidc.scope');

    oidc = {
      authority,
      client_id: clientId,
      redirect_uri: redirectUri,
      scope,
    };
    if (rawOidc['post_logout_redirect_uri'] !== undefined && rawOidc['post_logout_redirect_uri'] !== '') {
      oidc.post_logout_redirect_uri = validateSafeHttpUrl(
        rawOidc['post_logout_redirect_uri'],
        'oidc.post_logout_redirect_uri',
        true,
      );
    }
    if (rawOidc['audience'] !== undefined && rawOidc['audience'] !== '') {
      oidc.audience = validateNonEmptyString(rawOidc['audience'], 'oidc.audience');
    }
  }

  const out: PortalRuntimeConfig = { auth_mode: authMode };
  if (oidc) {
    out.oidc = oidc;
  }
  if (raw['environment_label'] !== undefined && raw['environment_label'] !== '') {
    out.environment_label = validateNonEmptyString(raw['environment_label'], 'environment_label', 64);
  }
  if (raw['external_metrics_url'] !== undefined && raw['external_metrics_url'] !== '') {
    out.external_metrics_url = validateSafeHttpUrl(raw['external_metrics_url'], 'external_metrics_url', true);
  }
  return out;
}

export async function loadPortalRuntimeConfig(signal?: AbortSignal): Promise<PortalRuntimeConfig> {
  const resp = await fetch('/portal-config.json', {
    method: 'GET',
    headers: { Accept: 'application/json' },
    cache: 'no-store',
    signal,
  });
  if (!resp.ok) {
    throw new Error(`Failed to load /portal-config.json (HTTP ${resp.status})`);
  }
  let parsed: unknown;
  try {
    parsed = await resp.json();
  } catch {
    throw new Error('Failed to parse /portal-config.json as JSON');
  }
  return parsePortalRuntimeConfig(parsed);
}
