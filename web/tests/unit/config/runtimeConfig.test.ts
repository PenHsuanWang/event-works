import { describe, expect, it } from 'vitest';
import { parsePortalRuntimeConfig } from '../../../src/config/runtimeConfig';

describe('parsePortalRuntimeConfig', () => {
  it('accepts valid oidc_pkce runtime configuration', () => {
    const cfg = parsePortalRuntimeConfig({
      auth_mode: 'oidc_pkce',
      oidc: {
        authority: 'https://idp.example.invalid',
        client_id: 'ew-ops-portal',
        redirect_uri: 'https://ops.example.invalid/auth/callback',
        post_logout_redirect_uri: 'https://ops.example.invalid/signed-out',
        scope: 'openid profile',
        audience: 'eventworks-api',
      },
      environment_label: 'staging',
    });
    expect(cfg.auth_mode).toBe('oidc_pkce');
    expect(cfg.oidc?.client_id).toBe('ew-ops-portal');
    expect(cfg.environment_label).toBe('staging');
  });

  it('accepts valid session_bearer mode for isolated dev/E2E', () => {
    const cfg = parsePortalRuntimeConfig({
      auth_mode: 'session_bearer',
      environment_label: 'local-e2e',
    });
    expect(cfg.auth_mode).toBe('session_bearer');
    expect(cfg.oidc).toBeUndefined();
  });

  it('rejects unknown auth_mode, non-loopback http URLs, and embedded credentials', () => {
    expect(() => parsePortalRuntimeConfig({ auth_mode: 'none' })).toThrow(/auth_mode/);
    expect(() =>
      parsePortalRuntimeConfig({
        auth_mode: 'oidc_pkce',
        oidc: {
          authority: 'http://idp.example.invalid',
          client_id: 'ew',
          redirect_uri: 'https://ops.example.invalid/auth/callback',
          scope: 'openid',
        },
      }),
    ).toThrow(/https/);
    expect(() =>
      parsePortalRuntimeConfig({
        auth_mode: 'oidc_pkce',
        oidc: {
          authority: 'https://user:pass@idp.example.invalid',
          client_id: 'ew',
          redirect_uri: 'https://ops.example.invalid/auth/callback',
          scope: 'openid',
        },
      }),
    ).toThrow(/credentials/);
  });
});
