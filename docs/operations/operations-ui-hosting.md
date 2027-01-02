# Operations Portal Hosting & Same-Origin Proxy Guide (EW-PR08 / Decision AD-1)

Status: **Implemented in `feature/ew-pr08-operations-ui`** (Decisions AC-1, AD-1, AE-1, AF-1, AG-1, AH-1). All examples below are synthetic.

## 1. Hosting Architecture (AD-1)

The EventWorks Operations Portal (`web/`) builds to a static asset bundle (`web/dist/`) deployed independently behind a **same-origin reverse proxy or Kubernetes Ingress** alongside the existing `eventworks` Go backend:

- **Zero backend image coupling:** The Go `Dockerfile`, `go.mod`, `go.sum`, and Foundation health-only default (`EVENTWORKS_BUSINESS_ENABLED=false`) remain completely unchanged.
- **No CORS surface required:** Because the portal and `/api/v1/*` share one origin, the backend does not expose cross-origin CORS headers.

## 2. Mandatory Same-Origin Path Routing & Isolation

Your reverse proxy or Ingress MUST enforce strict path precedence so SPA history fallback **never** swallows backend API or health endpoints:

| Path Prefix / Exact Path | Upstream Target | SPA `index.html` Fallback | Cache Policy |
|---|---|---|---|
| `/api/v1/` (and `/api/`) | `eventworks` HTTP service (`:8080`) | **FORBIDDEN** (preserve exact HTTP `404`/`401`/`403`/`409`/`410`/`503`) | Backend `Cache-Control: no-store` |
| `/healthz`, `/readyz` | `eventworks` HTTP service (`:8080`) | **FORBIDDEN** | Backend `Cache-Control: no-store` |
| `/metrics`, `/debug/*` | **NEVER routed publicly** | **FORBIDDEN** | Protected diagnostics listener only |
| `/portal-config.json` | Non-secret static runtime config | **FORBIDDEN** | `Cache-Control: no-store` |
| `/assets/*` | Static `web/dist/assets/*` | **FORBIDDEN** (`404` if missing) | `Cache-Control: public, max-age=31536000, immutable` |
| `/` and SPA routes (`/overview`, `/jobs/*`, etc.) | Static `web/dist/index.html` | Allowed for non-API/non-asset HTML navigation | `Cache-Control: no-cache` |

## 3. Required Security Headers on Static Assets

Configure the static host / edge proxy to emit:

- `Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self' https://<approved-idp-origin>; object-src 'none'; frame-ancestors 'none'; base-uri 'self'`
- `X-Content-Type-Options: nosniff`
- `X-Frame-Options: DENY`
- `Referrer-Policy: no-referrer`

## 4. Non-Secret Runtime Configuration (`/portal-config.json`)

Provide a non-secret JSON file at `/portal-config.json` (see synthetic template `web/public/portal-config.example.json`):

```json
{
  "auth_mode": "oidc_pkce",
  "oidc": {
    "authority": "https://idp.example.invalid",
    "client_id": "eventworks-ops-portal-example",
    "redirect_uri": "https://ops.example.invalid/auth/callback",
    "post_logout_redirect_uri": "https://ops.example.invalid/signed-out",
    "scope": "openid profile",
    "audience": "eventworks-api"
  },
  "environment_label": "staging",
  "external_metrics_url": "https://grafana.example.invalid/d/eventworks"
}
```

- **OIDC Access Token Requirement:** The identity provider must issue asymmetric signed JWT access tokens (`RS256`/`ES256`/`EdDSA`) matching the backend `auth.allowed_types` (e.g. `at+jwt`), `auth.issuer`, and `auth.audience`. The portal holds access tokens strictly **in memory** (never `localStorage`/`sessionStorage`) and refuses to send OIDC ID tokens to `/api/v1/*`.
- **Isolated Test Mode (`session_bearer`):** Reserved strictly for isolated local development and automated Playwright E2E qualification (`scripts/ci/run-web-e2e.sh`). Never enable `session_bearer` in staging or production.
