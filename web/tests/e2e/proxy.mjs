#!/usr/bin/env node
// Lightweight zero-dependency same-origin static + reverse proxy for Q-08A E2E.
// Enforces AD-1 routing & security invariants:
//   - /api/v1/*, /healthz, /readyz are proxied strictly to EventWorks backend (NEVER SPA fallback)
//   - /portal-config.json serves non-secret runtime config
//   - Static files served from built web/dist with strict CSP & nosniff headers
import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';

const distDir = path.resolve(process.env.EW_PROXY_DIST_DIR ?? path.resolve(process.cwd(), 'dist'));
const backendOrigin = process.env.EW_PROXY_BACKEND_URL ?? 'http://127.0.0.1:18080';
const listenPort = Number.parseInt(process.env.EW_PROXY_PORT ?? '4180', 10);
const envLabel = process.env.EW_PROXY_ENV_LABEL ?? 'e2e-real-backend';
const authMode = process.env.EW_PROXY_AUTH_MODE ?? 'session_bearer';
const oidcAuthority = process.env.EW_PROXY_OIDC_AUTHORITY ?? '';
const oidcClientId = process.env.EW_PROXY_OIDC_CLIENT_ID ?? 'eventworks-ops-portal-e2e';
const oidcRedirectUri =
  process.env.EW_PROXY_OIDC_REDIRECT_URI ?? `http://127.0.0.1:${listenPort}/auth/callback`;
const oidcScope = process.env.EW_PROXY_OIDC_SCOPE ?? 'openid profile';
const oidcAudience = process.env.EW_PROXY_OIDC_AUDIENCE ?? 'eventworks-api';

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

const connectSrc =
  authMode === 'oidc_pkce' && oidcAuthority ? `'self' ${oidcAuthority}` : "'self'";

const SECURITY_HEADERS = {
  'Content-Security-Policy':
    `default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src ${connectSrc}; object-src 'none'; frame-ancestors 'none'; base-uri 'self'`,
  'X-Content-Type-Options': 'nosniff',
  'X-Frame-Options': 'DENY',
  'Referrer-Policy': 'no-referrer',
};

function isBackendPath(urlPath) {
  return (
    urlPath === '/healthz' ||
    urlPath === '/readyz' ||
    urlPath === '/api' ||
    urlPath.startsWith('/api/')
  );
}

function proxyToBackend(req, res) {
  const target = new URL(req.url ?? '/', backendOrigin);
  const proxyReq = http.request(
    {
      hostname: target.hostname,
      port: target.port,
      path: target.pathname + target.search,
      method: req.method,
      headers: {
        ...req.headers,
        host: target.host,
      },
    },
    (proxyRes) => {
      res.writeHead(proxyRes.statusCode ?? 502, proxyRes.headers);
      proxyRes.pipe(res);
    },
  );
  proxyReq.on('error', (err) => {
    res.writeHead(502, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ code: 'PROXY_ERROR', message: err.message, correlation_id: '' }));
  });
  req.pipe(proxyReq);
}

const server = http.createServer((req, res) => {
  const rawUrl = req.url ?? '/';
  const pathname = new URL(rawUrl, 'http://127.0.0.1').pathname;

  if (isBackendPath(pathname)) {
    proxyToBackend(req, res);
    return;
  }

  if (pathname === '/portal-config.json') {
    res.writeHead(200, {
      ...SECURITY_HEADERS,
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
    });
    const payload =
      authMode === 'oidc_pkce'
        ? {
            auth_mode: 'oidc_pkce',
            environment_label: envLabel,
            oidc: {
              authority: oidcAuthority,
              client_id: oidcClientId,
              redirect_uri: oidcRedirectUri,
              scope: oidcScope,
              audience: oidcAudience,
            },
          }
        : {
            auth_mode: 'session_bearer',
            environment_label: envLabel,
          };
    res.end(JSON.stringify(payload));
    return;
  }

  const safeRel = path.normalize(pathname).replace(/^(\.\.(\/|\\|$))+/, '').replace(/^\/+/, '');
  const candidate = path.join(distDir, safeRel);
  if (safeRel !== '' && candidate.startsWith(distDir) && fs.existsSync(candidate) && fs.statSync(candidate).isFile()) {
    const ext = path.extname(candidate).toLowerCase();
    const isHashedAsset = safeRel.startsWith('assets/');
    res.writeHead(200, {
      ...SECURITY_HEADERS,
      'Content-Type': MIME_TYPES[ext] ?? 'application/octet-stream',
      'Cache-Control': isHashedAsset ? 'public, max-age=31536000, immutable' : 'no-cache',
    });
    fs.createReadStream(candidate).pipe(res);
    return;
  }

  // SPA fallback for frontend routes only (never reached for /api/*, /healthz, /readyz).
  const indexFile = path.join(distDir, 'index.html');
  res.writeHead(200, {
    ...SECURITY_HEADERS,
    'Content-Type': 'text/html; charset=utf-8',
    'Cache-Control': 'no-cache',
  });
  fs.createReadStream(indexFile).pipe(res);
});

server.listen(listenPort, '127.0.0.1', () => {
  process.stdout.write(`EW_E2E_PROXY_READY http://127.0.0.1:${listenPort} -> ${backendOrigin}\n`);
});
