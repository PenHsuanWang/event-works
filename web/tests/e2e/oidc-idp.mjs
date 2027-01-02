#!/usr/bin/env node
// Controlled zero-dependency local OIDC Authorization Code + PKCE (S256) IdP fixture
// for Q-08A real-backend browser qualification (R03).
//
// NOTE: This is a controlled test fixture for automated qualification only.
// It does NOT replace live enterprise IdP qualification in target environments.
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';

const port = Number.parseInt(process.env.EW_OIDC_PORT ?? '4187', 10);
const issuer = process.env.EW_OIDC_ISSUER ?? `http://127.0.0.1:${port}`;
const audience = process.env.EW_OIDC_AUDIENCE ?? 'eventworks-api';
const keyFile = process.env.EW_OIDC_PRIVATE_KEY_FILE;
const jwksFile = process.env.EW_OIDC_JWKS_FILE;
const kid = process.env.EW_OIDC_KID ?? 'e2e-k1';

if (!keyFile || !jwksFile) {
  process.stderr.write('ERROR: EW_OIDC_PRIVATE_KEY_FILE and EW_OIDC_JWKS_FILE are required\n');
  process.exit(1);
}

const privateKey = crypto.createPrivateKey(fs.readFileSync(keyFile, 'utf8'));
const jwksJson = fs.readFileSync(jwksFile, 'utf8');

const b64u = (buf) => Buffer.from(buf).toString('base64url');

function signJwt(header, payload) {
  const signingInput = `${b64u(JSON.stringify(header))}.${b64u(JSON.stringify(payload))}`;
  const sig = crypto.sign('RSA-SHA256', Buffer.from(signingInput), privateKey).toString('base64url');
  return `${signingInput}.${sig}`;
}

function sha256Base64Url(input) {
  return crypto.createHash('sha256').update(input).digest('base64url');
}

const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, Authorization',
  'Cache-Control': 'no-store',
};

let nextPrincipal = { subject: 'global-ops', roles: ['global-ops'] };
const codes = new Map();
let tokenExchangeCount = 0;

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

function sendJson(res, status, obj) {
  res.writeHead(status, {
    ...CORS_HEADERS,
    'Content-Type': 'application/json; charset=utf-8',
  });
  res.end(JSON.stringify(obj));
}

const server = http.createServer(async (req, res) => {
  if (req.method === 'OPTIONS') {
    res.writeHead(204, CORS_HEADERS);
    res.end();
    return;
  }

  const url = new URL(req.url ?? '/', issuer);

  if (req.method === 'GET' && url.pathname === '/.well-known/openid-configuration') {
    sendJson(res, 200, {
      issuer,
      authorization_endpoint: `${issuer}/authorize`,
      token_endpoint: `${issuer}/token`,
      jwks_uri: `${issuer}/jwks`,
      response_types_supported: ['code'],
      subject_types_supported: ['public'],
      id_token_signing_alg_values_supported: ['RS256'],
      code_challenge_methods_supported: ['S256'],
    });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/jwks') {
    res.writeHead(200, {
      ...CORS_HEADERS,
      'Content-Type': 'application/json; charset=utf-8',
    });
    res.end(jwksJson);
    return;
  }

  if (req.method === 'GET' && url.pathname === '/authorize') {
    const clientId = url.searchParams.get('client_id');
    const redirectUri = url.searchParams.get('redirect_uri');
    const responseType = url.searchParams.get('response_type');
    const state = url.searchParams.get('state');
    const nonce = url.searchParams.get('nonce');
    const codeChallenge = url.searchParams.get('code_challenge');
    const codeChallengeMethod = url.searchParams.get('code_challenge_method');

    if (
      !clientId ||
      !redirectUri ||
      responseType !== 'code' ||
      !state ||
      !codeChallenge ||
      codeChallengeMethod !== 'S256'
    ) {
      sendJson(res, 400, { error: 'invalid_request', error_description: 'Missing required PKCE S256 parameters' });
      return;
    }

    const code = `code_${crypto.randomBytes(16).toString('hex')}`;
    codes.set(code, {
      clientId,
      redirectUri,
      nonce: nonce ?? undefined,
      codeChallenge,
      subject: nextPrincipal.subject,
      roles: [...nextPrincipal.roles],
      used: false,
    });

    const target = new URL(redirectUri);
    target.searchParams.set('code', code);
    target.searchParams.set('state', state);
    res.writeHead(302, {
      Location: target.toString(),
      'Cache-Control': 'no-store',
    });
    res.end();
    return;
  }

  if (req.method === 'POST' && url.pathname === '/token') {
    tokenExchangeCount += 1;
    const rawBody = await readBody(req);
    const params = new URLSearchParams(rawBody);
    const grantType = params.get('grant_type');
    const code = params.get('code');
    const redirectUri = params.get('redirect_uri');
    const clientId = params.get('client_id');
    const codeVerifier = params.get('code_verifier');

    if (grantType !== 'authorization_code' || !code || !codeVerifier) {
      sendJson(res, 400, { error: 'invalid_request' });
      return;
    }

    const record = codes.get(code);
    if (!record || record.used) {
      sendJson(res, 400, { error: 'invalid_grant', error_description: 'Code invalid or already consumed' });
      return;
    }
    if (record.clientId !== clientId || record.redirectUri !== redirectUri) {
      sendJson(res, 400, { error: 'invalid_grant', error_description: 'Client or redirect_uri mismatch' });
      return;
    }
    if (sha256Base64Url(codeVerifier) !== record.codeChallenge) {
      sendJson(res, 400, { error: 'invalid_grant', error_description: 'PKCE code_verifier verification failed' });
      return;
    }

    // Single-use authorization code
    record.used = true;

    const now = Math.floor(Date.now() / 1000);
    const accessToken = signJwt(
      { alg: 'RS256', typ: 'at+jwt', kid },
      {
        iss: issuer,
        aud: audience,
        sub: record.subject,
        roles: record.roles,
        iat: now - 5,
        nbf: now - 5,
        exp: now + 1800,
      },
    );
    const idToken = signJwt(
      { alg: 'RS256', typ: 'JWT', kid },
      {
        iss: issuer,
        aud: clientId,
        sub: record.subject,
        nonce: record.nonce,
        iat: now - 5,
        exp: now + 1800,
      },
    );

    sendJson(res, 200, {
      access_token: accessToken,
      id_token: idToken,
      token_type: 'Bearer',
      expires_in: 1800,
      scope: 'openid profile',
    });
    return;
  }

  if (req.method === 'POST' && url.pathname === '/_test/next-subject') {
    const body = JSON.parse(await readBody(req));
    nextPrincipal = {
      subject: String(body.subject),
      roles: Array.isArray(body.roles) ? body.roles.map(String) : [],
    };
    sendJson(res, 200, { ok: true, nextPrincipal });
    return;
  }

  if (req.method === 'GET' && url.pathname === '/_test/stats') {
    sendJson(res, 200, {
      tokenExchangeCount,
      issuedCodes: codes.size,
    });
    return;
  }

  sendJson(res, 404, { error: 'not_found' });
});

server.listen(port, '127.0.0.1', () => {
  process.stdout.write(`EW_E2E_OIDC_IDP_READY ${issuer}\n`);
});
