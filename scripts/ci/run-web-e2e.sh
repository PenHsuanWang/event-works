#!/usr/bin/env bash
# Runs real-backend Q-08A Playwright E2E tests against:
#   - Disposable PostgreSQL 16.13 (migrated via `bin/eventworks migrate`)
#   - Isolated Apache Kafka 3.9.0 KRaft broker
#   - Real `bin/eventworks` business process + separate Foundation default-off process
#   - Built `web/dist` served behind same-origin reverse proxy (web/tests/e2e/proxy.mjs)
# Emits sanitized commit-bound evidence for `ci-required` (never logs tokens/payloads).
set -euo pipefail

OUT_DIR="${EW_CI_EVIDENCE_DIR:-ci-evidence}"
mkdir -p "${OUT_DIR}"

WORK_DIR="$(mktemp -d)"
PIDS=()

cleanup() {
  for pid in "${PIDS[@]}"; do
    if kill -0 "${pid}" >/dev/null 2>&1; then
      kill -TERM "${pid}" >/dev/null 2>&1 || true
      wait "${pid}" >/dev/null 2>&1 || true
    fi
  done
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

PG_PORT="${EW_CI_PG_PORT:-15435}"
PG_DB="${EW_CI_PG_DB:-eventworks_web_e2e_test}"
PG_CONTAINER="${EW_CI_PG_CONTAINER:-ew-ci-web-pg-local-1}"
KAFKA_PORT="${EW_CI_KAFKA_PORT:-19096}"
KAFKA_TOPIC="${EW_CI_KAFKA_TOPIC:-eventworks.test.web.e2e.v1}"

BIZ_PORT="${EW_E2E_BIZ_PORT:-18085}"
FOUND_PORT="${EW_E2E_FOUND_PORT:-18086}"
PROXY_BIZ_PORT="${EW_E2E_PROXY_BIZ_PORT:-4185}"
PROXY_FOUND_PORT="${EW_E2E_PROXY_FOUND_PORT:-4186}"
OIDC_PORT="${EW_E2E_OIDC_PORT:-4187}"
PROXY_OIDC_PORT="${EW_E2E_PROXY_OIDC_PORT:-4188}"
OIDC_ISSUER="http://127.0.0.1:${OIDC_PORT}"

# 1. Build real Go binary and production web/dist
make build >/dev/null
pushd web >/dev/null
npm run build >/dev/null
popd >/dev/null

# 2. Run `eventworks migrate` against disposable PostgreSQL 16.13
MIGRATOR_DSN="postgres://ew_migrator:ci_disposable_mig_pw_01@127.0.0.1:${PG_PORT}/${PG_DB}?sslmode=disable"
RUNTIME_DSN="postgres://ew_runtime:ci_disposable_run_pw_01@127.0.0.1:${PG_PORT}/${PG_DB}?sslmode=disable"

EVENTWORKS_MIGRATOR_DSN="${MIGRATOR_DSN}" \
EVENTWORKS_RUNTIME_ROLE="ew_runtime" \
EVENTWORKS_MIGRATE_REQUIRE_TLS="false" \
EVENTWORKS_MIGRATE_ALLOW_INSECURE_TEST_MODE="true" \
./bin/eventworks migrate >/dev/null

# 3. Generate ephemeral RSA-2048 JWKS + private key + signed RS256 at+jwt synthetic tokens (no secrets committed)
node - "${WORK_DIR}" "${OIDC_ISSUER}" <<'NODE'
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

const workDir = process.argv[2];
const issuer = process.argv[3];
const { privateKey, publicKey } = crypto.generateKeyPairSync('rsa', { modulusLength: 2048 });
fs.writeFileSync(path.join(workDir, 'oidc-private.pem'), privateKey.export({ type: 'pkcs8', format: 'pem' }));
const pubJwk = publicKey.export({ format: 'jwk' });
pubJwk.kid = 'e2e-k1';
pubJwk.use = 'sig';
pubJwk.alg = 'RS256';
fs.writeFileSync(path.join(workDir, 'jwks.json'), JSON.stringify({ keys: [pubJwk] }));

const b64u = (buf) => Buffer.from(buf).toString('base64url');
const signJwt = (sub, roles) => {
  const now = Math.floor(Date.now() / 1000);
  const header = { alg: 'RS256', typ: 'at+jwt', kid: 'e2e-k1' };
  const payload = {
    iss: issuer,
    aud: 'eventworks-api',
    sub,
    roles,
    iat: now - 5,
    nbf: now - 5,
    exp: now + 1800,
  };
  const signingInput = `${b64u(JSON.stringify(header))}.${b64u(JSON.stringify(payload))}`;
  const sig = crypto.sign('RSA-SHA256', Buffer.from(signingInput), privateKey).toString('base64url');
  return `${signingInput}.${sig}`;
};

const tokens = {
  globalOps: signJwt('global-ops', ['global-ops']),
  scopedOps: signJwt('scoped-ops', ['scoped-ops']),
  alice: signJwt('alice', ['submitter']),
  bob: signJwt('bob', ['submitter']),
};
fs.writeFileSync(path.join(workDir, 'tokens.json'), JSON.stringify(tokens));
NODE

# 4. Write validated business config for real EventWorks process
REPO_ROOT="$(pwd)"
cat > "${WORK_DIR}/business-config.json" <<EOF
{
  "config_generation": 1,
  "http_addr": "127.0.0.1:${BIZ_PORT}",
  "http_limits": {
    "max_body_bytes": 262144,
    "max_payload_bytes": 131072,
    "max_json_depth": 32,
    "max_auth_header_bytes": 8192
  },
  "auth": {
    "issuer": "${OIDC_ISSUER}",
    "audience": "eventworks-api",
    "allowed_algorithms": ["RS256"],
    "allowed_types": ["at+jwt"],
    "clock_skew_seconds": 30,
    "roles_claim": "roles",
    "scopes_claim": "scope",
    "static_jwks_file": "${WORK_DIR}/jwks.json"
  },
  "authz": {
    "roles": {
      "submitter": {
        "capabilities": ["jobs:submit", "jobs:read:own"],
        "allowed_pipelines": ["transform-e2e"]
      },
      "scoped-ops": {
        "capabilities": ["jobs:read:all", "ops:overview:read"],
        "allowed_pipelines": ["transform-e2e"]
      },
      "global-ops": {
        "capabilities": [
          "jobs:submit",
          "jobs:read:all",
          "jobs:read:payload",
          "jobs:retry:processing",
          "jobs:retry:publication",
          "ops:overview:read",
          "ops:runtime:read"
        ],
        "allow_all_pipelines": true
      }
    }
  },
  "operations": {
    "cursor_hmac_secret_env": "EVENTWORKS_CURSOR_HMAC_SECRET",
    "backlog_probe_interval_ms": 1000,
    "kafka_probe_interval_ms": 2000
  },
  "telemetry": {
    "build_version": "0.8.0-e2e",
    "require_tls": true,
    "sample_ratio": 0.1,
    "max_queue_size": 2048,
    "max_export_batch_size": 512,
    "export_timeout_ms": 3000
  },
  "diagnostics": {
    "addr": "",
    "enable_pprof": false
  },
  "postgres": {
    "dsn": "${RUNTIME_DSN}",
    "max_conns": 12,
    "min_conns": 1,
    "connect_timeout_seconds": 5,
    "operation_timeout_seconds": 2,
    "lock_timeout_seconds": 1,
    "statement_timeout_seconds": 2,
    "require_tls": false,
    "allow_insecure_test_mode": true
  },
  "kafka": {
    "bootstrap_brokers": ["127.0.0.1:${KAFKA_PORT}"],
    "client_id": "eventworks-web-e2e",
    "allowed_topics": ["${KAFKA_TOPIC}"],
    "delivery_timeout_seconds": 10,
    "request_timeout_seconds": 5,
    "max_buffered_records": 1000,
    "max_buffered_bytes": 16777216,
    "max_record_bytes": 262144,
    "max_client_retries": 2,
    "require_tls": false,
    "allow_insecure_test_mode": true
  },
  "runtime": {
    "worker_slots": 4,
    "claim_batch_size": 4,
    "poll_interval_ms": 100,
    "attempt_timeout_seconds": 10,
    "lease_duration_seconds": 30,
    "renewal_interval_seconds": 5,
    "reap_interval_seconds": 5,
    "reap_batch_size": 50,
    "max_processing_attempts": 3,
    "processing_deadline_seconds": 120,
    "relay_slots": 2,
    "relay_claim_batch_size": 2,
    "publish_delivery_timeout_seconds": 10,
    "publication_lease_duration_seconds": 30,
    "publication_renewal_interval_seconds": 5,
    "max_publication_attempts": 5,
    "publication_deadline_seconds": 600,
    "shutdown_timeout_seconds": 15,
    "retry_base_delay_ms": 200,
    "retry_max_delay_ms": 2000,
    "max_active_jobs": 1000,
    "max_logical_bytes": 268435456,
    "max_result_bytes": 131072,
    "max_event_value_bytes": 262144
  },
  "pipelines": [
    {
      "id": "transform-e2e",
      "revision": "rev-1",
      "enabled": true,
      "processor_id": "transform",
      "processor_version": "1.0.0",
      "input_schema_id": "input-v1",
      "input_schema_file": "${REPO_ROOT}/schemas/input-v1.schema.json",
      "output_schema_id": "output-v1",
      "output_schema_file": "${REPO_ROOT}/schemas/output-v1.schema.json",
      "destination_topic": "${KAFKA_TOPIC}",
      "partition_key_mode": "payload_field",
      "partition_key_field": "entity_id",
      "event_type": "eventworks.job.processed",
      "max_processing_attempts": 3,
      "processing_deadline_seconds": 120,
      "max_publication_attempts": 5,
      "publication_deadline_seconds": 600,
      "max_result_bytes": 131072,
      "max_event_value_bytes": 262144
    }
  ]
}
EOF

# 5. Start real Business EventWorks + default Foundation EventWorks + Same-Origin Proxies
EVENTWORKS_BUSINESS_ENABLED=true \
EVENTWORKS_CONFIG_FILE="${WORK_DIR}/business-config.json" \
EVENTWORKS_CURSOR_HMAC_SECRET="e2e-synthetic-cursor-hmac-secret-32-bytes-min" \
./bin/eventworks >"${WORK_DIR}/biz.log" 2>&1 &
PIDS+=("$!")

EVENTWORKS_BUSINESS_ENABLED=false \
EVENTWORKS_HTTP_ADDR="127.0.0.1:${FOUND_PORT}" \
./bin/eventworks >"${WORK_DIR}/found.log" 2>&1 &
PIDS+=("$!")

EW_PROXY_DIST_DIR="${REPO_ROOT}/web/dist" \
EW_PROXY_BACKEND_URL="http://127.0.0.1:${BIZ_PORT}" \
EW_PROXY_PORT="${PROXY_BIZ_PORT}" \
EW_PROXY_ENV_LABEL="e2e-business" \
node "${REPO_ROOT}/web/tests/e2e/proxy.mjs" >"${WORK_DIR}/proxy-biz.log" 2>&1 &
PIDS+=("$!")

EW_PROXY_DIST_DIR="${REPO_ROOT}/web/dist" \
EW_PROXY_BACKEND_URL="http://127.0.0.1:${FOUND_PORT}" \
EW_PROXY_PORT="${PROXY_FOUND_PORT}" \
EW_PROXY_ENV_LABEL="e2e-foundation" \
node "${REPO_ROOT}/web/tests/e2e/proxy.mjs" >"${WORK_DIR}/proxy-found.log" 2>&1 &
PIDS+=("$!")

EW_OIDC_PORT="${OIDC_PORT}" \
EW_OIDC_ISSUER="${OIDC_ISSUER}" \
EW_OIDC_AUDIENCE="eventworks-api" \
EW_OIDC_PRIVATE_KEY_FILE="${WORK_DIR}/oidc-private.pem" \
EW_OIDC_JWKS_FILE="${WORK_DIR}/jwks.json" \
node "${REPO_ROOT}/web/tests/e2e/oidc-idp.mjs" >"${WORK_DIR}/oidc-idp.log" 2>&1 &
PIDS+=("$!")

EW_PROXY_DIST_DIR="${REPO_ROOT}/web/dist" \
EW_PROXY_BACKEND_URL="http://127.0.0.1:${BIZ_PORT}" \
EW_PROXY_PORT="${PROXY_OIDC_PORT}" \
EW_PROXY_ENV_LABEL="e2e-oidc-pkce" \
EW_PROXY_AUTH_MODE="oidc_pkce" \
EW_PROXY_OIDC_AUTHORITY="${OIDC_ISSUER}" \
EW_PROXY_OIDC_REDIRECT_URI="http://127.0.0.1:${PROXY_OIDC_PORT}/auth/callback" \
node "${REPO_ROOT}/web/tests/e2e/proxy.mjs" >"${WORK_DIR}/proxy-oidc.log" 2>&1 &
PIDS+=("$!")

wait_http_200() {
  local url="$1"
  for i in $(seq 1 60); do
    if curl -fsS "${url}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: ${url} failed to become ready" >&2
  cat "${WORK_DIR}/biz.log" >&2 || true
  exit 1
}

wait_http_200 "http://127.0.0.1:${PROXY_BIZ_PORT}/readyz"
wait_http_200 "http://127.0.0.1:${PROXY_FOUND_PORT}/readyz"
wait_http_200 "${OIDC_ISSUER}/.well-known/openid-configuration"
wait_http_200 "http://127.0.0.1:${PROXY_OIDC_PORT}/readyz"

# 6. Seed real jobs through real HTTP POST /api/v1/jobs and wait for real Kafka delivery
ALICE_TOKEN="$(node -e "console.log(JSON.parse(require('fs').readFileSync('${WORK_DIR}/tokens.json','utf8')).alice)")"
BOB_TOKEN="$(node -e "console.log(JSON.parse(require('fs').readFileSync('${WORK_DIR}/tokens.json','utf8')).bob)")"
SCOPED_OPS_TOKEN="$(node -e "console.log(JSON.parse(require('fs').readFileSync('${WORK_DIR}/tokens.json','utf8')).scopedOps)")"
GLOBAL_OPS_TOKEN="$(node -e "console.log(JSON.parse(require('fs').readFileSync('${WORK_DIR}/tokens.json','utf8')).globalOps)")"

COMPLETED_JOB_ID="$(curl -fsS -X POST "http://127.0.0.1:${PROXY_BIZ_PORT}/api/v1/jobs" \
  -H "Authorization: Bearer ${ALICE_TOKEN}" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: e2e-completed-big-int-01" \
  -d '{"pipeline":"transform-e2e","payload":{"entity_id":"ent-e2e-1","value":9007199254740993}}' \
  | node -e "const d=JSON.parse(require('fs').readFileSync(0,'utf8')); console.log(d.job_id);")"

PURGED_JOB_ID="$(curl -fsS -X POST "http://127.0.0.1:${PROXY_BIZ_PORT}/api/v1/jobs" \
  -H "Authorization: Bearer ${ALICE_TOKEN}" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: e2e-purged-01" \
  -d '{"pipeline":"transform-e2e","payload":{"entity_id":"ent-e2e-2","value":42}}' \
  | node -e "const d=JSON.parse(require('fs').readFileSync(0,'utf8')); console.log(d.job_id);")"

FAILED_JOB_ID="$(curl -fsS -X POST "http://127.0.0.1:${PROXY_BIZ_PORT}/api/v1/jobs" \
  -H "Authorization: Bearer ${ALICE_TOKEN}" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: e2e-failed-retry-01" \
  -d '{"pipeline":"transform-e2e","payload":{"entity_id":"ent-e2e-3","value":7}}' \
  | node -e "const d=JSON.parse(require('fs').readFileSync(0,'utf8')); console.log(d.job_id);")"

# Wait for all three jobs to reach COMPLETED through real PG worker + real Kafka 3.9.0 relay
for jid in "${COMPLETED_JOB_ID}" "${PURGED_JOB_ID}" "${FAILED_JOB_ID}"; do
  for i in $(seq 1 60); do
    st="$(curl -fsS -H "Authorization: Bearer ${GLOBAL_OPS_TOKEN}" "http://127.0.0.1:${PROXY_BIZ_PORT}/api/v1/jobs/${jid}" \
      | node -e "const d=JSON.parse(require('fs').readFileSync(0,'utf8')); console.log(d.status);")"
    if [[ "${st}" == "COMPLETED" ]]; then
      break
    fi
    if [[ "$i" -eq 60 ]]; then
      echo "ERROR: seeded job ${jid} did not reach COMPLETED (last status=${st})" >&2
      exit 1
    fi
    sleep 0.5
  done
done

# Mark PURGED_JOB_ID with authoritative input_purged_at tombstone and move FAILED_JOB_ID into PROCESSING_FAILED
# using migrator role on the disposable test DB so Q-08A-04 (410) and Q-08A-05 (audited retry) exercise real SQL paths.
docker exec -i -e "PGPASSWORD=ci_disposable_mig_pw_01" "${PG_CONTAINER}" \
  psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 5432 -U ew_migrator -d "${PG_DB}" >/dev/null <<SQL
UPDATE eventworks.jobs
   SET input_purged_at = clock_timestamp()
 WHERE id = '${PURGED_JOB_ID}';

DELETE FROM eventworks.publications WHERE job_id = '${FAILED_JOB_ID}';
DELETE FROM eventworks.results WHERE job_id = '${FAILED_JOB_ID}';
UPDATE eventworks.jobs
   SET status = 'PROCESSING_FAILED',
       failure_code = 'PROCESSOR_TRANSIENT',
       failure_retryable = true,
       updated_at = clock_timestamp()
 WHERE id = '${FAILED_JOB_ID}';
SQL

# 7. Execute Playwright Q-08A E2E suite against real backend + built web/dist
E2E_EXIT=0
E2E_STATUS="PASS"
pushd web >/dev/null
if ! EW_E2E_BASE_URL="http://127.0.0.1:${PROXY_BIZ_PORT}" \
  EW_E2E_FOUNDATION_BASE_URL="http://127.0.0.1:${PROXY_FOUND_PORT}" \
  EW_E2E_OIDC_BASE_URL="http://127.0.0.1:${PROXY_OIDC_PORT}" \
  EW_E2E_OIDC_IDP_URL="${OIDC_ISSUER}" \
  EW_E2E_TOKEN_GLOBAL_OPS="${GLOBAL_OPS_TOKEN}" \
  EW_E2E_TOKEN_SCOPED_OPS="${SCOPED_OPS_TOKEN}" \
  EW_E2E_TOKEN_ALICE="${ALICE_TOKEN}" \
  EW_E2E_TOKEN_BOB="${BOB_TOKEN}" \
  EW_E2E_JOB_COMPLETED_ID="${COMPLETED_JOB_ID}" \
  EW_E2E_JOB_FAILED_ID="${FAILED_JOB_ID}" \
  EW_E2E_JOB_PURGED_ID="${PURGED_JOB_ID}" \
  npx playwright test; then
  E2E_EXIT=1
  E2E_STATUS="FAIL"
fi
popd >/dev/null

# 8. Emit sanitized structured evidence for ci-required
go run ./tools/testevidence record-check \
  --job web-e2e-integration \
  --commit "${GITHUB_SHA:-$(git rev-parse HEAD)}" \
  --ref "${GITHUB_REF:-$(git rev-parse --abbrev-ref HEAD)}" \
  --workflow "${GITHUB_WORKFLOW:-local}" \
  --run-id "${GITHUB_RUN_ID:-local}" \
  --go-version "$(go env GOVERSION 2>/dev/null || echo unknown)" \
  --scope "real-backend-playwright-q08a-pg-16.13-kafka-3.9.0-built-web-dist" \
  --fixture "${PG_FIXTURE_IMAGE:-postgres:16.13}" \
  --fixture "${KAFKA_FIXTURE_IMAGE:-apache/kafka:3.9.0}" \
  --check "q08a_real_backend_playwright=${E2E_STATUS}" \
  --exit-code "${E2E_EXIT}" \
  --out-json "${OUT_DIR}/web-e2e-integration.json" \
  --out-md "${OUT_DIR}/web-e2e-integration.md"

if [[ -n "${GITHUB_STEP_SUMMARY:-}" && -f "${OUT_DIR}/web-e2e-integration.md" ]]; then
  cat "${OUT_DIR}/web-e2e-integration.md" >> "${GITHUB_STEP_SUMMARY}"
fi

exit "${E2E_EXIT}"
