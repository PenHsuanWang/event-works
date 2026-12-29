#!/usr/bin/env bash
# Provisions an isolated, disposable, run-owned PostgreSQL 16.13 container bound
# strictly to 127.0.0.1 for CIH-PR01 integration tests (CIH-F05).
#
# Preserves all EVENTWORKS_TEST_PG_* destructive-test safeguards:
#   - Database name ends with `_test` (`eventworks_ci_test`)
#   - Database comment sentinel equals `eventworks_disposable_test_db`
#   - Distinct `ew_migrator` (CREATEROLE on disposable CI cluster only) and
#     least-privilege `ew_runtime` roles
#   - Verifies readiness against the FINAL TCP listener (127.0.0.1:5432, never
#     the temporary unix-socket initdb server) AND verifies actual TCP auth for
#     BOTH `ew_migrator` and `ew_runtime`
#   - Uses run-owned labeled containers; refuses to delete unrelated containers
#   - Records actual inspected fixture image digest and PostgreSQL version
#   - Never prints credentials to stdout/stderr
set -euo pipefail

RUN_SUFFIX="${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
CONTAINER_NAME="${EW_CI_PG_CONTAINER:-ew-ci-pg-${RUN_SUFFIX}}"
PG_IMAGE="${EW_CI_PG_IMAGE:-postgres:16.13}"
PG_PORT="${EW_CI_PG_PORT:-15432}"
PG_DB="${EW_CI_PG_DB:-eventworks_ci_test}"
PG_SUPER_PASS="${EW_CI_PG_SUPER_PASS:-ci_disposable_super_pw_01}"
PG_MIG_PASS="${EW_CI_PG_MIG_PASS:-ci_disposable_mig_pw_01}"
PG_RUN_PASS="${EW_CI_PG_RUN_PASS:-ci_disposable_run_pw_01}"
META_FILE="${EW_CI_PG_META_FILE:-}"

if docker inspect "${CONTAINER_NAME}" >/dev/null 2>&1; then
  OWNED="$(docker inspect --format='{{index .Config.Labels "eventworks.ci.owned"}}' "${CONTAINER_NAME}" 2>/dev/null || echo '')"
  if [[ "${OWNED}" == "true" ]]; then
    docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
  else
    echo "ERROR: refusing to remove pre-existing non-CI container '${CONTAINER_NAME}'" >&2
    exit 1
  fi
fi

docker run -d \
  --name "${CONTAINER_NAME}" \
  --label "eventworks.ci.owned=true" \
  --label "eventworks.ci.run=${RUN_SUFFIX}" \
  -p "127.0.0.1:${PG_PORT}:5432" \
  -e "POSTGRES_USER=postgres" \
  -e "POSTGRES_PASSWORD=${PG_SUPER_PASS}" \
  -e "POSTGRES_DB=postgres" \
  "${PG_IMAGE}" >/dev/null

# Wait specifically for the FINAL TCP listener (127.0.0.1:5432) so we never race
# against Postgres's temporary unix-socket-only initdb server.
for i in $(seq 1 60); do
  if docker exec -e "PGPASSWORD=${PG_SUPER_PASS}" "${CONTAINER_NAME}" \
    psql -h 127.0.0.1 -p 5432 -U postgres -d postgres -tAq -c "SELECT 1;" >/dev/null 2>&1; then
    break
  fi
  if [[ "$i" -eq 60 ]]; then
    echo "ERROR: disposable PostgreSQL final TCP listener failed to become ready" >&2
    exit 1
  fi
  sleep 1
done

docker exec -i -e "PGPASSWORD=${PG_SUPER_PASS}" "${CONTAINER_NAME}" \
  psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 5432 -U postgres -d postgres >/dev/null <<SQL
CREATE ROLE ew_migrator LOGIN CREATEDB CREATEROLE PASSWORD '${PG_MIG_PASS}';
CREATE ROLE ew_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '${PG_RUN_PASS}';
CREATE DATABASE ${PG_DB} OWNER ew_migrator;
COMMENT ON DATABASE ${PG_DB} IS 'eventworks_disposable_test_db';
REVOKE CONNECT ON DATABASE ${PG_DB} FROM PUBLIC;
GRANT CONNECT ON DATABASE ${PG_DB} TO ew_migrator;
GRANT CONNECT ON DATABASE ${PG_DB} TO ew_runtime;
SQL

docker exec -i -e "PGPASSWORD=${PG_SUPER_PASS}" "${CONTAINER_NAME}" \
  psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 5432 -U postgres -d "${PG_DB}" >/dev/null <<SQL
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SQL

# Verify live TCP authentication and sentinel for BOTH intended test roles (CIH-F05).
MIG_CHECK="$(docker exec -e "PGPASSWORD=${PG_MIG_PASS}" "${CONTAINER_NAME}" \
  psql -h 127.0.0.1 -p 5432 -U ew_migrator -d "${PG_DB}" -tAq \
  -c "SELECT current_database() || '|' || current_user || '|' || COALESCE(shobj_description(oid, 'pg_database'), '') FROM pg_database WHERE datname = current_database();")"
if [[ "${MIG_CHECK}" != "${PG_DB}|ew_migrator|eventworks_disposable_test_db" ]]; then
  echo "ERROR: ew_migrator TCP identity/sentinel verification failed (got '${MIG_CHECK}')" >&2
  exit 1
fi

RUN_CHECK="$(docker exec -e "PGPASSWORD=${PG_RUN_PASS}" "${CONTAINER_NAME}" \
  psql -h 127.0.0.1 -p 5432 -U ew_runtime -d "${PG_DB}" -tAq \
  -c "SELECT current_database() || '|' || current_user || '|' || COALESCE(shobj_description(oid, 'pg_database'), '') FROM pg_database WHERE datname = current_database();")"
if [[ "${RUN_CHECK}" != "${PG_DB}|ew_runtime|eventworks_disposable_test_db" ]]; then
  echo "ERROR: ew_runtime TCP identity/sentinel verification failed (got '${RUN_CHECK}')" >&2
  exit 1
fi

# Verify host-side loopback TCP port reachability.
for i in $(seq 1 15); do
  if (echo >/dev/tcp/127.0.0.1/"${PG_PORT}") >/dev/null 2>&1; then
    break
  fi
  if [[ "$i" -eq 15 ]]; then
    echo "ERROR: host loopback port 127.0.0.1:${PG_PORT} unreachable" >&2
    exit 1
  fi
  sleep 1
done

INSPECTED_DIGEST="$(docker inspect --format='{{index .RepoDigests 0}}' "${PG_IMAGE}" 2>/dev/null || echo "${PG_IMAGE}")"
PG_SERVER_VER="$(docker exec -e "PGPASSWORD=${PG_MIG_PASS}" "${CONTAINER_NAME}" \
  psql -h 127.0.0.1 -p 5432 -U ew_migrator -d "${PG_DB}" -tAq -c "SHOW server_version;" 2>/dev/null || echo 'unknown')"

if [[ -n "${META_FILE}" ]]; then
  mkdir -p "$(dirname "${META_FILE}")"
  cat > "${META_FILE}" <<EOF
PG_CONTAINER_NAME=${CONTAINER_NAME}
PG_FIXTURE_IMAGE=${INSPECTED_DIGEST}
PG_SERVER_VERSION=${PG_SERVER_VER}
EOF
fi

echo "Disposable PostgreSQL fixture ready: container=${CONTAINER_NAME} image=${INSPECTED_DIGEST} version=${PG_SERVER_VER} host=127.0.0.1:${PG_PORT} db=${PG_DB} sentinel=verified"
