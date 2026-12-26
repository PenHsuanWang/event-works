#!/usr/bin/env bash
# Provisions an isolated, disposable, job-owned PostgreSQL 16.13 container bound
# strictly to 127.0.0.1 for CIH-PR01 integration tests.
#
# Preserves all EVENTWORKS_TEST_PG_* destructive-test safeguards:
#   - Database name ends with `_test` (`eventworks_ci_test`)
#   - Database comment sentinel equals `eventworks_disposable_test_db`
#   - Distinct `ew_migrator` (CREATEROLE on disposable CI cluster only) and
#     least-privilege `ew_runtime` roles
#   - Never prints credentials to stdout/stderr
set -euo pipefail

CONTAINER_NAME="${EW_CI_PG_CONTAINER:-ew-ci-postgres}"
PG_IMAGE="${EW_CI_PG_IMAGE:-postgres:16.13}"
PG_PORT="${EW_CI_PG_PORT:-15432}"
PG_DB="${EW_CI_PG_DB:-eventworks_ci_test}"
PG_SUPER_PASS="${EW_CI_PG_SUPER_PASS:-ci_disposable_super_pw_01}"
PG_MIG_PASS="${EW_CI_PG_MIG_PASS:-ci_disposable_mig_pw_01}"
PG_RUN_PASS="${EW_CI_PG_RUN_PASS:-ci_disposable_run_pw_01}"

docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true

docker run -d \
  --name "${CONTAINER_NAME}" \
  -p "127.0.0.1:${PG_PORT}:5432" \
  -e "POSTGRES_USER=postgres" \
  -e "POSTGRES_PASSWORD=${PG_SUPER_PASS}" \
  -e "POSTGRES_DB=postgres" \
  "${PG_IMAGE}" >/dev/null

for i in $(seq 1 60); do
  if docker exec "${CONTAINER_NAME}" pg_isready -U postgres -d postgres >/dev/null 2>&1; then
    break
  fi
  if [[ "$i" -eq 60 ]]; then
    echo "ERROR: disposable PostgreSQL fixture failed to become ready" >&2
    exit 1
  fi
  sleep 1
done

docker exec -i "${CONTAINER_NAME}" psql -v ON_ERROR_STOP=1 -U postgres -d postgres >/dev/null <<SQL
CREATE ROLE ew_migrator LOGIN CREATEDB CREATEROLE PASSWORD '${PG_MIG_PASS}';
CREATE ROLE ew_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT PASSWORD '${PG_RUN_PASS}';
CREATE DATABASE ${PG_DB} OWNER ew_migrator;
COMMENT ON DATABASE ${PG_DB} IS 'eventworks_disposable_test_db';
REVOKE CONNECT ON DATABASE ${PG_DB} FROM PUBLIC;
GRANT CONNECT ON DATABASE ${PG_DB} TO ew_migrator;
GRANT CONNECT ON DATABASE ${PG_DB} TO ew_runtime;
SQL

docker exec -i "${CONTAINER_NAME}" psql -v ON_ERROR_STOP=1 -U postgres -d "${PG_DB}" >/dev/null <<SQL
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SQL

# Verify live disposable comment sentinel without printing credentials.
SENTINEL="$(docker exec "${CONTAINER_NAME}" psql -tAq -U postgres -d "${PG_DB}" -c "SELECT shobj_description(oid, 'pg_database') FROM pg_database WHERE datname = '${PG_DB}';")"
if [[ "${SENTINEL}" != "eventworks_disposable_test_db" ]]; then
  echo "ERROR: disposable PostgreSQL comment sentinel mismatch (got '${SENTINEL}')" >&2
  exit 1
fi

echo "Disposable PostgreSQL fixture ready: image=${PG_IMAGE} host=127.0.0.1:${PG_PORT} db=${PG_DB} sentinel=verified"
