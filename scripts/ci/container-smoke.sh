#!/usr/bin/env bash
# Builds the actual EventWorks Dockerfile from candidate source and executes
# hard runtime assertions for Foundation profile security, migration CLI routing
# (distinct from real database migration), health/readiness, unavailable business
# route, and graceful idle SIGTERM exit.
#
# CIH-F01 & CIH-F05:
#   - Preserves actual `docker run` exit codes (never uses `|| true` to discard them)
#   - Asserts canonical redacted CLI error codes (`INVALID_CONFIG`, `INVALID_COMMAND`)
#   - Uses run-owned labeled containers; never deletes unrelated pre-existing containers
#   - Explicitly distinguishes Foundation idle shutdown from full active business drain
set -euo pipefail

RUN_SUFFIX="${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
OUT_DIR="${EW_CI_EVIDENCE_DIR:-ci-evidence}"
JOB_ID="${EW_CI_JOB_ID:-container-smoke}"
IMAGE_TAG="${EW_CI_IMAGE_TAG:-eventworks-ci-smoke:${RUN_SUFFIX}}"
CONTAINER_NAME="${EW_CI_SMOKE_CONTAINER:-ew-ci-smoke-${RUN_SUFFIX}}"
HTTP_PORT="${EW_CI_SMOKE_PORT:-18080}"
BUILD_VERSION="${BUILD_VERSION:-0.7.0-ci}"
GIT_COMMIT="${GITHUB_SHA:-$(git rev-parse HEAD)}"
BUILD_TIME="${BUILD_TIME:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}"

mkdir -p "${OUT_DIR}"
CHECKS=()
OVERALL_EXIT=0

record_result() {
  local name="$1"
  local status="$2"
  CHECKS+=(--check "${name}=${status}")
  if [[ "${status}" != "PASS" ]]; then
    OVERALL_EXIT=1
  fi
}

safe_remove_owned_container() {
  local cname="$1"
  if docker inspect "${cname}" >/dev/null 2>&1; then
    local owned
    owned="$(docker inspect --format='{{index .Config.Labels "eventworks.ci.owned"}}' "${cname}" 2>/dev/null || echo '')"
    if [[ "${owned}" == "true" ]]; then
      docker rm -f "${cname}" >/dev/null 2>&1 || true
    else
      echo "ERROR: refusing to remove pre-existing non-CI container '${cname}'" >&2
      return 1
    fi
  fi
}

cleanup() {
  safe_remove_owned_container "${CONTAINER_NAME}" || true
}
trap cleanup EXIT

safe_remove_owned_container "${CONTAINER_NAME}"

# 1. Build actual candidate Dockerfile (including embedded migrations).
BUILD_ARGS=(
  --build-arg "BUILD_VERSION=${BUILD_VERSION}"
  --build-arg "GIT_COMMIT=${GIT_COMMIT}"
  --build-arg "BUILD_TIME=${BUILD_TIME}"
)
if [[ -n "${GO_BUILDER_IMAGE:-}" ]]; then
  BUILD_ARGS+=(--build-arg "GO_BUILDER_IMAGE=${GO_BUILDER_IMAGE}")
fi
if [[ -n "${RUNTIME_BASE_IMAGE:-}" ]]; then
  BUILD_ARGS+=(--build-arg "RUNTIME_BASE_IMAGE=${RUNTIME_BASE_IMAGE}")
fi

if docker build "${BUILD_ARGS[@]}" -t "${IMAGE_TAG}" .; then
  record_result "docker_build_candidate_dockerfile" "PASS"
else
  record_result "docker_build_candidate_dockerfile" "FAIL"
fi

LOCAL_IMAGE_ID="$(docker inspect --format='{{.Id}}' "${IMAGE_TAG}" 2>/dev/null || echo 'unknown')"
IMAGE_USER="$(docker inspect --format='{{.Config.User}}' "${IMAGE_TAG}" 2>/dev/null || echo '')"
if [[ "${IMAGE_USER}" == "65532:65532" ]]; then
  record_result "image_default_user_65532" "PASS"
else
  echo "FAIL: expected image user 65532:65532, got '${IMAGE_USER}'" >&2
  record_result "image_default_user_65532" "FAIL"
fi

# 2. Verify build identity OCI label matches candidate commit.
LABEL_REV="$(docker inspect --format='{{index .Config.Labels "org.opencontainers.image.revision"}}' "${IMAGE_TAG}" 2>/dev/null || echo '')"
if [[ "${LABEL_REV}" == "${GIT_COMMIT}" ]]; then
  record_result "oci_revision_label_matches_head" "PASS"
else
  echo "FAIL: OCI revision label '${LABEL_REV}' != '${GIT_COMMIT}'" >&2
  record_result "oci_revision_label_matches_head" "FAIL"
fi

# 3. Verify `eventworks migrate` CLI routing (command routing ONLY, not real DB migration)
#    preserving actual docker run exit status and asserting canonical redacted error code.
MIG_EC=0
MIG_OUT="$(docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges:true --user=65532:65532 "${IMAGE_TAG}" migrate 2>&1)" || MIG_EC=$?
if [[ "${MIG_EC}" -eq 1 ]] && echo "${MIG_OUT}" | grep -q '"error_code":"INVALID_CONFIG"' && ! echo "${MIG_OUT}" | grep -q '"error_code":"INVALID_COMMAND"'; then
  record_result "migrate_cli_routing_invalid_config_exit_1" "PASS"
else
  echo "FAIL: expected 'eventworks migrate' (missing DSN) exit=1 + error_code=INVALID_CONFIG, got exit=${MIG_EC} out=${MIG_OUT}" >&2
  record_result "migrate_cli_routing_invalid_config_exit_1" "FAIL"
fi

UNK_EC=0
BAD_CMD_OUT="$(docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges:true --user=65532:65532 "${IMAGE_TAG}" unknown-subcmd 2>&1)" || UNK_EC=$?
if [[ "${UNK_EC}" -eq 1 ]] && echo "${BAD_CMD_OUT}" | grep -q '"error_code":"INVALID_COMMAND"'; then
  record_result "unknown_cli_command_invalid_command_exit_1" "PASS"
else
  echo "FAIL: expected unknown subcommand exit=1 + error_code=INVALID_COMMAND, got exit=${UNK_EC} out=${BAD_CMD_OUT}" >&2
  record_result "unknown_cli_command_invalid_command_exit_1" "FAIL"
fi

# 4. Run Foundation profile container with hardened flags matching compose.release.yaml.
docker run -d \
  --name "${CONTAINER_NAME}" \
  --label "eventworks.ci.owned=true" \
  --label "eventworks.ci.run=${RUN_SUFFIX}" \
  --user "65532:65532" \
  --read-only \
  --cap-drop=ALL \
  --security-opt=no-new-privileges:true \
  -p "127.0.0.1:${HTTP_PORT}:8080" \
  -e "EVENTWORKS_HTTP_ADDR=:8080" \
  -e "EVENTWORKS_BUSINESS_ENABLED=false" \
  "${IMAGE_TAG}" >/dev/null

# Assert runtime security attributes via docker inspect.
INSPECT_USER="$(docker inspect --format='{{.Config.User}}' "${CONTAINER_NAME}")"
INSPECT_RO="$(docker inspect --format='{{.HostConfig.ReadonlyRootfs}}' "${CONTAINER_NAME}")"
INSPECT_CAP="$(docker inspect --format='{{join .HostConfig.CapDrop ","}}' "${CONTAINER_NAME}")"
INSPECT_SEC="$(docker inspect --format='{{join .HostConfig.SecurityOpt ","}}' "${CONTAINER_NAME}")"

if [[ "${INSPECT_USER}" == "65532:65532" && "${INSPECT_RO}" == "true" && "${INSPECT_CAP}" == *"ALL"* && "${INSPECT_SEC}" == *"no-new-privileges:true"* ]]; then
  record_result "runtime_nonroot_ro_capdrop_secopt" "PASS"
else
  echo "FAIL: runtime security mismatch user=${INSPECT_USER} ro=${INSPECT_RO} cap=${INSPECT_CAP} sec=${INSPECT_SEC}" >&2
  record_result "runtime_nonroot_ro_capdrop_secopt" "FAIL"
fi

# 5. Assert Foundation /healthz 200, /readyz 200, and POST /api/v1/jobs 404.
HEALTH_EC=0
HEALTH_BODY="$(curl --retry 20 --retry-connrefused --retry-delay 1 --max-time 3 -fsS "http://127.0.0.1:${HTTP_PORT}/healthz")" || HEALTH_EC=$?
if [[ "${HEALTH_EC}" -eq 0 ]] && echo "${HEALTH_BODY}" | grep -q '"status":"ok"'; then
  record_result "foundation_healthz_200" "PASS"
else
  echo "FAIL: /healthz exit=${HEALTH_EC} body='${HEALTH_BODY}'" >&2
  record_result "foundation_healthz_200" "FAIL"
fi

READY_EC=0
READY_BODY="$(curl --max-time 3 -fsS "http://127.0.0.1:${HTTP_PORT}/readyz")" || READY_EC=$?
if [[ "${READY_EC}" -eq 0 ]] && echo "${READY_BODY}" | grep -q '"status":"ready"'; then
  record_result "foundation_readyz_200" "PASS"
else
  echo "FAIL: /readyz exit=${READY_EC} body='${READY_BODY}'" >&2
  record_result "foundation_readyz_200" "FAIL"
fi

BIZ_EC=0
BIZ_CODE="$(curl -s -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:${HTTP_PORT}/api/v1/jobs")" || BIZ_EC=$?
if [[ "${BIZ_EC}" -eq 0 && "${BIZ_CODE}" == "404" ]]; then
  record_result "foundation_business_route_404" "PASS"
else
  echo "FAIL: expected POST /api/v1/jobs HTTP 404 in Foundation mode, got exit=${BIZ_EC} code=${BIZ_CODE}" >&2
  record_result "foundation_business_route_404" "FAIL"
fi

# 6. Assert graceful Foundation idle SIGTERM exit code 0 (NOT active business drain).
docker stop -t 35 "${CONTAINER_NAME}" >/dev/null
EXIT_CODE="$(docker inspect --format='{{.State.ExitCode}}' "${CONTAINER_NAME}")"
if [[ "${EXIT_CODE}" == "0" ]]; then
  record_result "foundation_idle_sigterm_exit_0" "PASS"
else
  echo "FAIL: expected exit code 0 on SIGTERM, got ${EXIT_CODE}" >&2
  record_result "foundation_idle_sigterm_exit_0" "FAIL"
fi

RECORD_CMD=(
  go run ./tools/testevidence record-check
  --job "${JOB_ID}"
  --commit "${GIT_COMMIT}"
  --ref "${GITHUB_REF:-$(git rev-parse --abbrev-ref HEAD)}"
  --workflow "${GITHUB_WORKFLOW:-local}"
  --run-id "${GITHUB_RUN_ID:-local}"
  --go-version "$(go env GOVERSION)"
  --scope "foundation-container-smoke-and-migrate-cli-routing-not-active-business-drain"
  --tool "local_image_config_id=${LOCAL_IMAGE_ID}"
  --tool "build_version=${BUILD_VERSION}"
  --exit-code "${OVERALL_EXIT}"
  --out-json "${OUT_DIR}/${JOB_ID}.json"
  --out-md "${OUT_DIR}/${JOB_ID}.md"
)
if [[ ${#CHECKS[@]} -gt 0 ]]; then
  RECORD_CMD+=("${CHECKS[@]}")
fi
"${RECORD_CMD[@]}"

if [[ -n "${GITHUB_STEP_SUMMARY:-}" && -f "${OUT_DIR}/${JOB_ID}.md" ]]; then
  cat "${OUT_DIR}/${JOB_ID}.md" >> "${GITHUB_STEP_SUMMARY}"
fi

exit "${OVERALL_EXIT}"
