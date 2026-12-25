#!/usr/bin/env bash
# EW-PR07 Effective Release Artifact & Structural Deployment Preflight Gate
# (Decisions X & Y; F03, F03-A, F06, F06-A).
#
# Enforces ONE authoritative reviewed application image registry manifest digest
# (`APP_IMAGE`, distinct from local Docker image config ID `.Id`) across:
#   - Release Foundation / Business Compose (resolved via actual `docker compose config`)
#   - Release Migration Compose (resolved via actual `docker compose config`)
#   - Rendered Kubernetes Deployment (every container & initContainer checked structurally)
#   - Rendered Kubernetes Migration Job (every container & initContainer checked structurally)
#
# Approved candidate supply-chain tools (pinned versions; run only where installed):
#   - Syft  v1.26.1 (Apache-2.0) — SPDX JSON SBOM generation
#   - Trivy v0.62.1 (Apache-2.0) — Container image vulnerability scan

set -euo pipefail

DIGEST_RE='@sha256:[0-9a-f]{64}$'
SHA40_RE='^[0-9a-f]{40}$'
RFC3339_RE='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$'
PLACEHOLDER_RE='example\.invalid|CHANGE_ME|REPLACE_ME|ghcr\.io/OWNER/'
RFC5737_CIDR_RE='(192\.0\.2\.|198\.51\.100\.|203\.0\.113\.)'

CONFIG_FILE=""
MANIFEST_FILE=""
MIGRATE_MANIFEST_FILE=""
COMPOSE_FILES=()
COMPOSE_MIGRATE_FILES=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config)
      CONFIG_FILE="${2:-}"
      shift 2
      ;;
    --compose-file)
      COMPOSE_FILES+=("${2:-}")
      shift 2
      ;;
    --compose-migrate)
      COMPOSE_MIGRATE_FILES+=("${2:-}")
      shift 2
      ;;
    --rendered-manifests)
      MANIFEST_FILE="${2:-}"
      shift 2
      ;;
    --migrate-manifests)
      MIGRATE_MANIFEST_FILE="${2:-}"
      shift 2
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

fail() {
  echo "PREFLIGHT FAIL: $1" >&2
  exit 1
}

strip_yaml_comments() {
  sed 's/#.*$//' "$1"
}

# 1. Verify ONE authoritative immutable application image digest & base digests (F03-A).
[[ -n "${GO_BUILDER_IMAGE:-}" ]] || fail "GO_BUILDER_IMAGE must be set"
[[ -n "${RUNTIME_BASE_IMAGE:-}" ]] || fail "RUNTIME_BASE_IMAGE must be set"
[[ -n "${APP_IMAGE:-}" ]] || fail "APP_IMAGE must be set to the single reviewed application registry manifest digest"

[[ "${GO_BUILDER_IMAGE}" =~ ${DIGEST_RE} ]] || fail "GO_BUILDER_IMAGE must be pinned to an immutable @sha256:<64hex> digest (got: ${GO_BUILDER_IMAGE})"
[[ "${RUNTIME_BASE_IMAGE}" =~ ${DIGEST_RE} ]] || fail "RUNTIME_BASE_IMAGE must be pinned to an immutable @sha256:<64hex> digest (got: ${RUNTIME_BASE_IMAGE})"
[[ "${APP_IMAGE}" =~ ${DIGEST_RE} ]] || fail "APP_IMAGE must be pinned to an immutable registry manifest @sha256:<64hex> digest (got: ${APP_IMAGE})"
if [[ "${APP_IMAGE}" =~ ${PLACEHOLDER_RE} ]]; then
  fail "APP_IMAGE contains unresolved placeholder reference (${APP_IMAGE})"
fi

# F03-A: Reject conflicting APP_IMAGE vs EVENTWORKS_IMAGE unconditionally.
if [[ -n "${EVENTWORKS_IMAGE:-}" && "${EVENTWORKS_IMAGE}" != "${APP_IMAGE}" ]]; then
  fail "conflicting application image references: APP_IMAGE (${APP_IMAGE}) != EVENTWORKS_IMAGE (${EVENTWORKS_IMAGE})"
fi
RESOLVED_EW_IMAGE="${APP_IMAGE}"

[[ -n "${BUILD_VERSION:-}" && "${BUILD_VERSION}" != "dev" ]] || fail "BUILD_VERSION must be an explicit non-dev release identifier"
[[ -n "${GIT_COMMIT:-}" && "${GIT_COMMIT}" =~ ${SHA40_RE} ]] || fail "GIT_COMMIT must be a 40-character lowercase git SHA"
[[ -n "${BUILD_TIME:-}" && "${BUILD_TIME}" =~ ${RFC3339_RE} ]] || fail "BUILD_TIME must be RFC3339 UTC (YYYY-MM-DDTHH:MM:SSZ)"

EFFECTIVE_SHUTDOWN_SEC=25
NEEDS_CERT_MOUNT=0
DIAG_ADDR=""
DIAG_BEARER_ENV=""

# 2. Validate actual business configuration file when provided (F06 / F06-A).
if [[ -n "${CONFIG_FILE}" ]]; then
  [[ -f "${CONFIG_FILE}" ]] || fail "config file not found: ${CONFIG_FILE}"
  if grep -Eqi "${PLACEHOLDER_RE}" "${CONFIG_FILE}"; then
    fail "config file ${CONFIG_FILE} contains unresolved placeholder endpoints or secrets"
  fi
  if grep -Eqi '"require_tls"[[:space:]]*:[[:space:]]*false' "${CONFIG_FILE}"; then
    fail "config file ${CONFIG_FILE} disables require_tls; governed release requires verified TLS"
  fi
  if grep -Eqi '"allow_insecure_test_mode"[[:space:]]*:[[:space:]]*true' "${CONFIG_FILE}"; then
    fail "config file ${CONFIG_FILE} enables allow_insecure_test_mode; forbidden in release"
  fi
  if grep -Eqi '"(input|output)_schema_file"[[:space:]]*:[[:space:]]*"[^"]*\.\.' "${CONFIG_FILE}"; then
    fail "config file ${CONFIG_FILE} uses relative parent traversal (..) in schema mount path"
  fi

  cfg_shutdown=$(grep -Eo '"shutdown_timeout_seconds"[[:space:]]*:[[:space:]]*[0-9]+' "${CONFIG_FILE}" | head -n1 | grep -Eo '[0-9]+$' || true)
  if [[ -n "${cfg_shutdown}" ]]; then
    if (( cfg_shutdown < 5 || cfg_shutdown > 300 )); then
      fail "config shutdown_timeout_seconds (${cfg_shutdown}s) out of safe bounds [5, 300]"
    fi
    EFFECTIVE_SHUTDOWN_SEC="${cfg_shutdown}"
  fi

  if grep -Eq '"(ca_cert_file|tls_cert_file|tls_key_file|client_cert_file|client_key_file)"[[:space:]]*:[[:space:]]*"[^"]+"' "${CONFIG_FILE}"; then
    NEEDS_CERT_MOUNT=1
  fi

  DIAG_ADDR=$(awk '
    /"diagnostics"[[:space:]]*:/ { in_diag=1 }
    in_diag && /"addr"[[:space:]]*:/ {
      sub(/.*"addr"[[:space:]]*:[[:space:]]*"/, "");
      sub(/".*/, "");
      print;
      exit
    }
    in_diag && /\}/ { in_diag=0 }
  ' "${CONFIG_FILE}")
  DIAG_BEARER_ENV=$(awk '
    /"diagnostics"[[:space:]]*:/ { in_diag=1 }
    in_diag && /"bearer_token_env"[[:space:]]*:/ {
      sub(/.*"bearer_token_env"[[:space:]]*:[[:space:]]*"/, "");
      sub(/".*/, "");
      print;
      exit
    }
    in_diag && /\}/ { in_diag=0 }
  ' "${CONFIG_FILE}")

  if [[ -n "${DIAG_ADDR}" ]]; then
    if [[ "${DIAG_ADDR}" != 127.0.0.1:* && "${DIAG_ADDR}" != localhost:* && "${DIAG_ADDR}" != \[::1\]:* ]]; then
      if ! grep -Eq '"tls_cert_file"[[:space:]]*:[[:space:]]*"[^"]+"' "${CONFIG_FILE}" \
        || ! grep -Eq '"tls_key_file"[[:space:]]*:[[:space:]]*"[^"]+"' "${CONFIG_FILE}" \
        || [[ -z "${DIAG_BEARER_ENV}" ]]; then
        fail "non-loopback diagnostics.addr (${DIAG_ADDR}) requires tls_cert_file, tls_key_file, and bearer_token_env"
      fi
    fi
  fi
fi

MIN_GRACE_SEC=$((EFFECTIVE_SHUTDOWN_SEC + 10))

# Helper: validate a release Compose stack both raw and resolved via `docker compose config` (F03-A & F06-A).
validate_compose_stack() {
  local expected_service="$1"
  shift
  local files=("$@")
  local fargs=()

  for cf in "${files[@]}"; do
    [[ -f "${cf}" ]] || fail "compose file not found: ${cf}"
    local clean_cf
    clean_cf="$(strip_yaml_comments "${cf}")"
    # Reject implicit build or mixed build+image in ANY release Compose file.
    if grep -Eq '^[[:space:]]+build:' <<< "${clean_cf}"; then
      fail "release compose file ${cf} contains 'build:'; release deployment must consume single reviewed APP_IMAGE without implicit rebuild"
    fi
    fargs+=("-f" "${cf}")
  done

  if ! command -v docker >/dev/null 2>&1 || ! docker compose version >/dev/null 2>&1; then
    fail "docker compose CLI is required to resolve effective release Compose configuration"
  fi

  # Resolve effective merged Compose YAML using the authoritative APP_IMAGE.
  # Supply non-secret synthetic placeholders ONLY for required variable interpolation
  # when not already set in the environment so static preflight inspects effective structure.
  local resolved
  if ! resolved=$(
    EVENTWORKS_IMAGE="${RESOLVED_EW_IMAGE}" \
    EVENTWORKS_CONFIG_HOST_PATH="${EVENTWORKS_CONFIG_HOST_PATH:-/tmp/preflight-config.json}" \
    EVENTWORKS_CA_BUNDLE_HOST_PATH="${EVENTWORKS_CA_BUNDLE_HOST_PATH:-/tmp/preflight-ca.crt}" \
    EVENTWORKS_DATABASE_DSN="${EVENTWORKS_DATABASE_DSN:-postgres://ew_runtime:preflight@db.internal:5432/eventworks?sslmode=verify-full}" \
    EVENTWORKS_MIGRATOR_DSN="${EVENTWORKS_MIGRATOR_DSN:-postgres://ew_migrator:preflight@db.internal:5432/eventworks?sslmode=verify-full}" \
    EVENTWORKS_KAFKA_SASL_USERNAME="${EVENTWORKS_KAFKA_SASL_USERNAME:-preflight-user}" \
    EVENTWORKS_KAFKA_SASL_PASSWORD="${EVENTWORKS_KAFKA_SASL_PASSWORD:-preflight-pass}" \
    EVENTWORKS_CURSOR_HMAC_SECRET="${EVENTWORKS_CURSOR_HMAC_SECRET:-0123456789abcdef0123456789abcdef}" \
    docker compose "${fargs[@]}" config 2>&1
  ); then
    fail "docker compose config failed for ${expected_service} stack: ${resolved}"
  fi

  # Structural inspection of resolved Compose services:
  # 1. Exact single expected service only (no accidental runtime/migrator/DB/Kafka services).
  local services
  services=$(awk '
    /^services:/ { in_s=1; next }
    in_s && /^[^[:space:]]/ { in_s=0 }
    in_s && /^  [A-Za-z0-9_.-]+:/ {
      s=$1; sub(/:$/, "", s); print s
    }
  ' <<< "${resolved}")
  local svc_count=0
  while IFS= read -r svc; do
    [[ -z "${svc}" ]] && continue
    svc_count=$((svc_count + 1))
    if [[ "${svc}" != "${expected_service}" ]]; then
      fail "resolved ${expected_service} Compose stack contains unexpected service '${svc}'"
    fi
  done <<< "${services}"
  if (( svc_count != 1 )); then
    fail "resolved ${expected_service} Compose stack must declare exactly 1 service (found ${svc_count})"
  fi

  # 2. Zero build blocks in resolved output.
  if grep -Eq '^[[:space:]]+build:' <<< "${resolved}"; then
    fail "resolved ${expected_service} Compose stack contains forbidden 'build:' directive"
  fi

  # 3. Every resolved image MUST equal exact authoritative APP_IMAGE digest.
  local img_count=0
  while IFS= read -r img_line; do
    [[ -z "${img_line}" ]] && continue
    img_count=$((img_count + 1))
    local img_val
    img_val=$(sed -E 's/^[[:space:]]*image:[[:space:]]*//; s/^"//; s/"$//' <<< "${img_line}")
    if [[ "${img_val}" != "${RESOLVED_EW_IMAGE}" ]]; then
      fail "resolved ${expected_service} Compose image (${img_val}) does not match authoritative APP_IMAGE (${RESOLVED_EW_IMAGE})"
    fi
  done < <(grep -E '^[[:space:]]+image:' <<< "${resolved}" || true)
  if (( img_count != 1 )); then
    fail "resolved ${expected_service} Compose stack must have exactly 1 resolved image (found ${img_count})"
  fi

  # 4. Security posture & effective stop_grace_period margin.
  if ! grep -Eq '^[[:space:]]+user:[[:space:]]*"?65532:65532"?$' <<< "${resolved}"; then
    fail "resolved ${expected_service} Compose stack missing required non-root user 65532:65532"
  fi
  for req in 'read_only: true' 'no-new-privileges:true' '- ALL'; do
    if ! grep -Fq -- "${req}" <<< "${resolved}"; then
      fail "resolved ${expected_service} Compose stack missing required security setting: ${req}"
    fi
  done
  if grep -Eq 'privileged:[[:space:]]*true|network_mode:[[:space:]]*host' <<< "${resolved}"; then
    fail "resolved ${expected_service} Compose stack contains forbidden privileged or host networking directive"
  fi

  local grace_val
  grace_val=$(grep -Eo 'stop_grace_period:[[:space:]]*[0-9]+s' <<< "${resolved}" | head -n1 | grep -Eo '[0-9]+' || true)
  [[ -n "${grace_val}" ]] || fail "resolved ${expected_service} Compose stack missing stop_grace_period"
  if (( grace_val < MIN_GRACE_SEC )); then
    fail "resolved ${expected_service} Compose stop_grace_period (${grace_val}s) < required ${MIN_GRACE_SEC}s (shutdown_timeout_seconds=${EFFECTIVE_SHUTDOWN_SEC}s + 10s)"
  fi

  # 5. Profile-specific isolation & mount checks.
  if [[ "${expected_service}" == "eventworks" ]]; then
    if (( NEEDS_CERT_MOUNT == 1 )) && ! grep -Fq '/etc/eventworks/certs' <<< "${resolved}"; then
      fail "config references TLS/CA files but resolved runtime Compose stack does not mount /etc/eventworks/certs (include compose.ca.runtime.yaml)"
    fi
    if grep -Fq 'EVENTWORKS_BUSINESS_ENABLED: "true"' <<< "${resolved}"; then
      if ! grep -Fq '/etc/eventworks/config.json' <<< "${resolved}" || ! grep -Fq '/etc/eventworks/schemas' <<< "${resolved}"; then
        fail "resolved business Compose stack missing required read-only config/schemas mounts"
      fi
    fi
  elif [[ "${expected_service}" == "eventworks-migrate" ]]; then
    if grep -Eq 'EVENTWORKS_DATABASE_DSN|EVENTWORKS_KAFKA_|EVENTWORKS_CURSOR_HMAC_SECRET|EVENTWORKS_DIAGNOSTICS_' <<< "${resolved}"; then
      fail "resolved migration Compose stack leaks runtime/Kafka/ops credentials"
    fi
  fi
}

# 3. Validate release runtime Compose stack when provided (F03-A & F06-A).
if (( ${#COMPOSE_FILES[@]} > 0 )); then
  validate_compose_stack "eventworks" "${COMPOSE_FILES[@]}"
fi

# 4. Validate release migration Compose stack when provided (F03-A & F06-A).
if (( ${#COMPOSE_MIGRATE_FILES[@]} > 0 )); then
  validate_compose_stack "eventworks-migrate" "${COMPOSE_MIGRATE_FILES[@]}"
fi

# Helper: structurally verify EVERY container/initContainer image inside a rendered K8s manifest file (F03-A).
verify_all_k8s_images_exact() {
  local file_label="$1"
  local content="$2"
  local expected_img="$3"

  local imgs
  imgs=$(grep -E '^[[:space:]]+image:[[:space:]]+' <<< "${content}" | sed -E 's/^[[:space:]]+image:[[:space:]]+//; s/^"//; s/"$//' || true)
  local count=0
  while IFS= read -r img; do
    [[ -z "${img}" ]] && continue
    count=$((count + 1))
    if [[ "${img}" != "${expected_img}" ]]; then
      fail "${file_label} contains container image (${img}) != authoritative APP_IMAGE (${expected_img})"
    fi
  done <<< "${imgs}"
  if (( count == 0 )); then
    fail "${file_label} contains zero container image declarations"
  fi
}

# 5. Structural validation of rendered Kubernetes application manifests (F03-A & F06-A).
if [[ -n "${MANIFEST_FILE}" ]]; then
  [[ -f "${MANIFEST_FILE}" ]] || fail "rendered manifest file not found: ${MANIFEST_FILE}"
  clean_m="$(strip_yaml_comments "${MANIFEST_FILE}")"

  if grep -Eqi "${PLACEHOLDER_RE}" <<< "${clean_m}"; then
    fail "rendered manifests ${MANIFEST_FILE} contain unresolved placeholder images, endpoints, or secrets"
  fi
  if grep -Eq "${RFC5737_CIDR_RE}" <<< "${clean_m}"; then
    fail "rendered manifests ${MANIFEST_FILE} still contain RFC 5737 template NetworkPolicy CIDRs (192.0.2/198.51.100/203.0.113)"
  fi

  if [[ -z "${CONFIG_FILE}" ]]; then
    emb_shutdown=$(grep -Eo '"shutdown_timeout_seconds"[[:space:]]*:[[:space:]]*[0-9]+' <<< "${clean_m}" | head -n1 | grep -Eo '[0-9]+$' || true)
    if [[ -n "${emb_shutdown}" ]]; then
      EFFECTIVE_SHUTDOWN_SEC="${emb_shutdown}"
      MIN_GRACE_SEC=$((EFFECTIVE_SHUTDOWN_SEC + 10))
    fi
  fi

  # F03-A: EVERY container/initContainer image in the rendered manifest MUST equal APP_IMAGE.
  verify_all_k8s_images_exact "${MANIFEST_FILE}" "${clean_m}" "${RESOLVED_EW_IMAGE}"

  for req in \
    "kind: Deployment" \
    "replicas: 1" \
    "type: Recreate" \
    "runAsNonRoot: true" \
    "runAsUser: 65532" \
    "runAsGroup: 65532" \
    "readOnlyRootFilesystem: true" \
    "allowPrivilegeEscalation: false" \
    "type: RuntimeDefault" \
    "automountServiceAccountToken: false" \
    "mountPath: /etc/eventworks/config" \
    "mountPath: /etc/eventworks/schemas"; do
    if ! grep -Fq "${req}" <<< "${clean_m}"; then
      fail "rendered manifests ${MANIFEST_FILE} missing required security/rollout/mount setting: ${req}"
    fi
  done

  if (( NEEDS_CERT_MOUNT == 1 )) && ! grep -Fq "mountPath: /etc/eventworks/certs" <<< "${clean_m}"; then
    fail "config references TLS/CA files but rendered manifests lack /etc/eventworks/certs mount"
  fi

  # F06-A: If non-loopback diagnostics configured, verify bearer Secret env wiring in Deployment.
  if [[ -n "${DIAG_BEARER_ENV}" ]]; then
    if ! grep -Fq "name: ${DIAG_BEARER_ENV}" <<< "${clean_m}"; then
      fail "config requires diagnostics bearer_token_env (${DIAG_BEARER_ENV}) but Deployment env does not wire it"
    fi
  fi

  for forbidden in \
    "kind: Secret" \
    "kind: StatefulSet" \
    "kind: DaemonSet" \
    "kind: Job" \
    "privileged: true" \
    "hostNetwork: true" \
    "hostPath:" \
    "type: NodePort" \
    "type: LoadBalancer" \
    "eventworks-migrator-secrets"; do
    if grep -Fq "${forbidden}" <<< "${clean_m}"; then
      fail "rendered manifests ${MANIFEST_FILE} contain forbidden directive or mixed scope: ${forbidden}"
    fi
  done

  k8s_grace=$(grep -Eo 'terminationGracePeriodSeconds:[[:space:]]*[0-9]+' <<< "${clean_m}" | head -n1 | grep -Eo '[0-9]+$' || true)
  [[ -n "${k8s_grace}" ]] || fail "rendered manifests ${MANIFEST_FILE} missing terminationGracePeriodSeconds"
  if (( k8s_grace < MIN_GRACE_SEC )); then
    fail "rendered manifests terminationGracePeriodSeconds (${k8s_grace}s) < required ${MIN_GRACE_SEC}s (shutdown_timeout_seconds=${EFFECTIVE_SHUTDOWN_SEC}s + 10s)"
  fi

  if grep -Fq "kind: Ingress" <<< "${clean_m}"; then
    ingress_doc=$(awk '/^---$/{if(in_ing) exit; buf=""; next} {buf=buf"\n"$0} /^kind: Ingress$/{in_ing=1} END{if(in_ing) print buf}' <<< "${clean_m}")
    if grep -Eq 'eventworks-diagnostics|port:[[:space:]]*9090' <<< "${ingress_doc}"; then
      fail "rendered Ingress in ${MANIFEST_FILE} exposes protected diagnostics service/port"
    fi
  fi
fi

# 6. Structural validation of rendered Kubernetes Migration Job manifests (F03-A & F06-A).
if [[ -n "${MIGRATE_MANIFEST_FILE}" ]]; then
  [[ -f "${MIGRATE_MANIFEST_FILE}" ]] || fail "migrate manifest file not found: ${MIGRATE_MANIFEST_FILE}"
  clean_mm="$(strip_yaml_comments "${MIGRATE_MANIFEST_FILE}")"

  if grep -Eqi "${PLACEHOLDER_RE}" <<< "${clean_mm}"; then
    fail "migrate manifests ${MIGRATE_MANIFEST_FILE} contain unresolved placeholders"
  fi
  if grep -Eq "${RFC5737_CIDR_RE}" <<< "${clean_mm}"; then
    fail "migrate manifests ${MIGRATE_MANIFEST_FILE} still contain RFC 5737 template CIDRs"
  fi

  # F03-A: EVERY container/initContainer image in Migration Job MUST equal exact APP_IMAGE.
  verify_all_k8s_images_exact "${MIGRATE_MANIFEST_FILE}" "${clean_mm}" "${RESOLVED_EW_IMAGE}"

  for req in \
    "kind: Job" \
    "backoffLimit: 0" \
    "runAsNonRoot: true" \
    "runAsUser: 65532" \
    "readOnlyRootFilesystem: true" \
    "allowPrivilegeEscalation: false" \
    "automountServiceAccountToken: false" \
    "eventworks-migrator-secrets"; do
    if ! grep -Fq "${req}" <<< "${clean_mm}"; then
      fail "migrate manifests ${MIGRATE_MANIFEST_FILE} missing required setting: ${req}"
    fi
  done
  for forbidden in \
    "kind: Deployment" \
    "kind: Secret" \
    "eventworks-runtime-secrets" \
    "EVENTWORKS_DATABASE_DSN" \
    "EVENTWORKS_KAFKA_" \
    "EVENTWORKS_CURSOR_HMAC_SECRET" \
    "EVENTWORKS_DIAGNOSTICS_" \
    "port: 9093" \
    "port: 443" \
    "port: 4318"; do
    if grep -Fq "${forbidden}" <<< "${clean_mm}"; then
      fail "migrate manifests ${MIGRATE_MANIFEST_FILE} violate migration isolation with: ${forbidden}"
    fi
  done
fi

echo "PREFLIGHT PASS: authoritative APP_IMAGE (${RESOLVED_EW_IMAGE}) verified across all supplied Compose/Kubernetes artifacts (shutdown=${EFFECTIVE_SHUTDOWN_SEC}s, min_grace=${MIN_GRACE_SEC}s)"
