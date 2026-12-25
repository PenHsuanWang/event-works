#!/usr/bin/env bash
# EW-PR07 Effective Release Artifact & Deployment Preflight Gate (Decisions X & Y; F03 & F06).
#
# Validates ACTUAL release build inputs, single qualified application image
# digest identity, business configuration, Compose release files, and rendered
# Kubernetes manifests before release qualification or deployment.
#
# Note on digest identity (F03):
#   APP_IMAGE must be an immutable registry manifest digest (`<repo>@sha256:<64hex>`),
#   NOT a mutable tag and NOT a local Docker image configuration ID (`docker inspect .Id`).
#
# Approved candidate supply-chain tools (pinned versions; run only where installed):
#   - Syft  v1.26.1 (Apache-2.0) — SPDX JSON SBOM generation
#   - Trivy v0.62.1 (Apache-2.0) — Container image vulnerability scan
#
# Usage:
#   GO_BUILDER_IMAGE="golang@sha256:<64hex>" \
#   RUNTIME_BASE_IMAGE="debian@sha256:<64hex>" \
#   APP_IMAGE="registry.internal/event-works@sha256:<64hex>" \
#   BUILD_VERSION="0.7.0-rc1" \
#   GIT_COMMIT="$(git rev-parse HEAD)" \
#   BUILD_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
#   ./scripts/release-preflight.sh \
#     [--config path/to/config.json] \
#     [--compose-file path/to/compose.release.yaml] \
#     [--compose-migrate path/to/compose.migrate.yaml] \
#     [--rendered-manifests path/to/rendered-app.yaml] \
#     [--migrate-manifests path/to/rendered-migrate.yaml]

set -euo pipefail

DIGEST_RE='@sha256:[0-9a-f]{64}$'
SHA40_RE='^[0-9a-f]{40}$'
RFC3339_RE='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$'
PLACEHOLDER_RE='example\.invalid|CHANGE_ME|REPLACE_ME|ghcr\.io/OWNER/'
RFC5737_CIDR_RE='(192\.0\.2\.|198\.51\.100\.|203\.0\.113\.)'

CONFIG_FILE=""
MANIFEST_FILE=""
MIGRATE_MANIFEST_FILE=""
COMPOSE_MIGRATE_FILE=""
COMPOSE_FILES=()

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
      COMPOSE_MIGRATE_FILE="${2:-}"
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

# 1. Verify immutable base and application image digests + build identity (F03).
[[ -n "${GO_BUILDER_IMAGE:-}" ]] || fail "GO_BUILDER_IMAGE must be set"
[[ -n "${RUNTIME_BASE_IMAGE:-}" ]] || fail "RUNTIME_BASE_IMAGE must be set"
[[ -n "${APP_IMAGE:-}" ]] || fail "APP_IMAGE must be set to the single reviewed application registry manifest digest"

[[ "${GO_BUILDER_IMAGE}" =~ ${DIGEST_RE} ]] || fail "GO_BUILDER_IMAGE must be pinned to an immutable @sha256:<64hex> digest (got: ${GO_BUILDER_IMAGE})"
[[ "${RUNTIME_BASE_IMAGE}" =~ ${DIGEST_RE} ]] || fail "RUNTIME_BASE_IMAGE must be pinned to an immutable @sha256:<64hex> digest (got: ${RUNTIME_BASE_IMAGE})"
[[ "${APP_IMAGE}" =~ ${DIGEST_RE} ]] || fail "APP_IMAGE must be pinned to an immutable registry manifest @sha256:<64hex> digest (got: ${APP_IMAGE})"
if [[ "${APP_IMAGE}" =~ ${PLACEHOLDER_RE} ]]; then
  fail "APP_IMAGE contains unresolved placeholder reference (${APP_IMAGE})"
fi

[[ -n "${BUILD_VERSION:-}" && "${BUILD_VERSION}" != "dev" ]] || fail "BUILD_VERSION must be an explicit non-dev release identifier"
[[ -n "${GIT_COMMIT:-}" && "${GIT_COMMIT}" =~ ${SHA40_RE} ]] || fail "GIT_COMMIT must be a 40-character lowercase git SHA"
[[ -n "${BUILD_TIME:-}" && "${BUILD_TIME}" =~ ${RFC3339_RE} ]] || fail "BUILD_TIME must be RFC3339 UTC (YYYY-MM-DDTHH:MM:SSZ)"

EFFECTIVE_SHUTDOWN_SEC=25
NEEDS_CERT_MOUNT=0

# 2. Validate actual business configuration file when provided (F06).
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

  # Extract effective shutdown_timeout_seconds if present.
  cfg_shutdown=$(grep -Eo '"shutdown_timeout_seconds"[[:space:]]*:[[:space:]]*[0-9]+' "${CONFIG_FILE}" | head -n1 | grep -Eo '[0-9]+$' || true)
  if [[ -n "${cfg_shutdown}" ]]; then
    if (( cfg_shutdown < 5 || cfg_shutdown > 300 )); then
      fail "config shutdown_timeout_seconds (${cfg_shutdown}s) out of safe bounds [5, 300]"
    fi
    EFFECTIVE_SHUTDOWN_SEC="${cfg_shutdown}"
  fi

  # Detect private CA or TLS cert/key file paths to confirm corresponding mounts.
  if grep -Eq '"(ca_cert_file|tls_cert_file|tls_key_file|client_cert_file|client_key_file)"[[:space:]]*:[[:space:]]*"[^"]+"' "${CONFIG_FILE}"; then
    NEEDS_CERT_MOUNT=1
  fi

  # If diagnostics.addr is non-empty and non-loopback, require TLS + bearer token env.
  diag_addr=$(awk '
    /"diagnostics"[[:space:]]*:/ { in_diag=1 }
    in_diag && /"addr"[[:space:]]*:/ {
      sub(/.*"addr"[[:space:]]*:[[:space:]]*"/, "");
      sub(/".*/, "");
      print;
      exit
    }
    in_diag && /\}/ { in_diag=0 }
  ' "${CONFIG_FILE}")
  if [[ -n "${diag_addr}" ]]; then
    if [[ "${diag_addr}" != 127.0.0.1:* && "${diag_addr}" != localhost:* && "${diag_addr}" != \[::1\]:* ]]; then
      if ! grep -Eq '"tls_cert_file"[[:space:]]*:[[:space:]]*"[^"]+"' "${CONFIG_FILE}" \
        || ! grep -Eq '"tls_key_file"[[:space:]]*:[[:space:]]*"[^"]+"' "${CONFIG_FILE}" \
        || ! grep -Eq '"bearer_token_env"[[:space:]]*:[[:space:]]*"[^"]+"' "${CONFIG_FILE}"; then
        fail "non-loopback diagnostics.addr (${diag_addr}) requires tls_cert_file, tls_key_file, and bearer_token_env"
      fi
    fi
  fi
fi

MIN_GRACE_SEC=$((EFFECTIVE_SHUTDOWN_SEC + 10))

# 3. Validate release Compose files when provided (F03 & F06).
if (( ${#COMPOSE_FILES[@]} > 0 )); then
  has_cert_mount=0
  for cf in "${COMPOSE_FILES[@]}"; do
    [[ -f "${cf}" ]] || fail "compose file not found: ${cf}"
    clean_cf="$(strip_yaml_comments "${cf}")"
    if grep -Eq '^[[:space:]]+build:' <<< "${clean_cf}"; then
      fail "release compose file ${cf} contains 'build:'; release deployment must consume single reviewed APP_IMAGE without implicit rebuild"
    fi
    if grep -Eqi 'image:[[:space:]]*(postgres|bitnami/kafka|apache/kafka|confluentinc/)' <<< "${clean_cf}"; then
      fail "compose file ${cf} deploys forbidden database or Kafka infrastructure"
    fi
    if grep -Eq 'privileged:[[:space:]]*true|network_mode:[[:space:]]*host' <<< "${clean_cf}"; then
      fail "compose file ${cf} contains forbidden privileged or host networking directive"
    fi
    if grep -Eq '/etc/eventworks/certs' <<< "${clean_cf}"; then
      has_cert_mount=1
    fi
    if grep -Eq 'stop_grace_period:' <<< "${clean_cf}"; then
      grace_val=$(grep -Eo 'stop_grace_period:[[:space:]]*[0-9]+s' <<< "${clean_cf}" | head -n1 | grep -Eo '[0-9]+' || true)
      [[ -n "${grace_val}" ]] || fail "compose file ${cf} has unparseable stop_grace_period"
      if (( grace_val < MIN_GRACE_SEC )); then
        fail "compose ${cf} stop_grace_period (${grace_val}s) is smaller than required ${MIN_GRACE_SEC}s (shutdown_timeout_seconds=${EFFECTIVE_SHUTDOWN_SEC}s + 10s margin)"
      fi
    fi
  done
  if (( NEEDS_CERT_MOUNT == 1 && has_cert_mount == 0 )); then
    fail "config references TLS/CA files but supplied compose files do not mount /etc/eventworks/certs (include compose.ca.yaml or cert mount)"
  fi
fi

# 4. Validate migration Compose file when provided (F03 & F06).
if [[ -n "${COMPOSE_MIGRATE_FILE}" ]]; then
  [[ -f "${COMPOSE_MIGRATE_FILE}" ]] || fail "compose migrate file not found: ${COMPOSE_MIGRATE_FILE}"
  clean_cm="$(strip_yaml_comments "${COMPOSE_MIGRATE_FILE}")"
  if grep -Eq '^[[:space:]]+build:' <<< "${clean_cm}"; then
    fail "compose migrate file ${COMPOSE_MIGRATE_FILE} contains 'build:'; must consume single reviewed APP_IMAGE"
  fi
  if grep -Eq 'EVENTWORKS_DATABASE_DSN|EVENTWORKS_KAFKA_|EVENTWORKS_CURSOR_HMAC_SECRET|EVENTWORKS_DIAGNOSTICS_' <<< "${clean_cm}"; then
    fail "compose migrate file ${COMPOSE_MIGRATE_FILE} leaks runtime/Kafka/ops credentials into migration service"
  fi
fi

# 5. Validate rendered Kubernetes application manifests when provided (F03 & F06).
if [[ -n "${MANIFEST_FILE}" ]]; then
  [[ -f "${MANIFEST_FILE}" ]] || fail "rendered manifest file not found: ${MANIFEST_FILE}"
  clean_m="$(strip_yaml_comments "${MANIFEST_FILE}")"

  if grep -Eqi "${PLACEHOLDER_RE}" <<< "${clean_m}"; then
    fail "rendered manifests ${MANIFEST_FILE} contain unresolved placeholder images, endpoints, or secrets"
  fi
  if grep -Eq "${RFC5737_CIDR_RE}" <<< "${clean_m}"; then
    fail "rendered manifests ${MANIFEST_FILE} still contain RFC 5737 template NetworkPolicy CIDRs (192.0.2/198.51.100/203.0.113)"
  fi

  # Extract embedded config shutdown_timeout_seconds if --config was not passed separately.
  if [[ -z "${CONFIG_FILE}" ]]; then
    emb_shutdown=$(grep -Eo '"shutdown_timeout_seconds"[[:space:]]*:[[:space:]]*[0-9]+' <<< "${clean_m}" | head -n1 | grep -Eo '[0-9]+$' || true)
    if [[ -n "${emb_shutdown}" ]]; then
      EFFECTIVE_SHUTDOWN_SEC="${emb_shutdown}"
      MIN_GRACE_SEC=$((EFFECTIVE_SHUTDOWN_SEC + 10))
    fi
  fi

  # Verify exact single APP_IMAGE digest matches Deployment container image.
  if ! grep -Fq "image: ${APP_IMAGE}" <<< "${clean_m}"; then
    fail "rendered manifests ${MANIFEST_FILE} do not use exact approved APP_IMAGE digest (${APP_IMAGE})"
  fi

  # Verify single-replica Recreate, Restricted PSS, schema & optional CA mounts, and forbidden resources.
  for req in \
    "replicas: 1" \
    "type: Recreate" \
    "runAsNonRoot: true" \
    "runAsUser: 65532" \
    "runAsGroup: 65532" \
    "readOnlyRootFilesystem: true" \
    "allowPrivilegeEscalation: false" \
    "type: RuntimeDefault" \
    "automountServiceAccountToken: false" \
    "mountPath: /etc/eventworks/schemas"; do
    if ! grep -Fq "${req}" <<< "${clean_m}"; then
      fail "rendered manifests ${MANIFEST_FILE} missing required security/rollout setting: ${req}"
    fi
  done

  if (( NEEDS_CERT_MOUNT == 1 )) && ! grep -Fq "mountPath: /etc/eventworks/certs" <<< "${clean_m}"; then
    fail "config references TLS/CA files but rendered manifests lack /etc/eventworks/certs mount"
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

  # Verify terminationGracePeriodSeconds >= shutdown_timeout_seconds + 10s.
  k8s_grace=$(grep -Eo 'terminationGracePeriodSeconds:[[:space:]]*[0-9]+' <<< "${clean_m}" | head -n1 | grep -Eo '[0-9]+$' || true)
  [[ -n "${k8s_grace}" ]] || fail "rendered manifests ${MANIFEST_FILE} missing terminationGracePeriodSeconds"
  if (( k8s_grace < MIN_GRACE_SEC )); then
    fail "rendered manifests terminationGracePeriodSeconds (${k8s_grace}s) is smaller than required ${MIN_GRACE_SEC}s (shutdown_timeout_seconds=${EFFECTIVE_SHUTDOWN_SEC}s + 10s margin)"
  fi

  # If an Ingress is rendered, ensure it never routes to eventworks-diagnostics or port 9090.
  if grep -Fq "kind: Ingress" <<< "${clean_m}"; then
    ingress_doc=$(awk '/^---$/{if(in_ing) exit; buf=""; next} {buf=buf"\n"$0} /^kind: Ingress$/{in_ing=1} END{if(in_ing) print buf}' <<< "${clean_m}")
    if grep -Eq 'eventworks-diagnostics|port:[[:space:]]*9090' <<< "${ingress_doc}"; then
      fail "rendered Ingress in ${MANIFEST_FILE} exposes protected diagnostics service/port"
    fi
  fi
fi

# 6. Validate rendered Kubernetes Migration Job manifests when provided (F03 & F06).
if [[ -n "${MIGRATE_MANIFEST_FILE}" ]]; then
  [[ -f "${MIGRATE_MANIFEST_FILE}" ]] || fail "migrate manifest file not found: ${MIGRATE_MANIFEST_FILE}"
  clean_mm="$(strip_yaml_comments "${MIGRATE_MANIFEST_FILE}")"

  if grep -Eqi "${PLACEHOLDER_RE}" <<< "${clean_mm}"; then
    fail "migrate manifests ${MIGRATE_MANIFEST_FILE} contain unresolved placeholders"
  fi
  if grep -Eq "${RFC5737_CIDR_RE}" <<< "${clean_mm}"; then
    fail "migrate manifests ${MIGRATE_MANIFEST_FILE} still contain RFC 5737 template CIDRs"
  fi
  if ! grep -Fq "image: ${APP_IMAGE}" <<< "${clean_mm}"; then
    fail "migrate manifests ${MIGRATE_MANIFEST_FILE} do not use the exact same APP_IMAGE digest (${APP_IMAGE}) as runtime Deployment"
  fi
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

echo "PREFLIGHT PASS: verified single digest-pinned APP_IMAGE (${APP_IMAGE}), base digests, build metadata (${BUILD_VERSION}@${GIT_COMMIT}), and effective shutdown margin (shutdown=${EFFECTIVE_SHUTDOWN_SEC}s, min_grace=${MIN_GRACE_SEC}s)"
