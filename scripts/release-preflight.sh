#!/usr/bin/env bash
# EW-PR07 Release Image & Configuration Preflight Gate (Decisions X & Y).
#
# Enforces that release qualification builds NEVER use tag-only base images,
# default dev metadata, or synthetic example.invalid / CHANGE_ME placeholders.
#
# Approved candidate supply-chain tools (pinned versions; run only where installed):
#   - Syft  v1.26.1 (Apache-2.0) — SPDX JSON SBOM generation
#   - Trivy v0.62.1 (Apache-2.0) — Container image vulnerability scan
#
# Usage:
#   GO_BUILDER_IMAGE="golang@sha256:..." \
#   RUNTIME_BASE_IMAGE="debian@sha256:..." \
#   BUILD_VERSION="0.7.0-rc1" \
#   GIT_COMMIT="$(git rev-parse HEAD)" \
#   BUILD_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
#   ./scripts/release-preflight.sh [--config path/to/config.json] [--rendered-manifests path/to/rendered.yaml]

set -euo pipefail

DIGEST_RE='@sha256:[0-9a-f]{64}$'
SHA40_RE='^[0-9a-f]{40}$'
RFC3339_RE='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$'
PLACEHOLDER_RE='example\.invalid|CHANGE_ME|REPLACE_ME|ghcr\.io/OWNER/'

CONFIG_FILE=""
MANIFEST_FILE=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config)
      CONFIG_FILE="${2:-}"
      shift 2
      ;;
    --rendered-manifests)
      MANIFEST_FILE="${2:-}"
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

[[ -n "${GO_BUILDER_IMAGE:-}" ]] || fail "GO_BUILDER_IMAGE must be set"
[[ -n "${RUNTIME_BASE_IMAGE:-}" ]] || fail "RUNTIME_BASE_IMAGE must be set"
[[ "${GO_BUILDER_IMAGE}" =~ ${DIGEST_RE} ]] || fail "GO_BUILDER_IMAGE must be pinned to an immutable @sha256:<64hex> digest (got: ${GO_BUILDER_IMAGE})"
[[ "${RUNTIME_BASE_IMAGE}" =~ ${DIGEST_RE} ]] || fail "RUNTIME_BASE_IMAGE must be pinned to an immutable @sha256:<64hex> digest (got: ${RUNTIME_BASE_IMAGE})"

[[ -n "${BUILD_VERSION:-}" && "${BUILD_VERSION}" != "dev" ]] || fail "BUILD_VERSION must be an explicit non-dev release identifier"
[[ -n "${GIT_COMMIT:-}" && "${GIT_COMMIT}" =~ ${SHA40_RE} ]] || fail "GIT_COMMIT must be a 40-character lowercase git SHA"
[[ -n "${BUILD_TIME:-}" && "${BUILD_TIME}" =~ ${RFC3339_RE} ]] || fail "BUILD_TIME must be RFC3339 UTC (YYYY-MM-DDTHH:MM:SSZ)"

if [[ -n "${CONFIG_FILE}" ]]; then
  [[ -f "${CONFIG_FILE}" ]] || fail "config file not found: ${CONFIG_FILE}"
  if grep -Eqi "${PLACEHOLDER_RE}" "${CONFIG_FILE}"; then
    fail "config file ${CONFIG_FILE} contains unresolved placeholder endpoints or secrets"
  fi
fi

if [[ -n "${MANIFEST_FILE}" ]]; then
  [[ -f "${MANIFEST_FILE}" ]] || fail "rendered manifest file not found: ${MANIFEST_FILE}"
  if grep -Eqi "${PLACEHOLDER_RE}" "${MANIFEST_FILE}"; then
    fail "rendered manifests ${MANIFEST_FILE} contain unresolved placeholder images, endpoints, or secrets"
  fi
fi

echo "PREFLIGHT PASS: verified digest-pinned images and build metadata (GO_BUILDER_IMAGE=${GO_BUILDER_IMAGE}, RUNTIME_BASE_IMAGE=${RUNTIME_BASE_IMAGE}, BUILD_VERSION=${BUILD_VERSION}, GIT_COMMIT=${GIT_COMMIT})"
