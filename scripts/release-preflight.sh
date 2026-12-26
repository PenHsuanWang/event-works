#!/usr/bin/env bash
# EW-PR07 Effective Release Artifact & Structural Deployment Preflight Gate
# (Decisions X & Y; F03-A, F06-A, F06-B).
#
# Thin wrapper invoking the pure-stdlib Go structural validator `tools/deploycheck`.
# Default mode is EFFECTIVE RELEASE PREFLIGHT (fails closed on missing required
# environment variables and never prints raw resolved Compose config/secrets).
# Pass `--offline-conformance` ONLY in explicit offline conformance tests.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${REPO_ROOT}"
exec go run ./tools/deploycheck "$@"
