#!/usr/bin/env bash
# Executes mandatory frontend static checks, unit/MSW tests, production build,
# and production dependency audit, emitting sanitized commit-bound evidence
# verified by tools/testevidence aggregate (ci-required).
set -euo pipefail

OUT_DIR="${EW_CI_EVIDENCE_DIR:-ci-evidence}"
mkdir -p "${OUT_DIR}"

OVERALL=0
NPM_CI_STATUS="PASS"
LINT_STATUS="PASS"
TYPECHECK_STATUS="PASS"
UNIT_STATUS="PASS"
BUILD_STATUS="PASS"
AUDIT_STATUS="PASS"

pushd web >/dev/null
if ! npm ci; then
  NPM_CI_STATUS="FAIL"
  OVERALL=1
fi
if [[ "${NPM_CI_STATUS}" == "PASS" ]]; then
  if ! npm run lint; then
    LINT_STATUS="FAIL"
    OVERALL=1
  fi
  if ! npm run typecheck; then
    TYPECHECK_STATUS="FAIL"
    OVERALL=1
  fi
  if ! npm test; then
    UNIT_STATUS="FAIL"
    OVERALL=1
  fi
  if ! npm run build || [[ ! -f dist/index.html ]]; then
    BUILD_STATUS="FAIL"
    OVERALL=1
  fi
  if ! npm audit --omit=dev --audit-level=high; then
    AUDIT_STATUS="FAIL"
    OVERALL=1
  fi
else
  LINT_STATUS="FAIL"
  TYPECHECK_STATUS="FAIL"
  UNIT_STATUS="FAIL"
  BUILD_STATUS="FAIL"
  AUDIT_STATUS="FAIL"
fi
NODE_VER="$(node --version 2>/dev/null || echo unknown)"
NPM_VER="$(npm --version 2>/dev/null || echo unknown)"
popd >/dev/null

go run ./tools/testevidence record-check \
  --job web-check \
  --commit "${GITHUB_SHA:-$(git rev-parse HEAD)}" \
  --ref "${GITHUB_REF:-$(git rev-parse --abbrev-ref HEAD)}" \
  --workflow "${GITHUB_WORKFLOW:-local}" \
  --run-id "${GITHUB_RUN_ID:-local}" \
  --go-version "$(go env GOVERSION 2>/dev/null || echo unknown)" \
  --scope "frontend-lint-typecheck-vitest-production-build-and-prod-audit" \
  --tool "node=${NODE_VER}" \
  --tool "npm=${NPM_VER}" \
  --check "web_npm_ci=${NPM_CI_STATUS}" \
  --check "web_eslint_a11y=${LINT_STATUS}" \
  --check "web_typecheck=${TYPECHECK_STATUS}" \
  --check "web_unit_tests=${UNIT_STATUS}" \
  --check "web_production_build=${BUILD_STATUS}" \
  --check "web_prod_audit=${AUDIT_STATUS}" \
  --exit-code "${OVERALL}" \
  --out-json "${OUT_DIR}/web-check.json" \
  --out-md "${OUT_DIR}/web-check.md"

if [[ -n "${GITHUB_STEP_SUMMARY:-}" && -f "${OUT_DIR}/web-check.md" ]]; then
  cat "${OUT_DIR}/web-check.md" >> "${GITHUB_STEP_SUMMARY}"
fi

exit "${OVERALL}"
