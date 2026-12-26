#!/usr/bin/env bash
# Runs a Go test suite with native `-json` event capture without masking the
# test process exit status, then enforces ci/mandatory-tests.json via
# tools/testevidence verify.
set -euo pipefail

SUITE=""
JOB_ID=""
MANIFEST="ci/mandatory-tests.json"
OUT_DIR="ci-evidence"
COVER_FILE=""
EXTRA_TEST_ARGS=()
FIXTURES=()
TOOLS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --suite) SUITE="$2"; shift 2 ;;
    --job) JOB_ID="$2"; shift 2 ;;
    --manifest) MANIFEST="$2"; shift 2 ;;
    --out-dir) OUT_DIR="$2"; shift 2 ;;
    --coverprofile) COVER_FILE="$2"; shift 2 ;;
    --fixture) FIXTURES+=("$2"); shift 2 ;;
    --tool) TOOLS+=("$2"); shift 2 ;;
    --) shift; EXTRA_TEST_ARGS=("$@"); break ;;
    *) echo "Unknown argument: $1" >&2; exit 2 ;;
  esac
done

if [[ -z "${SUITE}" ]]; then
  echo "ERROR: --suite is required" >&2
  exit 2
fi
if [[ -z "${JOB_ID}" ]]; then
  JOB_ID="${SUITE}"
fi

mkdir -p "${OUT_DIR}"
JSON_STREAM="${OUT_DIR}/${JOB_ID}.raw.jsonl"
OUT_JSON="${OUT_DIR}/${JOB_ID}.json"
OUT_MD="${OUT_DIR}/${JOB_ID}.md"

GO_CMD=(go test -count=1 -json)
if [[ -n "${COVER_FILE}" ]]; then
  GO_CMD+=(-coverprofile="${COVER_FILE}")
fi
if [[ ${#EXTRA_TEST_ARGS[@]} -gt 0 ]]; then
  GO_CMD+=("${EXTRA_TEST_ARGS[@]}")
fi

# Preserve exact go test exit code; never mask via pipe/tee.
TEST_EXIT=0
"${GO_CMD[@]}" > "${JSON_STREAM}" || TEST_EXIT=$?

VERIFY_CMD=(
  go run ./tools/testevidence verify
  --manifest "${MANIFEST}"
  --suite "${SUITE}"
  --job "${JOB_ID}"
  --json-file "${JSON_STREAM}"
  --test-exit-code "${TEST_EXIT}"
  --commit "${GITHUB_SHA:-$(git rev-parse HEAD)}"
  --ref "${GITHUB_REF:-$(git rev-parse --abbrev-ref HEAD)}"
  --workflow "${GITHUB_WORKFLOW:-local}"
  --run-id "${GITHUB_RUN_ID:-local}"
  --go-version "$(go env GOVERSION)"
  --out-json "${OUT_JSON}"
  --out-md "${OUT_MD}"
)
if [[ -n "${COVER_FILE}" && -f "${COVER_FILE}" ]]; then
  VERIFY_CMD+=(--coverage-file "${COVER_FILE}")
fi
if [[ ${#FIXTURES[@]} -gt 0 ]]; then
  for f in "${FIXTURES[@]}"; do
    VERIFY_CMD+=(--fixture "${f}")
  done
fi
if [[ ${#TOOLS[@]} -gt 0 ]]; then
  for t in "${TOOLS[@]}"; do
    VERIFY_CMD+=(--tool "${t}")
  done
fi

VERIFY_EXIT=0
"${VERIFY_CMD[@]}" || VERIFY_EXIT=$?

if [[ -n "${GITHUB_STEP_SUMMARY:-}" && -f "${OUT_MD}" ]]; then
  cat "${OUT_MD}" >> "${GITHUB_STEP_SUMMARY}"
fi

# Remove raw stream containing verbose test logs before artifact upload to
# guarantee zero accidental log/payload disclosure in uploaded artifacts.
rm -f "${JSON_STREAM}"

if [[ "${TEST_EXIT}" -ne 0 ]]; then
  exit "${TEST_EXIT}"
fi
exit "${VERIFY_EXIT}"
