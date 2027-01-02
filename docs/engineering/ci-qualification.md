# EventWorks CI and Automated Qualification Governance (CIH-PR01)

Status: **Implemented in `ci/harden-automated-qualification`** (based on merged `master` `6ae97f44238e49bd437e323f35f5a898362b6291`). Automatic CI validates pull requests and `master` pushes; manual release qualification (`qualification.yml`) handles digest-pinned supply-chain scans, persistent broker restart, and live release checks; PR07-B external staging/production infrastructure gates remain explicitly separate.

## 1. Automatic CI Job Matrix (`.github/workflows/ci.yml`)

All 8 automatic jobs run in parallel on `ubuntu-24.04` with `permissions: { contents: read }`, `persist-credentials: false`, `GOTOOLCHAIN: local`, exact Go `1.27.5`, bounded timeouts, and `if: always()` structured evidence uploads (`retention-days: 14`).

| CI Job | Qualification IDs / Regressions | Fixture / Tool Requirements | Mandatory Accounting (`ci/mandatory-tests.json`) |
|---|---|---|---|
| `go-check` | Q-F01 (Go build/vet/fmt), Q-02A–C, Q-03A–C, Q-ARCH-01–07, PR07 CLI/privilege unit guards | Exact Go `1.27.5`, `go mod tidy`/`verify`, static `bin/eventworks` | 20 packages, 31 mandatory unit/arch tests; live-fixture tests explicitly classified as optional skips |
| `go-race` | Concurrency & race safety (registry, metrics, workers, relays, processors, loadgen) | Exact Go `1.27.5`, `-race -count=1` | 20 packages, 8 mandatory concurrency tests; live-fixture tests explicitly classified as optional skips |
| `contract-check` | R-12 knowledge integrity, active OpenAPI 3.1.0 semantic validation | `tools/doccheck`, `@redocly/cli@2.99.0` (`--extends=minimal api/openapi.yaml`) | Zero errors on `doccheck` + Redocly OpenAPI 3.1 lint |
| `dependency-security` | Supply-chain module & Go CVE verification | `go mod verify`, `govulncheck@v1.9.0` | Zero unmitigated Go vulnerabilities; JSON evidence artifact uploaded |
| `postgres-integration` | Q-04A–E, Q-06A–B, PR04 F01–F11, PR05 F05/F08/F09/F13, PR06 migration 0005 & EXPLAIN plans, PR07 migration CLI + F02/F02-A/F08-A privilege & advisory-lock suite | Disposable `postgres:16.13` (`eventworks_ci_test`, comment `eventworks_disposable_test_db`, `ew_migrator` + `ew_runtime`, serialized `-p 1`) | 24 mandatory tests & subtests (0 skips allowed), including `inherited_unsafe_object_privilege_disposable_role` |
| `kafka-integration` | Q-05A–D, ACK-before-T7 `SIGKILL` recovery, PR05 F01–F03, F08 (stall/buffer/ACL), F09 config fencing, F10 bounded shutdown, F12 active drain | Disposable `postgres:16.13` + isolated `apache/kafka:3.9.0` KRaft (`127.0.0.1:19092`) + ACL-enforced broker (`127.0.0.1:19094`, serialized `-p 1`) | 12 mandatory tests & subtests (0 skips allowed), including `real_broker_acl_denial` |
| `deployment-conformance` | PR07-A/F01–F08/F06-B/F06-C/F06-D: Compose, Kustomize, K8s schema, Restricted PSS, `APP_IMAGE` identity, config binding, `tools/loadgen` real-handler tests | `docker compose`, `kubectl` (`v1.34.1`), `kubeconform@v0.7.0` (`-strict -kubernetes-version 1.31.0`), `tools/deploycheck` | 14 mandatory tests (0 skips allowed); missing `kubectl`/`docker`/`kubeconform` fails hard |
| `container-smoke` | Q-F01 Foundation container smoke + migration CLI routing | Candidate `Dockerfile` built from source | Hard assertions on UID/GID `65532:65532`, read-only rootfs, `cap_drop=ALL`, `no-new-privileges`, `eventworks migrate` routing, `/healthz`/`/readyz` `200`, `POST /api/v1/jobs` `404`, idle `SIGTERM` exit `0` |
| `web-check` | EW-PR08 static/unit/build/audit gate (`web/`) | Node 22 (`actions/setup-node@6044e13b5dc448c55e2357c09f80417699197238`), `scripts/ci/run-web-check.sh` | 6 required assertions: `web_npm_ci`, `web_eslint_a11y`, `web_typecheck`, `web_unit_tests`, `web_production_build`, `web_prod_audit` (`npm audit --omit=dev --audit-level=high`) |
| `web-e2e-integration` | Q-08A real-backend browser qualification | Disposable `postgres:16.13` + isolated `apache/kafka:3.9.0` KRaft + built `bin/eventworks` + built `web/dist` behind same-origin proxy + Playwright Chromium + `@axe-core/playwright` (`scripts/ci/run-web-e2e.sh`) | `q08a_real_backend_playwright` PASS (lossless `9007199254740993`, `403`/`404`/`410`, audited retry `202`, session cache purge, zero severe axe violations, Foundation default-off `404`) |
| `ci-required` | Stable aggregate merge gate (`if: always()`, `needs:` all 10 jobs) | `tools/testevidence aggregate` | Fails unless all 10 jobs report `success` AND all downloaded evidence JSONs match `GITHUB_SHA` with `verdict == PASS` |

## 2. Pinned Actions, Fixtures, and Tool Versions

- **GitHub Actions (pinned to verified full commit SHAs):**
  - `actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803` (`v6.1.0`)
  - `actions/setup-go@924ae3a1cded613372ab5595356fb5720e22ba16` (`v6.5.0`)
  - `actions/setup-node@6044e13b5dc448c55e2357c09f80417699197238` (`v6.2.0`)
  - `actions/upload-artifact@b7c566a772e6b6bfb58ed0dc250532a479d7789f` (`v6.0.0`)
  - `actions/download-artifact@018cc2cf5baa6db3ef3c5f8a56943fffe632ef53` (`v6.0.0`)
- **Tooling (kept strictly separate from application `go.mod`/`go.sum`):**
  - Go toolchain: exact `.go-version` (`1.27.5`)
  - `golang.org/x/vuln/cmd/govulncheck@v1.9.0`
  - `github.com/yannh/kubeconform/cmd/kubeconform@v0.7.0`
  - `@redocly/cli@2.99.0`
  - `syft v1.26.1` (Apache-2.0, manual release qualification workflow)
  - `trivy v0.62.1` (Apache-2.0, manual release qualification workflow)
- **Disposable CI Fixture Images:**
  - `postgres:16.13`
  - `apache/kafka:3.9.0` (KRaft mode, `auto.create.topics.enable=false`, loopback only)

## 3. Automatic CI vs Manual Release Qualification vs Pending PR07-B Gates

- **Automatic CI (`ci.yml`):** Fast feedback + mandatory disposable PostgreSQL 16.13 and Kafka 3.9.0 KRaft integration + offline deployment conformance + Foundation container smoke + `ci-required` aggregate gate.
- **Manual Release Qualification (`qualification.yml`):** On-demand workflow executing digest-pinned candidate image build (distinguishing local Docker config ID `.Id` from registry manifest digest `@sha256`), Syft `v1.26.1` SPDX SBOM, Trivy `v0.62.1` image scan, active business-profile container drain, and persistent-storage Kafka broker restart. Never publishes images or deploys production without separate authorization.
- **Deferred / Pending External PR07-B Gates (never reported as PASS by CI):**
  1. Live Kubernetes cluster deployment, Restricted PSS admission, live CNI NetworkPolicy enforcement (including Kafka `advertised.listeners`), and `Recreate` rollout.
  2. Live isolated PostgreSQL `pg_dump`/`pg_restore` + non-active verification + `ReconcileCapacity` + Kafka redelivery drill.
  3. Live governed TLS/SASL/mTLS external PostgreSQL, Kafka, OIDC/JWKS, and OTLP integration.
  4. Staged single-replica & controlled two-replica `tools/loadgen` capacity/soak runs, measured RTO/RPO, owner-approved SLOs, and separate post-Z-1 production retention approval.

## 4. Vulnerability Acceptance & Exception Policy (WP-06 / CIH-F06)

- **Go vulnerabilities (`govulncheck@v1.9.0`):** Any reachable vulnerability in application or module code FAILS `dependency-security` and release qualification.
- **Container image vulnerabilities (`trivy v0.62.1` in `qualification.yml`):** **ALL** `CRITICAL` and `HIGH` vulnerabilities (both fixed and unfixed) FAIL release qualification (`--scanners vuln --severity HIGH,CRITICAL --exit-code 1`). Silent `--ignore-unfixed` waiving is forbidden. Each scan records `trivy-scan-metadata.json` containing candidate image identity, Trivy version, vulnerability DB version/timestamp, scan scope, and approved exceptions.
- **Time-bounded exception process:** Unfixed upstream OS/Go CVEs may be waived ONLY via an explicit owner-approved written exception record in `docs/verification.md` specifying exact CVE ID, affected package/image digest, exploitability rationale, compensating control, and expiry date (maximum 30 days). Silent ignore files or permanent suppressions are forbidden.

## 5. Proposed Required Status-Check Policy for `master` (WP-07)

Current active ruleset `master-protection` (ID `29426335`) enforces PRs, deletion protection, non-fast-forward protection, and linear history, but requires **zero** status checks (CI-F08).

**Proposed change (NOT enabled in CIH-PR01; requires separate owner authorization AFTER remote `ci.yml` runs green on GitHub Actions):**
- Add **one** stable required status check to `master-protection`: **`ci-required`**.
- Require branches to be up to date with `master` before merging (`strict_required_status_checks_policy: true`) or rely on PR merge-commit CI execution.
- Because `ci-required` uses `if: always()` over all 8 mandatory jobs and verifies every downloaded evidence JSON artifact against `GITHUB_SHA`, adding or splitting internal jobs later does not require ruleset churn while preventing skipped, cancelled, or incomplete upstream jobs from passing merge protection.
