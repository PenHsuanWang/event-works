# Qualification evidence ledger

As of 2026-12-14, source `9768873f12d538ebc92db9f4509efc121a4a0595`. Evidence is scoped; no production release. Earlier compatibility tests are retained in [historical report](history/foundation-pre-push.md).

| Evidence | Result | Source / limit |
|---|---|---|
| Exact Go 1.27.5 darwin/arm64; make check, make race | PASS | owner supplied terminal output; three test packages and CGO-disabled build; local checkout hash not independently captured |
| Live GET /healthz and /readyz | PASS body | owner terminal curl; no status code or shutdown evidence from that run |
| Remote CI #1 `go-check` | PASS | [run 49135842303](https://github.com/PenHsuanWang/event-works/actions/runs/49135842303), job 151149282399; checkout/setup/toolchain+tidy/make check succeeded |
| Static code review | PASS for foundation scope | source inspected; no DB/Kafka code; not a security audit |
| Live exact-toolchain SIGTERM/drain | NOT VERIFIED | unit shutdown test covers pre-cancelled context, compatibility copy had SIGTERM smoke |
| Docker build/runtime | NOT VERIFIED | Docker config inspected; no manual workflow run found for baseline |
| OpenAPI semantic validation | NOT VERIFIED | earlier YAML syntax only |
| Branch protection | NOT CONFIGURED at inspection | master protected=false; governance outside docs patch |
| Real PostgreSQL/Kafka, performance, UI | OUT OF SCOPE | not implemented |
| Cross-agent actual auto-load and token usage | NOT MEASURED | file compatibility based on official docs; run smoke plan before claiming savings |

Go patch version currently 1.27.5; use `.go-version`, `go.mod`, Dockerfile and CI consistently. Review immutable action/image pins before governed deployment. No license selected. Extend ledger with exact run link, commit, environment and measured results; never overwrite a failure with an unsupported PASS. For targeted commands see [verification map](agent/verification-map.md).

## EW-DOC01 candidate evidence (local compatibility copy)

The documentation overlay and standard-library doccheck were tested against a copy of the foundation with Go 1.23.2 linux/amd64, temporarily lowering only the copy's go.mod version. `go run ./tools/doccheck`, `go test ./tools/doccheck`, `go vet ./...`, `go test -count=1 ./...`, application binary build, `make check`, `make race` and checker gofmt verification passed. This is not exact-toolchain qualification or remote CI for EW-DOC01. The delivered patch does not change go.mod, service code or workflows. Real CLI auto-load, token usage, semantic contract validation and Docker remain unverified.

## Merged EW-DOC01 evidence
PR [#2](https://github.com/PenHsuanWang/event-works/pull/2) merged to `c010abb3d9ef1f345e1e1316e746d578abeefa4d`. PR [CI #3](https://github.com/PenHsuanWang/event-works/actions/runs/49139797631) SUCCESS and master [CI #4](https://github.com/PenHsuanWang/event-works/actions/runs/49139867413) SUCCESS (exact configured Go 1.27.5, go-check basic workflow). Same Git tree as feature commit. No manual qualification run found for initial or merged commit. Race/container exact-toolchain beyond owner local evidence, live agent benchmark and production integration remain unverified. EW-DESIGN01 introduces design artifacts only; [QA plan](design/qualification.md) is planned acceptance, not executed product tests.

## Merged EW-DESIGN01 evidence
PR [#3](https://github.com/PenHsuanWang/event-works/pull/3) merged to `944385a5ea4f0beda807ce66741bcc6f3a17367f`; master [CI run 49142989013](https://github.com/PenHsuanWang/event-works/actions/runs/49142989013) reported SUCCESS via GitHub Actions API. Basic CI only; design/ADR review, runtime integration and Foundation qualification remain distinct. EW-DOC02 introduces planned architecture conformance IDs, not executable tests or runtime evidence; candidate CI/review must be recorded when observed.

## Merged EW-DOC02 and governance evidence
PR [#4](https://github.com/PenHsuanWang/event-works/pull/4) merged to `366446d363e7f4c5c770a68548c464e1f0de4819`. [PR CI 49144920166](https://github.com/PenHsuanWang/event-works/actions/runs/49144920166) and [master CI 49148118934](https://github.com/PenHsuanWang/event-works/actions/runs/49148118934) reported completed/success via GitHub Actions API. Basic CI, not Foundation qualification or executable Q-ARCH tests. On 2026-12-14, branch API protected=true and [ruleset 29426335](https://github.com/PenHsuanWang/event-works/rules/29426335) active; rules and limitations are recorded in [GitHub setup](github-setup.md). This supersedes the prior unprotected observation; no destructive enforcement test performed. EW-DOC03 candidate introduces documentation only; record its own CI and review when observed. No new local runtime/qualification evidence.

## Merged EW-DOC03, local Q-F01 and EW-PR02 candidate evidence
PR [#5](https://github.com/PenHsuanWang/event-works/pull/5) merged to `c2b73278380bd1460a2be6e1cb8f6bd828664d34`; post-merge master [CI run 49151924901](https://github.com/PenHsuanWang/event-works/actions/runs/49151924901) reported completed/success via GitHub Actions API. On 2026-12-14 (local darwin/arm64, Go 1.27.5, Docker 29.4.0), local Q-F01 container smoke ran against `c2b73278380bd1460a2be6e1cb8f6bd828664d34`: image `sha256:705ee1361033e4b4b43fdab5f3f709239ca21b35aef7ecc9f71885ea12a8516c`, non-root user `65532:65532`, `ReadonlyRootfs=true`, loopback binding `127.0.0.1:8080`, `GET/HEAD /healthz` and `/readyz` HTTP 200, `POST /api/v1/jobs` HTTP 404, and idle `SIGTERM` exit code `0`. Active in-flight request drain across `SIGTERM`, remote manual `qualification.yml` workflow dispatch, and OpenAPI semantic validation remain unverified. On candidate branch `feature/ew-pr02-domain` (base `c2b73278380bd1460a2be6e1cb8f6bd828664d34`), EW-PR02 and EW-PR02-FIX executed Q-02A, Q-02B, Q-02C, Q-ARCH-01/02/04/05 and processor portions of Q-ARCH-06/07 under exact Go 1.27.5 (`make check`, `make race`, `go run ./tools/doccheck`, bounded fuzzing with independent `json.Valid`/`utf8.Valid` syntax oracle, and `go mod tidy`), including F01–F05 contract/guard/architecture hardening and F06 deep-nesting oracle verification (`json.Valid` guard + `TestValidateJSONObjectDeepNestingConsistency` on Go 1.27.5); Q-ARCH-03 and future PostgreSQL/Kafka adapter portions of Q-ARCH-06/07 remain deferred to PR03–05.
