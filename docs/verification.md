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
