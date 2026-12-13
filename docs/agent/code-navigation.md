# Code navigation (source-first)

Source baseline `9768873f12d538ebc92db9f4509efc121a4a0595`. Machine-readable [component index](component-index.json) has actual vs planned paths. Verify with `git ls-files`, `rg` and `go list ./...` on current checkout. No invented files.

| Task | Current entry/symbol | Relevant tests |
|---|---|---|
| Process start/signal | `cmd/eventworks/main.go`: main, signal.NotifyContext, slog | bootstrap tests; live signal pending |
| Server listener/lifecycle | `internal/bootstrap/server.go`: Run, http.Server timeouts, atomic readiness | `internal/bootstrap/server_test.go`: TestBindConflict, TestShutdown |
| Environment parsing | `internal/config/config.go`: Config, Load | `internal/config/config_test.go`: TestLoad |
| HTTP health | `internal/adapter/inbound/httpapi/router.go`: New, write | `internal/adapter/inbound/httpapi/router_test.go`: TestRoutes |
| Transport schema | `api/openapi.yaml` health operations | TestRoutes; semantic validation pending |
| Build / container | `go.mod`, `.go-version`, Makefile, Dockerfile, compose.yaml | make check/race, container smoke |
| CI | `.github/workflows/ci.yml`, `.github/workflows/qualification.yml` | remote run evidence |
| Docs | AGENTS.md, docs index, tools/doccheck (EW-DOC01 proposed addition) | doccheck structural test |

Future areas (not current code): `internal/domain`, `internal/application`, `internal/processor` PR02; durable PG/worker PR04; Kafka/relay PR05; observability PR06. Navigate to [component design](../architecture/component-design.md) for intended responsibilities and [roadmap](../roadmap.md) for package authorization. Do not run searches over ignored secrets/logs or huge binary artifacts. Use `git grep` scoped to tracked code, or `rg` with explicit path and output limits. Follow actual call chain/imports, read tests before changing behavior. Inspect definitions of symbols in code, not just this index.
