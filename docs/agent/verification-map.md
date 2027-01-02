# Requirement-to-verification map

Commands below are current only when explicitly marked available. Planned tests are acceptance requirements, not existing suites. Evidence lives in [verification](../verification.md).

| Requirements / stories | Current or target test | Status |
|---|---|---|
| Foundation / US-F01 | `make check`, `make race`, TestRoutes/TestLoad/TestBindConflict/TestShutdown; curl health/ready; manual Qualification | available; live shutdown/Docker pending |
| R-02 / US-03 | domain transition, registry duplicate/unknown, transform/cancel/immutability, race | planned PR02 |
| R-01/11 / US-01/08 | malformed JSON, body cap, schema, authz, no caller topic, no route before durable admission | planned PR03/04 |
| R-03/04 / US-02/05 | real PG concurrent idempotency, conflict, rollback, claim/fence, crash/restart, capacity | planned PR04 |
| R-05/06 / US-06/07 | real test Kafka ACK/partition/offset, outage, ACL deny, ACK/SQL crash injection, stable bytes/id, publish retry without processor | planned PR05 |
| R-07/08 / US-04/09 | authorized query, redaction, bounded labels, trace propagation, health policy | planned PR06 |
| R-09/11 / US-10 | `.github/workflows/ci.yml` (`8` jobs + `ci-required`), `ci/mandatory-tests.json`, `tools/testevidence`, `tools/deploycheck` (F06-B/C/D), `internal/archtest/deploy_conformance_test.go`, `cmd/eventworks/main_test.go`, `internal/config/migrate_test.go`, `internal/adapter/outbound/postgres/migrate_test.go`, `tools/loadgen/main_test.go`, `kubectl kustomize` + `kubeconform v0.7.0`, `scripts/release-preflight.sh`, `.github/workflows/qualification.yml` | Local CIH-PR01 checks PASS; remote GitHub Actions CI run & PR07-B live external infra pending |
| R-10 / US-11 | `scripts/ci/run-web-check.sh` (ESLint `jsx-a11y`, `tsc`, Vitest unit/MSW, `vite build`, `npm audit`), `scripts/ci/run-web-e2e.sh` (`web/tests/e2e/q08a.spec.ts` Playwright Chromium + `@axe-core/playwright` against real PG 16.13 + Kafka 3.9.0 + `bin/eventworks` + built `web/dist`), `.github/workflows/ci.yml` (`web-check`, `web-e2e-integration` -> `ci-required`) | Implemented in `feature/ew-pr08-operations-ui` (local Q-08A PASS; hosted PR CI & live IdP pending) |
| R-12 / US-12 | `go run ./tools/doccheck`, `go test ./tools/doccheck`, agent route/usage study | doccheck implemented; actual agent runs pending |

Do not fabricate exact future test names. Add tests with actual file names and links when implemented. For local fast feedback use targeted `go test` in actual package; `make check` includes format, vet, unit and binary build; `make race` separate. CI `go-check` runs pinned version and tidy. Extended qualification manual race/container; no real services in foundation. Fault tests need isolated test data/infra, no company production systems. Record toolchain, commit, commands, status, output summary, skips, artifact path/URL. Scope runtime performance metrics to reproducible workload.

Detailed candidate test catalog [Q-F01, Q-02–08](../design/qualification.md) maps requirements, fault cases and work packages to acceptance. Those IDs are design cases, not existing tests. PR #2 DOC01 merged; [CI #3](https://github.com/PenHsuanWang/event-works/actions/runs/49139797631) and [CI #4](https://github.com/PenHsuanWang/event-works/actions/runs/49139867413) passed basic checks. Agent auto-load and token measurement still pending.
