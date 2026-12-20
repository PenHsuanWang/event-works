# EW-PR06 — Operations API & Observability

Status: implemented candidate on `feature/ew-pr06-operations` (based on merged EW-PR05 `master` `ad22238830917154a121f48e3dbf546a020b3833`, owner-approved Decisions S–W, Migration `0005`, Prometheus `v1.25.0`, OpenTelemetry `v1.48.0`). Default Foundation runtime remains health-only (`404` on `/api/v1/*`, `/metrics`, `/debug/pprof/*`); latest-HEAD real Kafka rerun and candidate container rebuild remain pending host qualification blockers.

## Preconditions
PR05 merged via PR #9 (`ad22238830917154a121f48e3dbf546a020b3833`); Decisions S–W approved; Go 1.27.5 toolchain verified.

## Requirement and context
R-07/08/11; C-06/07. Implemented against [operations](../../design/operations.md), [HTTP](../../contracts/http-api.md), [security](../../architecture/security.md), [runtime](../../operations/runtime.md), and [decisions](../../design/decisions.md). See [component index](../../agent/component-index.json) and [QA plan](../../design/qualification.md).

## Implementation scope
Implemented 8-capability per-grant authorization (`internal/application/authz.go`), HMAC-SHA256 stateless keyset pagination & retention tombstone read-side contract (`internal/application/operations_ports.go`, `internal/application/operations/service.go`), migration `migrations/0005_operations_query_support.sql` (`CurrentSchemaVersion = 5`), scoped PostgreSQL projections & `READ ONLY REPEATABLE READ` overview (`internal/adapter/outbound/postgres/operations.go`), 12 authenticated operations/admission HTTP routes (`internal/adapter/inbound/httpapi/operations.go`, `api/openapi.yaml` v0.3.0), audited processing/publication retries with `expected_generation` fencing & exact `audit_id` reconciliation, narrow `MetricsRecorder`/`Tracer` ports wired into HTTP/worker/relay, Prometheus + OpenTelemetry + separate protected diagnostics adapter (`internal/adapter/outbound/telemetry/`), strict config & bootstrap integration (`internal/config/operations.go`, `internal/bootstrap/business.go`), and `Q-ARCH-02/03` conformance checks. No UI or physical retention purge.

## Actual touchpoints
`internal/application/{authz,errors,admission,execution_ports,publication_ports,operations_ports,telemetry_ports}.go`, `internal/application/operations/service.go`, `internal/application/execution/{admission,worker}.go`, `internal/application/publication/relay.go`, `migrations/0005_operations_query_support.sql`, `internal/adapter/outbound/postgres/{store,migrate,admission,execution,publication,operations}.go`, `internal/adapter/outbound/kafka/producer.go`, `internal/adapter/inbound/httpapi/{dto,admission,operations,router}.go`, `internal/adapter/outbound/telemetry/{metrics,tracing,diagnostics}.go`, `internal/config/{operations,business}.go`, `internal/bootstrap/business.go`, `internal/archtest/dependency_test.go`, `api/openapi.yaml`, `docs/`.

## Acceptance and handoff
Q-06A/B real PostgreSQL 16.13 + HTTP + Prometheus/OTLP/diagnostics tests, `EXPLAIN` index verification, `SQLSTATE 42501` privilege checks, `make check`, `make race`, `go run ./tools/doccheck`, `go mod verify`, `govulncheck`, and Redocly OpenAPI 3.1 lint executed on Go 1.27.5; recorded in [verification ledger](../../verification.md) and untracked `EW_PR06_DELIVERY_REPORT.md`. Latest-HEAD real Kafka rerun and candidate Docker container build remain pending host qualification.

## Open environment decisions
Actual enterprise IdP claim mapping, production Prometheus scrape / OTLP collector endpoints and TLS CAs, alert thresholds / SLOs, and physical retention purge policy (PR07+).
