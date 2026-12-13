# Implementation status — as-built snapshot

Observed `master` at `9768873f12d538ebc92db9f4509efc121a4a0595`, 2026-12-14 (Taipei), initial 36-file commit. This is a source/evidence baseline, not a claim about later commits. EW-DOC01 itself adds documentation/tooling only. Verify actual checkout before modifying code.

| Component | State | Evidence / limitation |
|---|---|---|
| Entry / config / bootstrap / HTTP adapter | IMPLEMENTED | Go stdlib, JSON logging, signal cancellation, bounded server timeouts, GET/HEAD health/ready |
| OpenAPI | IMPLEMENTED (health only) | `api/openapi.yaml`; job POST 404 by design |
| Go module / build / unit tests | IMPLEMENTED, basic PASS | local Go 1.27.5 darwin/arm64 and remote Linux CI #1 |
| Dockerfile / Compose | CONFIGURED | static non-root/read-only/loopback review; execution not evidenced |
| Domain, processor, registry | IMPLEMENTED | Merged PR #6 (`23311be`); `internal/domain`, `internal/application`, `internal/processor/{passthrough,transform}`, `internal/archtest` |
| Business REST, auth, schemas | IMPLEMENTED (PR03 isolated candidate; live route OFF) | `feature/ew-pr03-rest-api`: isolated `httpapi.NewAdmissionHandler`, `authjwt.Verifier`, `schema.Validator`, `application.PolicyAuthorizer`/`AdmissionPort`; live `POST /api/v1/jobs` still 404 |
| PostgreSQL, job worker, lease | PLANNED | PR04 |
| Kafka publisher, outbox | PLANNED | PR05 |
| Operations APIs, metrics/traces | PLANNED | PR06; slog already present |
| Kubernetes deployment | PLANNED | PR07 |
| Web UI | DEFERRED | PR08 optional, separate design |

Current exact routes: GET/HEAD `/healthz`, GET/HEAD `/readyz`; health always 200 while serving, ready returns 503 when its atomic flag is false. Readiness is HTTP runtime only. Config: only `EVENTWORKS_HTTP_ADDR`; local default `127.0.0.1:8080`, Docker sets `:8080`. No third-party Go dependencies or go.sum. CI `go-check` passed for source baseline; [evidence](verification.md). Extended qualification and branch protection pending at last inspection. No license selected. Public repository must use synthetic examples.

Update this file in every PR changing behavior or evidence: include source revision or explicit candidate branch, changed path/contract IDs, status, test reference, and remaining limitations. Do not increment status because a design document exists. A documented source revision can remain older than a docs-only commit if code is unchanged and that distinction is explicit. For file-level navigation see [component index](agent/component-index.json).

## Post-DOC01 source snapshot
Observed `master` at `c010abb3d9ef1f345e1e1316e746d578abeefa4d` (2026-12-14 Taipei), PR #2 merged, tree `70bd7972a3869bb5c329b17cc45e82160681d427`. Runtime code is unchanged from initial Foundation. `tools/doccheck` and its tests, shared agent entry points and documentation are present. Master CI #4 succeeded. EW-DESIGN01 changes docs only; no Job/Processor/DB/Kafka/operations/observability/UI implementation. Foundation Docker/manual qualification not evidenced; branch protection false at inspection. Detailed design candidates are not delivery status.

## Post-DESIGN01 / DOC02 source snapshot
Observed master `366446d363e7f4c5c770a68548c464e1f0de4819` (2026-12-14 Taipei), PR #4 merged; PR #3 and PR #4 basic master CI passed. Both are docs-only and do not add product capabilities. Foundation remains health-only, with the same runtime source and active API; no domain, processor, DB, Kafka or UI implementation. On 2026-12-14, the default branch was verified protected by active ruleset 29426335 (see [GitHub setup](github-setup.md) and [verification](verification.md)); this supersedes the historical unprotected observation. Required CI status checks are not enforced by that ruleset. Foundation live container/drain qualification remains unverified. EW-DOC03 only reorganizes human-facing documentation.

## Post-DOC03 / EW-PR02 candidate snapshot
Observed master `c2b73278380bd1460a2be6e1cb8f6bd828664d34` (PR #5 merged, post-merge master CI run `49151924901` succeeded). Local Foundation Q-F01 container smoke and idle SIGTERM exit-0 passed on `c2b73278380bd1460a2be6e1cb8f6bd828664d34` (active in-flight drain remains unverified; see [verification](verification.md)). On candidate branch `feature/ew-pr02-domain`, EW-PR02 implements pure domain identities and guarded 8-state job / 5-state publication lifecycles (`internal/domain`), application-owned `Processor` port, strict JSON object validator and immutable versioned `ProcessorRegistry` (`internal/application`), independent reference processors (`internal/processor/passthrough`, `internal/processor/transform`), bootstrap composition/substitution tests (`internal/bootstrap/processor_registry_test.go`), and executable ADR-009 dependency conformance tests (`internal/archtest/dependency_test.go`). No business HTTP endpoints, REST admission, PostgreSQL, Kafka, worker pool, outbox relay, or third-party Go dependencies are added; Foundation health/readiness runtime remains unchanged.

## Post-PR02 / EW-PR03 candidate snapshot
Observed master `23311be5ecabea284d3250af2af3ac7fc9015e90` (PR #6 / EW-PR02 merged; PR CI `49165979449` and post-merge master CI `49166156340` succeeded). On candidate branch `feature/ew-pr03-rest-api` (under explicit owner-approved Decisions D–G and non-production Q-F01 development exception), EW-PR03 implements bounded HTTP admission DTOs and isolated handler (`internal/adapter/inbound/httpapi/{dto,admission}.go`), JWT Bearer verifier and bounded HTTPS JWKS resolver (`internal/adapter/inbound/authjwt`), local-only Draft 2020-12 JSON Schema adapter (`internal/adapter/outbound/schema`, `schemas/`), consumer-owned principal/authorization/schema/admission ports (`internal/application`), PR03 transport/JWT config validators (`internal/config/rest.go`), and isolated end-to-end bootstrap composition tests (`internal/bootstrap/admission_composition_test.go`). Live Foundation HTTP routing (`httpapi.New`, `bootstrap.Run`, `api/openapi.yaml`) remains health-only; `POST /api/v1/jobs` continues returning 404. No PostgreSQL, Kafka, worker pool, or production fake durable admission is present.
