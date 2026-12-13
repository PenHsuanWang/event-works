# EventWorks architecture baseline

## Scope
RESTful JSON submission, one compiled-in processor per named pipeline, Kafka producer output, durable job state and operations API in later work packages. External Kafka is company-managed. No broker provisioning, consumer runtime, vendor-specific integrations, external HTTP enrichment, arbitrary scripts, dynamic plugins, DAGs or Web UI implementation in the backend kickoff.

## Package map
| Path | Responsibility | Status |
|---|---|---|
| cmd/eventworks | process entry, signals, exit | implemented |
| internal/bootstrap | composition root and lifecycle | implemented |
| internal/config | typed environment settings | implemented |
| internal/adapter/inbound/httpapi | HTTP transport, health | implemented |
| internal/domain | job/event/pipeline invariants | PR02 |
| internal/application | use cases and narrow consumer-owned ports | PR02+ |
| internal/processor | compiled-in pass-through / transform | PR02 |
| internal/adapter/outbound/postgres | pgx/sqlc repositories and transactions | PR04 |
| internal/adapter/outbound/kafka | franz-go publishing | PR05 |
| internal/observability | instrumentation, redaction | PR06 |
| api/ | OpenAPI public contract | health only |
| schemas/, configs/, migrations/ | versioned schemas, config and SQL | as needed |
| tests/integration, tests/e2e, tests/performance | cross-boundary tests | as needed |
| deploy/kubernetes | application-only manifests | PR07 |
| web/ or separate repository | future UI | deferred |

Do not create empty directories just to match the target tree. One Go module, no public pkg/ or go.work until independent reuse requires it. Use package-level interfaces near the consumer; no generic repository abstractions without a demonstrated need.

## Dependency direction (source imports)
`cmd → bootstrap → concrete adapters + application`; `HTTP adapter → application`; `application → domain`; `processor → domain/application contracts`; `outbound adapters → application ports/domain`. Domain never imports concrete adapters. Configuration and observability attach at composition/adapter boundaries; domain has no transport dependency. Runtime call flow is distinct from compile-time dependency direction.

## Target runtime invariants (not implemented)
- Authenticate and authorize caller/pipeline; validate JSON shape and size. HTTP 202 only after durable job commit. Scope idempotency key by authenticated principal/pipeline, reject same key with different request hash. Freeze pipeline and processor version at acceptance.
- Worker claims durable jobs with lease/fencing and bounded concurrency. Explicit processing retry budget. Atomic commit of result + immutable outbox record + state. Kafka topic from approved configuration; no caller-controlled topics or admin calls.
- Relay publishes with stable event ID, idempotent producer and configured delivery timeout. Persist ACK receipt (topic/partition/offset). Crash after ACK before SQL update may produce duplicates; consumer dedupe is required. Retry publish without rerunning processor. Never claim end-to-end exactly once.
- Separate acceptance/processing/publication status and retain audit evidence. Define retention and access to payloads; redact logs, bound backlog, stop intake when durable admission unavailable. Kafka outage need not kill liveness. Readiness policy must reflect service admission capability.
- Operations UI may use query APIs later; no direct database or Kafka access from browser. Start with polling before SSE; private metrics/pprof only. Start one runtime process, enable replicas only after lease/fencing tests.

## Intended contract
POST /api/v1/jobs (202 after commit), GET /api/v1/jobs/{id}, GET /api/v1/pipelines, GET /api/v1/publications/{id}, POST /api/v1/publications/{id}/retry. This is a proposal, not advertised in active OpenAPI until implemented. Versioned JSON schema per pipeline; stable event_id and correlation_id; no unrestricted topic or processor selection.

When external Go dependencies are introduced, update Dockerfile to copy go.sum and CI caching to use the committed module checksums.
