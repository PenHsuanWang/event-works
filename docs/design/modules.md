# Detailed module implementation specification

Status: proposed target; package ownership remains in [component design](../architecture/component-design.md). Names below are proposed shapes, not existing Go symbols. Create only needed paths in their PR. Single module, narrow consumer-side interfaces, constructor injection, no service locator.

## Module responsibilities and touchpoints
| Component | Input → output | Owns | Must not own |
|---|---|---|---|
| ENTRY / BOOT | signals + config → running service/exit | startup, dependencies, lifecycle, close order | business decisions, SQL query logic |
| CONFIG | typed env/file refs → validated immutable settings | parsing, validation, redacted startup diagnostics | dynamic remote config, secret logging |
| HTTP | request + verified identity → DTO/response | body/headers, auth middleware, error mapping | SQL, Kafka, worker goroutines |
| DOMAIN | domain values/events → validated transitions | pure identity, state, version, invariant | clocks, IO, framework, global mutation |
| APP | typed commands/query → result/error | admission, status/query/control orchestration, ports | transport/SQL SDK |
| PROC | immutable input/config → data/error | business logic only, bounded cancellation | topic/key override, ACK, state, external calls |
| WORKER | claimed job → fenced result or failure | poll, attempt budget, processor call, schema validation, event construction | raw DB calls, network publication |
| PG | atomic commands → durable facts | transaction, locks, fence, capacity, migration, storage | business transformation |
| RELAY | claimed outbox → fenced receipt/failure | dispatch, publish budget, stale-owner protection | processor, arbitrary reroute |
| KAFKA | immutable record → receipt or classified error | client, auth, buffering, timeout, ACK mapping | SQL, broker/topic admin, business rules |
| OBS | boundary events → logs/metrics/traces | low-cardinality, redaction, instrumentation | changing domain outcome |

## Proposed package layout
```
cmd/eventworks/main.go
internal/
  domain/                 # start small; split job/event/pipeline only when justified
  application/            # commands, query, narrow ports and registry
    execution/            # PR04 worker
    publication/          # PR05 relay
  processor/              # reference processors; separate files/packages by need
  adapter/inbound/httpapi/
  adapter/outbound/postgres/
  adapter/outbound/kafka/
  bootstrap/ config/ observability/
api/ schemas/ configs/ migrations/ deploy/kubernetes/
tests/integration/ tests/e2e/ tests/performance/
```
The application package must not import concrete processors; bootstrap imports both and freezes the registry. `execution` and `publication` import narrow contracts in application/domain; parent application must not import children if that creates cycles. Prefer colocated Go tests. No generic repository interface, generic service framework, or empty scaffolding.

## Interface sketches (illustrative non-compiling excerpts)
```go
// Application-owned port, implementation in processor/.
type Processor interface {
    Process(ctx context.Context, in ProcessInput) (ProcessResult, error)
}
// Separate ports by consumer; each method is a transaction boundary.
type AdmissionStore interface {
    Admit(ctx context.Context, cmd Admission) (AdmissionOutcome, error)
}
type JobExecutionStore interface {
    ClaimJobs(ctx context.Context, owner string, limit int) ([]JobClaim, error)
    RenewJob(ctx context.Context, claim JobClaim) error
    CommitResultAndOutbox(ctx context.Context, claim JobClaim, result ResultAndEvent) error
    RecordProcessingFailure(ctx context.Context, claim JobClaim, failure Failure) error
}
type PublicationStore interface {
    ClaimPublications(ctx context.Context, owner string, limit int) ([]PublicationClaim, error)
    RenewPublication(ctx context.Context, claim PublicationClaim) error
    CommitReceipt(ctx context.Context, claim PublicationClaim, receipt Receipt) error
    RecordPublishFailure(ctx context.Context, claim PublicationClaim, failure Failure) error
}
type Publisher interface {
    Publish(ctx context.Context, record ImmutableRecord) (Receipt, error)
}
```
Do not expose `pgx.Tx`, `http.Request`, Kafka `Record`, or SQL errors in these signatures. `Claim` includes ID, fence, owner and pinned snapshot; `AdmissionOutcome` distinguishes new vs existing. Domain errors + application classified errors map once at adapter. Separate narrow read/control ports only when implemented; no broad `Store` exposing arbitrary CRUD. Use explicit copies for `json.RawMessage`, maps and record slices. Time/ID sources injected at application boundary; DB authoritative for lease validity. Validate structured errors (`invalid`, `conflict`, `not found`, `forbidden`, `unavailable`, `stale claim`, `retryable`, `permanent`, `ambiguous`) with typed errors/errors.Is; do not string-match driver messages.

## Startup and shutdown wiring
1. Parse configuration, validate bounds and profiles, initialize redacted logger and signal context. Compile immutable registry/schemas/pipelines before activation.
2. Open DB pool, verify migration compatibility; do not auto-run destructive migrations. Construct Kafka client in PR05, fail invalid static config; temporary broker unreachable follows documented degraded/admission policy.
3. Construct stores, admission/use cases, workers and relay. Register routes only for fully qualified phase. Bind HTTP, enable readiness when admission prerequisites are satisfied. Start bounded polling loops under service context.
4. Shutdown: stop admission/claims, flip ready false, stop HTTP acceptance/drain, allow existing attempts and receipt transactions to finish within global grace, cancel stragglers, close clients after worker loops join. Non-cooperative processor is a defect: context cancellation is cooperative, not a goroutine kill. Do not spawn unbounded timeout wrappers. Process-level termination is fallback; leases recover durable records.

## Code conventions
Use context first, errors last, `errors.Is/As`, explicit constructor dependencies, small packages, meaningful zero-value policy, no panic for bad user input, no logging secrets or full payload. Use table-driven tests, deterministic fakes and injected time/IDs where appropriate; no arbitrary sleeps in unit tests. Cross-layer tests exercise real transactions and broker delivery separately. Avoid speculative abstractions. Keep exact Go version synchronized, introduce one reviewed SDK at a time, commit go.sum. Update active OpenAPI and index only for implemented symbols. See [PR02](../engineering/work-packages/ew-pr02.md) for first coding task.

## Independent extension and composition
Within `internal/processor/`, use separate cohesive packages for independent business implementations with different owners or change cycles (e.g. `passthrough/`, `transform/`; proposed, not existing paths). A processor owns its implementation, private types, fixtures and colocated tests. Application owns the shared port and registry contract; only bootstrap registers concrete ID/version implementations. Registry construction is immutable and explicit, not global init registration or service location. Schema/config updates accompany a new processor as applicable; unrelated processor/HTTP/SQL/Kafka code remains unchanged unless a reviewed contract change is required. Reference processors demonstrate this seam in PR02.

Inbound adapters translate DTO/identity to application commands and map outcomes; never access DB, publisher or concrete processor. Outbound adapters implement narrow consumer ports and translate driver types/errors internally; never depend on inbound adapters or business implementations. REST/Kafka scope remains unchanged; new protocols/destinations require approval. Replace implementations via constructor injection/bootstrap and contract tests.

Develop modules with isolated tests and synthetic fixtures/fakes; fakes do not qualify real integrations. Coordinate shared port/schema/registry changes with one designated owner and contract review. Build/release one executable initially; source isolation does not promise separate process failure domains. See [import policy](../architecture/component-design.md) and [ADR-009](../adr/0009-modular-hexagonal-architecture.md).
