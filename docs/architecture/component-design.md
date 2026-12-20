# Component design and Go package map (LLD)

Status: target package design, not implementation. Existing entry points listed in [component index](../agent/component-index.json). Create packages only in their work package. One go.mod; no go.work or exported pkg/ until independent reuse justifies it.

| Component ID | Target path | Responsibility / owner | Boundary |
|---|---|---|---|
| CMP-ENTRY | cmd/eventworks | process signal context, errors, exit status | bootstrap/config only |
| CMP-BOOT | internal/bootstrap | composition root, HTTP lifecycle, resource cleanup | wires concrete adapters |
| CMP-CONFIG | internal/config | typed env/file config, validation | no processing logic |
| CMP-HTTP | internal/adapter/inbound/httpapi | HTTP auth/validation/mapping, health, query | calls application, no SQL or producer |
| CMP-DOMAIN | internal/domain | Job/Event/Pipeline/Publication identities and invariants | no infrastructure imports |
| CMP-APP | internal/application | admission/query use cases, consumer-owned ports | depends on domain |
| CMP-PROC | internal/processor | compiled pass-through/transform, registry wiring contracts | domain/application contracts only |
| CMP-WORKER | internal/application/execution (proposed) | claim, process, fence, retry, cancellation | application ports, not SQL SDK |
| CMP-PG | internal/adapter/outbound/postgres | PG transactions, repositories, migrations | implements application ports |
| CMP-KAFKA | internal/adapter/outbound/kafka | producer config, publication and receipt | implements publisher port |
| CMP-RELAY | internal/application/publication (proposed) | outbox claim/retry/ack coordination | separate from business processing |
| CMP-OBS | internal/observability | instrumentation, redaction, runtime metrics | boundary decorators, not domain |

Other target roots: `schemas/` versioned JSON Schema, `configs/` synthetic config examples, `migrations/` SQL, `tests/integration`, `tests/e2e`, `tests/performance`, `deploy/kubernetes`, optional `web/`. These paths are proposals, not promised exact names. Go unit tests colocated with packages. `api/openapi.yaml` active transport contract; docs/contracts hold target intent. Keep dependencies acyclic; domain does not know application. Processor implementation imports consumer contract, not reverse; registry is assembled by bootstrap.

```mermaid
flowchart TD
  cmd --> boot[bootstrap]
  cmd --> conf[config]
  boot --> conf
  boot --> http[HTTP adapter]
  boot --> app[application]
  boot --> proc[processor implementation]
  boot --> pg[PG adapter]
  boot --> kafka[Kafka adapter]
  http --> app
  pg --> app
  kafka --> app
  proc --> app
  app --> domain
```

Interface sketch (not actual API): `Processor.Process(context.Context, ProcessInput) (ProcessResult, error)` and `Publisher.Publish(context.Context, Event) (Receipt,error)`. Registry keyed by trusted processor ID/version, not an arbitrary code loader. Persistence ports must express atomic use-case operations (admit with idempotency, commit fenced result/outbox, mark fenced receipt), not generic CRUD that leaks transaction semantics. Use domain value types and explicit errors; transport maps them to HTTP. Avoid broad repository interfaces. No background goroutine from a handler with request-scoped context for durable execution.

Detailed per-module inputs/outputs, interface sketches, lifecycle and coding conventions: [module implementation specification](../design/modules.md). Do not mistake illustrative symbols or target paths for existing packages.

## Package dependency policy (ADR-009)
Rows import columns; allowed is permission, not a requirement. The table governs direct internal production imports across module families, including descendants. Same-family imports are not unrestricted: domain remains acyclic, application base contracts never import execution/publication, execution and publication never import each other, and concrete processors or adapters never import sibling implementations. Runtime arrows are not import arrows.

| Importer | Domain | Application | Processor | Inbound | Outbound | Bootstrap |
|---|---|---|---|---|---|---|
| Domain | own | no | no | no | no | no |
| Application | yes | own | no | no | no | no |
| Processor | yes | port only | own | no | no | no |
| Inbound | yes | use case/port | no | own | no | no |
| Outbound | yes | port only | no | no | own | no |
| Bootstrap | yes | yes | yes | yes | yes | own |

- `cmd/eventworks` imports bootstrap/config only among internal packages. Bootstrap is the composition root and only cross-implementation production wiring location.
- Config parses typed immutable settings; must not import business/adapter/bootstrap code. Pass module-local values via constructors; no global config dependency in core. Observability may use narrow core contracts and wrap boundaries through bootstrap; domain remains telemetry-independent. Application receives instrumentation through narrow ports, not concrete observability or SDKs. Concrete SDK imports confined to owning adapter/instrumentation boundary.
- Processors/adapters may use their own private subpackages and reviewed pure helpers, not sibling implementations. Avoid generic shared utility packages; new shared packages require explicit ownership and policy.
- Go internal visibility and cycle checks alone do not enforce these rules. Deterministic direct production-import conformance tests are implemented in `internal/archtest/dependency_test.go` (EW-PR02, extended in EW-PR03 for `authjwt`/`schema`, EW-PR04 for `internal/application/execution` and `internal/adapter/outbound/postgres` with exclusive `github.com/jackc/pgx/v5` ownership, and EW-PR05 for `internal/application/publication` and `internal/adapter/outbound/kafka` with exclusive `github.com/twmb/franz-go` ownership and strict execution/publication isolation) and run under `go test ./...` / `make check`; extend with new families as they appear. See [QA](../design/qualification.md). No empty scaffolds or runtime splitting.
