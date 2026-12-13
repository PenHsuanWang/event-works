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
