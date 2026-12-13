# EventWorks high-level architecture (HLD)

Status: owner-selected generic scope and modular monolith with hexagonal architecture ([ADR-009](adr/0009-modular-hexagonal-architecture.md)); detailed target design proposed. For current code see [implementation status](implementation-status.md); component responsibilities and dependencies live in [component design](architecture/component-design.md).

## System context and target container view
```mermaid
flowchart LR
  C[External API caller] -->|HTTPS JSON| H[Go HTTP adapter]
  U[Operator / future Web UI] -->|Authorized HTTP queries| H
  subgraph EW[EventWorks modular monolith]
    H --> A[Application use cases]
    A --> W[Bounded execution worker]
    W --> P[Processor port / immutable registry]
    P --> PA[Compiled processor A]
    P --> PB[Compiled processor B]
    P --> PC[Future compiled processor]
    W --> O[Result and outbox transaction]
    O --> R[Outbox relay]
  end
  A --> D[(Application PostgreSQL)]
  O --> D
  R --> D
  R -->|Kafka protocol| K[External Kafka cluster]
  K --> X[External consumers]
  EW -.-> T[Telemetry infrastructure]
```
Kafka and PostgreSQL can be company-provided, but DB schema/credentials are application-owned and isolated. No direct dependency on any ML or manufacturing system. External consumers and broker management are out of scope. Ops UI future; only API queries/control, never direct DB/Kafka.

## Design decisions
- API-first, one registered processor per named pipeline, configuration-driven routing; no arbitrary DAG or scripts. Go stdlib HTTP, franz-go and pgx/sqlc/Goose candidates introduced in dedicated work packages; no third-party packages in foundation.
- Durable asynchronous path is target: auth/schema/admission → worker → processing → atomic result/outbox → relay → ACK receipt. See [job contract](contracts/job-persistence.md) and [reliability](architecture/reliability.md).
- Single executable, process and one replica first. Independently develop/test inbound adapters, each compiled processor, persistence and publication adapters against explicit ports; compile and deploy together. Split API/worker/relay only after a separate reviewed ADR justified by measured load, isolation or deployment policy; UI hosting remains deferred. Multi-replica requires claim/fence and shutdown evidence. No cluster provisioning in app manifests.
- Application/domain import direction distinct from runtime arrows. No adapter code in core. Configuration parsed at startup and passed as typed values. Interfaces near consumer; dependencies wired in bootstrap.

## Active baseline
Only `cmd/eventworks`, `internal/bootstrap`, `internal/config`, `internal/adapter/inbound/httpapi` exist; OpenAPI advertises health endpoints only. No job submission, processors, DB, Kafka or UI. Do not add empty target packages. See [ADR index](adr/README.md), [constitution](constitution.md), [roadmap](roadmap.md).

## Detailed design extension (EW-DESIGN01 candidate)
Read [design index](design/README.md) by task. Proposed ADR-006 moves minimum atomic outbox storage into PR04 with default business activation off; PR05 integrates actual Kafka relay before live business admission. Detailed [decision register](design/decisions.md) lists environment gates and unaccepted defaults. Actual health-only OpenAPI and source remain unchanged.
