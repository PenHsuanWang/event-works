# EW-DESIGN01 — Detailed software design and implementation blueprint

Status: EW-DESIGN01 documents merged as PR #3 on 2026-12-14; detailed candidate decisions still require owner review. Baseline master `c010abb3d9ef1f345e1e1316e746d578abeefa4d`, tree `70bd7972a3869bb5c329b17cc45e82160681d427`. Application behavior is still Foundation only. This document does not authorize product implementation, production rollout, PR merge or tag. Existing selected Go/generic REST/Kafka boundaries remain. Detailed choices below are recommended defaults, not accepted ADRs or measured SLOs.

## Read by task, not in bulk
| Concern | Canonical home |
|---|---|
| Product scope, user stories, use cases | [vision](../product/vision.md), [stories](../product/user-stories.md), [use cases](../product/use-cases.md) |
| Architecture and dependency boundaries | [HLD](../architecture.md), [module design](../architecture/component-design.md), [module implementation detail](modules.md) |
| HTTP integration | [HTTP semantics](../contracts/http-api.md), [draft OpenAPI](draft/openapi-target.yaml) |
| Processor implementation | [processor/pipeline contract](../contracts/processor-pipeline.md) |
| SQL/state/transaction | [job contract](../contracts/job-persistence.md), [persistence design](persistence.md) |
| External Kafka integration | [event contract](../contracts/event.md), [Kafka integration](kafka-integration.md) |
| Runtime reliability | [reliability](../architecture/reliability.md), [execution design](execution.md) |
| Config, authentication and boundaries | [configuration](configuration.md), [security](../architecture/security.md) |
| Ops/telemetry/deployment | [runtime](../operations/runtime.md), [operations design](operations.md), [deployment](deployment.md) |
| Quality and implementation sequence | [QA plan](qualification.md), [roadmap](../roadmap.md), work packages linked there |
| Decision gates | [ADR-006](../adr/0006-implementation-sequencing.md), [ADR-007](../adr/0007-contract-profile.md), [ADR-008](../adr/0008-runtime-persistence.md), [decision register](decisions.md) |

The files in `draft/` are review fixtures only. Do not generate live HTTP routes, run migrations or deploy from them. Active OpenAPI remains `api/openapi.yaml`. Schema and interface names in this design may be refined by the responsible PR; record changes and update the one canonical contract. No full-doc auto imports. Read the relevant work package and targeted section(s), then inspect actual code. Use synthetic fixtures only in this public repo.

EW-DOC02 records the selected [modular hexagonal architecture](../adr/0009-modular-hexagonal-architecture.md), reinforces [module boundaries](../architecture/component-design.md) and extends [QA traceability](qualification.md). No acceptance of unrelated proposed defaults or active API/source changes.
