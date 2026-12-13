# Agent task router — read only the matching row

Read AGENTS once, inspect actual checkout. For each task choose nearest component IDs from [component index](component-index.json). Always verify actual source; read active package spec if one exists. Add context only for touched boundaries, safety or unresolved semantics.

| Task | Start with (after AGENTS) | Code/test lookup |
|---|---|---|
| Foundation/startup/config/health | [status](../implementation-status.md), [PR01](../ew-pr01.md), [verification](../verification.md) | CMP-ENTRY/BOOT/CONFIG/HTTP |
| Domain / processor | [PR02](../engineering/work-packages/ew-pr02.md), [processor](../contracts/processor-pipeline.md), relevant [job](../contracts/job-persistence.md) / [event](../contracts/event.md) sections | CMP-DOMAIN/APP/PROC |
| REST/auth/validation | [PR03](../engineering/work-packages/ew-pr03.md), [HTTP](../contracts/http-api.md), [security](../architecture/security.md), active OpenAPI | CMP-HTTP/APP |
| Durable jobs / concurrency / SQL | [PR04](../engineering/work-packages/ew-pr04.md), [job](../contracts/job-persistence.md), [persistence](../design/persistence.md), [execution](../design/execution.md) | CMP-APP/WORKER/PG |
| Kafka / outbox / retries | [PR05](../engineering/work-packages/ew-pr05.md), [event](../contracts/event.md), [Kafka](../design/kafka-integration.md), targeted [persistence](../design/persistence.md) | CMP-KAFKA/RELAY/PG |
| Observability / ops queries | [PR06](../engineering/work-packages/ew-pr06.md), [operations](../design/operations.md), [HTTP](../contracts/http-api.md) query sections, [security](../architecture/security.md) | CMP-OBS/HTTP/APP |
| Deployment / CI / qualification | [PR07](../engineering/work-packages/ew-pr07.md), [deployment](../design/deployment.md), [QA](../design/qualification.md), [verification map](verification-map.md) | CMP-BOOT/BUILD/CI |
| Product changes | [vision](../product/vision.md), relevant [story](../product/user-stories.md), [use case](../product/use-cases.md), [constitution](../constitution.md) | roadmap / ADR only if decision changes |
| Architecture / dependency boundary | [architecture](../architecture.md), [component design](../architecture/component-design.md), [constitution](../constitution.md), relevant ADR | current imports / affected packages |
| Docs / handoff / agent tooling | [integrity](../engineering/knowledge-integrity.md), [context budget](context-budget.md), [compatibility](compatibility.md) if vendor-specific | CMP-DOCS, doccheck |
| Future UI | [operations UX](../product/operations-ui.md), query portions of HTTP contract | PR08 deferred, no frontend code |

For any task requiring a full cross-layer refactor, expand to linked contracts deliberately and state why. Do not treat missing future directories as broken code. If no matching route, read architecture and identify actual code by search, then propose minimal new navigation entry. Testing: [verification map](verification-map.md). Delivery: [template](../engineering/templates/delivery-report.md). Context limits are guidance, never a reason to skip critical constraints.

Detailed engineering design catalog: [EW-DESIGN01](../design/README.md). Only read [decision register](../design/decisions.md) entries and [QA](../design/qualification.md) rows matching your task. Draft machine-readable files are not active API/schema/config. PR08 remains deferred. For new tasks use current work package and targeted actual code; avoid loading entire catalog.
