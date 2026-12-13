# Product vision and requirements

Status: owner-selected product direction; detailed requirements below are target specifications for review, not released behavior. Product EventWorks; repository event-works; executable eventworks; EW work packages.

## Problem and value
External clients need a reusable, reliable way to submit structured data, execute application-specific logic, and deliver business events without coupling callers to Kafka credentials, topic rules, retry policy or persistence. EventWorks owns processing execution and publication evidence. It is not a broker, data lake, ML platform, workflow orchestrator or generic streaming computation engine. Go provides a small deployable service and cloud-native learning/engineering value.

## Actors
- API caller/integrator: submits JSON, obtains job ID, queries progress; may be any language or industry.
- Business developer: implements a deterministic compiled processor against the shared contract; tests business rules without infrastructure.
- Application operator: sees health/backlog/jobs/delivery receipts, performs authorized retry without rerunning completed processing.
- Kafka consumer (external): receives events, deduplicates by stable event_id; consumer implementation is outside the project.
- Platform/security administrator: provisions external Kafka topics/ACLs and database access, supplies secrets and approves pipeline versions. EventWorks never administers brokers.

## Requirements catalog
| ID | Target requirement | Gate |
|---|---|---|
| R-01 | Authenticated REST JSON ingress, payload size/schema checks and stable error contract | PR03/04 |
| R-02 | Named approved pipeline selects one compiled processor and pinned version; pass-through and simple deterministic transform references | PR02 |
| R-03 | Durable 202 and scoped request idempotency | PR04 |
| R-04 | Bounded worker claims, lease/fence and crash recovery | PR04 |
| R-05 | Atomic result and outbox, external Kafka publishing, stable event envelope and ACK receipt | PR05 |
| R-06 | Bounded classified retries; explicit failed job and separate publication retry; no silent loss | PR04/05 |
| R-07 | Authorized job/result/publication queries, audit trail, operational status | PR06 (minimal job query PR04) |
| R-08 | Structured logs, metrics, traces, private diagnostics and meaningful readiness | PR06 |
| R-09 | Portable config, non-root container, application-only K8s, security and fault/load acceptance | PR07 |
| R-10 | Future browser operations portal with input/result/event inspection and control | PR08 deferred |
| R-11 | Data retention, payload redaction/access control, bounded backlog and operator recovery | PR03–07 |
| R-12 | Cross-agent documentation and traceable verification | EW-DOC01 onward |

## Scope and measures
MVP backend is REST → processor → Kafka, with PostgreSQL durable state and outbox. No EBM, ML System, MES, EAP, E3, RabbitMQ, MLflow, Databricks, MinIO, or their SDKs. A future external client may submit an inference result as ordinary JSON; optional outbound HTTP enrichment requires new approval. No generic DAG, arbitrary output adapters, consumer runtime, visual builder, multi-tenant platform or dynamic script/plugin in MVP. UI is planned but not backend acceptance gate.

Success: correct result and immutable event, durable acceptance, observable job and ACK, recovery under broker/DB/process failures, reproducible evidence on externally managed infrastructure, deployability on VM/K8s. Numeric throughput, p95/p99 latency, availability, retention, recovery objective and cost are open decisions; no promised SLO until workloads and benchmarks are agreed. Use synthetic workloads in public docs.
