# Design decision and environment register

Status: proposed EW-DESIGN01. Selected: Go, one module, domain-agnostic REST ingress, Kafka egress (existing external broker), no ML or enterprise-specific integration. Other detailed choices are candidates until owner accepts them. ADRs record decisions, not implementation evidence. Do not claim these are corporate requirements.

| ID | Recommended decision / fallback | Owner gate / PR |
|---|---|---|
| D-01 | Move minimal outbox storage and atomic result/outbox commit to PR04; publication relay and activation in PR05. Keep public business routes off until safe. | ADR-006, approve before PR04 |
| D-02 | JSON object payload, strict envelope, reject duplicate keys at all levels, schema Draft 2020-12 local refs only. | PR02 processor I/O subset accepted (Decision B); REST envelope, schema engine, depth/size limits remain proposed for ADR-007 / PR03 |
| D-03 | Fingerprint SHA-256 exact request body bytes after bounded read, excluding headers; principal/pipeline scope. Identical bytes only; no semantic canonicalization. Duplicate returns 200 current state + Location. | ADR-007, PR03/04 |
| D-04 | OIDC/JWT bearer verification with issuer, audience, alg allowlist and trusted JWKS; dev explicit static token adapter only if needed, loopback, never default bypass. | PR03; actual issuer/claims/roles and credential policy needed |
| D-05 | PostgreSQL 16+ candidate compatibility baseline, actual supported DB version from provider; pgx + reviewed migrations; sqlc/Goose only if benefit demonstrated. | PR04 |
| D-06 | Fenced DB-time claims, one result and outbox per job; retry budgets by phase; no cancellation in MVP. | PR02 pure domain state subset accepted (Decision A); SQL fencing, DB leases, and persistence remain proposed for ADR-008 / PR04 |
| D-07 | franz-go, all ISR acks and idempotent producer; no Kafka transactions needed for SQL outbox; one approved destination and string key per pipeline. | PR05; auth, ACL, topic/key, max record and supported versions from broker owner |
| D-08 | No strict per-key ordering, no exactly-once, no DLQ topic management. Terminal failure visible in app DB. | PR05/consumer agreement |
| D-09 | Static immutable pipeline revisions and digest; fail startup if active config invalid; pending jobs with missing old processor visibly fail processing, never reinterpret. Retain old revisions in rollout. | PR02 immutable `(ProcessorID, ProcessorVersion)` registry & pinned ref subset accepted (Decision C); DB snapshot persistence and rollout compatibility remain proposed for PR04/07 |
| D-10 | Separate payload/read/retry capabilities; principal ownership default, explicitly granted operator cross-resource access, no public diagnostics. | PR03/06 |
| D-11 | Dev profile values in [configuration](configuration.md), not production limits. Establish workload, latency and recovery objectives before release. | PR04–07 |
| D-12 | Retention, legal data class, encryption, backup/restore, idempotency replay window must be approved; no silent deletion or reuse while active. | PR04/07 |
| D-13 | One process initially; 1 replica until concurrent lease/capacity tests and deployment review. K8s service/ingress only app. | PR07 |
| D-14 | React/TS/Vite, polling first, no SSE until need; embed or separate hosting decision deferred. | PR08 approval |
| D-15 | Public source license/IP policy, branch rules and release authorization remain owner decisions. | owner |

For unavailable inputs: develop against synthetic contract fixtures and isolated test infra; record blocked real qualification. Never assume a broker, token issuer, DB password, TLS exception, service address, topic or quota. Do not replace a failed integration with a mock and report a real PASS.

## Architecture alignment (EW-DOC02)
D-16: Owner selected modular monolith + hexagonal architecture ([ADR-009](../adr/0009-modular-hexagonal-architecture.md)); single initial executable/deployment, independent module development, no runtime split in MVP. D-13 topology is consistent; replica qualification and future split remain gated. No blanket approval of D-01–D-15, especially D-06/D-09. Record remaining decisions in their responsible work packages.

## Scoped EW-PR02 decision approvals
Owner approved the following EW-PR02 subsets on 2026-12-14 without promoting PR03+ REST, SQL, Kafka, or production policies:
- **Decision A (D-06 / ADR-008 PR02 subset):** Eight canonical job states (`ACCEPTED`, `PROCESSING`, `PROCESS_RETRYING`, `PROCESSING_FAILED`, `PUBLISH_PENDING`, `PUBLISH_RETRYING`, `PUBLISH_FAILED`, `COMPLETED`), `PROCESSED` as a timeline milestone only, `COMPLETED` terminal, separate processing and publication retry semantics with a 5-state publication lifecycle (`PENDING`, `SENDING`, `RETRYING`, `FAILED`, `ACKED`), and no cancellation/deletion workflow in MVP. SQL fencing, DB clocks/leases, and persistence remain proposed for PR04+.
- **Decision B (D-02 PR02 subset):** Strict RFC 8259 UTF-8 JSON object root for processor payload/result, nested objects/arrays allowed, recursive duplicate-key rejection (including escaped-equivalent keys), exact numeric precision, pass-through copy semantics, and reference transform (`value` → `processed_value`, rejecting missing, non-numeric, or colliding fields). REST envelope validation, JSON Schema Draft 2020-12 engine, depth/size caps, authentication, and request fingerprinting remain proposed for PR03+.
- **Decision C (D-09 PR02 subset):** Immutable `(ProcessorID, ProcessorVersion)` processor registry frozen at construction, exact-version lookup only with multi-version coexistence and no fallback, immutable pinned pipeline references, and no mutable global registry or dynamic loading. Database snapshot persistence, config activation, and rollout compatibility remain proposed for PR04/07.
