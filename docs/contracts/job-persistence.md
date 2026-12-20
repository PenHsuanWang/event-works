# Job state, idempotency and persistence

Status: pure domain job/publication state model (EW-PR02, `internal/domain/state.go`), PR04 PostgreSQL durable persistence/execution (`migrations/0001_initial.sql`, `migrations/0002_capacity_integrity_gate.sql`, `internal/adapter/outbound/postgres`, `internal/application/execution`), and PR05 publication persistence/relay (`migrations/0003_publication_runtime.sql`, `T6–T9`, column-scoped `publications` grants, exact paired-state `ReconcileCapacity`, atomic `SyncPipelineActivations`, `internal/application/publication`) accepted for PR02–PR05 scope and implemented (verified against real PostgreSQL 16.13 and Apache Kafka 3.9.0; default business activation remains OFF). Production retention, purging and PR06 operations APIs remain deferred. No access to external systems' internal DBs.

## Conceptual entities
| Entity | Key facts |
|---|---|
| Job | job_id, principal, pipeline revision, request fingerprint, input ref/data, status, attempts, lease owner/fence/expiry, deadline, timestamps, sanitized failure |
| Idempotency | unique principal + pipeline identity + key, fingerprint, job_id; atomic with job, retention policy |
| ProcessingResult | immutable result per completed processing attempt committed by current fence, schema/processor revision |
| Outbox/Publication | stable event_id, job_id, bytes/key/topic/headers, delivery attempts, next attempt, lease/fence, status, receipt |
| JobEvent/Audit | append-only transition/control history with actor, reason, time, correlation; payload not duplicated unnecessarily |

Tables may combine concepts where justified; executable DDL only in PR04/05. The candidate physical design and transaction boundaries are in the persistence design. Enforce uniqueness at DB, foreign keys, explicit transactions and indexes for claim/list queries. Data retention must preserve key/event identity for documented replay window; do not delete active work. Audit/metadata may outlive restricted payloads according to policy.

## State semantics
Proposed canonical aggregate states: `ACCEPTED`, `PROCESSING`, `PROCESS_RETRYING`, `PROCESSING_FAILED`, `PUBLISH_PENDING`, `PUBLISH_RETRYING`, `PUBLISH_FAILED`, `COMPLETED`. `PROCESSED` is a milestone/timeline event, not a separate externally observable durable state if result/outbox commit is atomic. Earlier design used PROCESSED as a stage; the EW-DESIGN01 profile recommends timeline-only, subject to PR02/04 review. Never model a state that falsely implies publish without outbox.

| From | To | Guard |
|---|---|---|
| ACCEPTED / PROCESS_RETRYING | PROCESSING | valid claim, budget/deadline |
| PROCESSING | PROCESS_RETRYING / PROCESSING_FAILED | current fence, classified failure/expiry and budget; recovery with locked expired claim |
| ACCEPTED / PROCESS_RETRYING | PROCESSING_FAILED | recovery verifies deadline/budget exhausted before new claim |
| PROCESSING | PUBLISH_PENDING | one fenced transaction persists result + outbox |
| PUBLISH_PENDING / PUBLISH_RETRYING | PUBLISH_RETRYING / PUBLISH_FAILED | current publication fence, retry budget |
| PUBLISH_PENDING / PUBLISH_RETRYING | COMPLETED | current fence + stored ACK receipt |
| PROCESSING_FAILED | PROCESS_RETRYING | authorized eligible retry, audited new budget |
| PUBLISH_FAILED | PUBLISH_RETRYING | authorized eligible requeue of same immutable event |

Terminal completion is not downstream consumption. Job cancellation not included in MVP; needs semantics for already-published events. Lease recovery must avoid stale owner writes, use bounded attempts and persist transitions. Idempotency uniqueness across concurrent requests: same scope/key and fingerprint returns existing job; mismatch conflict; pipeline revision changes do not silently reset scope or replay old work with new revision. Hash algorithm and retention window open PR03/04 decisions. Error on ambiguous commit result should encourage safe same-key retry. No 202 on failed/unknown unconfirmed durable commit.

## EW-DESIGN01 proposed state details (D-01, D-06)

Use the eight existing canonical states above; `PROCESSED` is a timeline milestone only. Processing lease expiry while PROCESSING can be reclaimed with incremented fence and attempt count (self-transition) if budget and deadline remain; otherwise recovery changes to PROCESSING_FAILED with reason. Publication has its own state (`PENDING`, `SENDING`, `RETRYING`, `FAILED`, `ACKED`); job is PUBLISH_PENDING/PUBLISH_RETRYING while relay sends; job COMPLETED iff corresponding publication ACKED and receipt committed in same transaction. SENDING can be reclaimed with new fence; exhausted/expired record becomes FAILED and job PUBLISH_FAILED. No separate externally visible durable PROCESSED state. COMPLETED is terminal; processing retry only for PROCESSING_FAILED with no result/outbox, eligible cause and retained input/snapshot; publication retry only for PUBLISH_FAILED with existing event. No job cancel/delete or replay with modified payload in MVP. Use a new job for corrected data. Attempt counters monotonic total plus current budget generation; operator retry increments generation, records actor/reason, resets only generation counters and deadline, never history/identity. Automatic attempts count each successful claim, not each library-internal network retry. All writes validate fence, owner, state and unexpired DB-time lease; renewal after expiry cannot revive ownership. See [persistence](../design/persistence.md) for transactions and [execution](../design/execution.md) for runtime behavior.

## Candidate state machine (diagram)
```mermaid
stateDiagram-v2
  [*] --> ACCEPTED: durable admit
  ACCEPTED --> PROCESSING: claim
  ACCEPTED --> PROCESSING_FAILED: deadline exhausted
  PROCESSING --> PROCESSING: expired claim recovered
  PROCESSING --> PROCESS_RETRYING: transient failure
  PROCESS_RETRYING --> PROCESSING: due retry claim
  PROCESSING --> PROCESSING_FAILED: permanent or exhausted
  PROCESS_RETRYING --> PROCESSING_FAILED: deadline exhausted
  PROCESSING_FAILED --> PROCESS_RETRYING: authorized requeue
  PROCESSING --> PUBLISH_PENDING: result + outbox atomic
  PUBLISH_PENDING --> PUBLISH_RETRYING: transient or ambiguous
  PUBLISH_RETRYING --> PUBLISH_RETRYING: retry or expired claim
  PUBLISH_PENDING --> PUBLISH_FAILED: permanent or exhausted
  PUBLISH_RETRYING --> PUBLISH_FAILED: permanent or exhausted
  PUBLISH_FAILED --> PUBLISH_RETRYING: authorized immutable requeue
  PUBLISH_PENDING --> COMPLETED: ACK + receipt committed
  PUBLISH_RETRYING --> COMPLETED: ACK + receipt committed
  COMPLETED --> [*]
```
A claim does not imply completion. A recovered, expired attempt cannot persist success even if its external call eventually returns. Recovery scans may terminalize expired deadlines in ACCEPTED (before first claim) or PROCESS_RETRYING and PUBLISH_PENDING/PUBLISH_RETRYING; add explicit allowed guards for these administrative transitions in PR02/04, not arbitrary transition setters.
