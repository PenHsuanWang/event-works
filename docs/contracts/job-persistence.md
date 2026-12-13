# Job state, idempotency and persistence

Status: proposed target; no database currently. PostgreSQL app-owned schema, pgx candidate; sqlc/Goose subject to PR04 review. No access to external systems' internal DBs.

## Conceptual entities
| Entity | Key facts |
|---|---|
| Job | job_id, principal, pipeline revision, request fingerprint, input ref/data, status, attempts, lease owner/fence/expiry, deadline, timestamps, sanitized failure |
| Idempotency | unique principal + pipeline identity + key, fingerprint, job_id; atomic with job, retention policy |
| ProcessingResult | immutable result per completed processing attempt committed by current fence, schema/processor revision |
| Outbox/Publication | stable event_id, job_id, bytes/key/topic/headers, delivery attempts, next attempt, lease/fence, status, receipt |
| JobEvent/Audit | append-only transition/control history with actor, reason, time, correlation; payload not duplicated unnecessarily |

Tables may combine concepts where justified; no DDL prematurely. Enforce uniqueness at DB, foreign keys, explicit transactions and indexes for claim/list queries. Data retention must preserve key/event identity for documented replay window; do not delete active work. Audit/metadata may outlive restricted payloads according to policy.

## State semantics
Proposed canonical aggregate states: `ACCEPTED`, `PROCESSING`, `PROCESS_RETRYING`, `PROCESSING_FAILED`, `PUBLISH_PENDING`, `PUBLISH_RETRYING`, `PUBLISH_FAILED`, `COMPLETED`. `PROCESSED` is a milestone/timeline event, not a separate externally observable durable state if result/outbox commit is atomic. Earlier design used PROCESSED as a stage; PR02/04 settle exact enum before freezing API. Never model a state that falsely implies publish without outbox.

| From | To | Guard |
|---|---|---|
| ACCEPTED / PROCESS_RETRYING | PROCESSING | valid claim, budget/deadline |
| PROCESSING | PROCESS_RETRYING / PROCESSING_FAILED | current fence, classified failure/expiry and budget |
| PROCESSING | PUBLISH_PENDING | one fenced transaction persists result + outbox |
| PUBLISH_PENDING / PUBLISH_RETRYING | PUBLISH_RETRYING / PUBLISH_FAILED | current publication fence, retry budget |
| PUBLISH_PENDING / PUBLISH_RETRYING | COMPLETED | current fence + stored ACK receipt |
| PROCESSING_FAILED | PROCESS_RETRYING | authorized eligible retry, audited new budget |
| PUBLISH_FAILED | PUBLISH_RETRYING | authorized eligible requeue of same immutable event |

Terminal completion is not downstream consumption. Job cancellation not included in MVP; needs semantics for already-published events. Lease recovery must avoid stale owner writes, use bounded attempts and persist transitions. Idempotency uniqueness across concurrent requests: same scope/key and fingerprint returns existing job; mismatch conflict; pipeline revision changes do not silently reset scope or replay old work with new revision. Hash algorithm and retention window open PR03/04 decisions. Error on ambiguous commit result should encourage safe same-key retry. No 202 on failed/unknown unconfirmed durable commit.
