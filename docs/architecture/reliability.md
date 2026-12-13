# Reliability, concurrency and recovery (LLD)

Status: proposed target. See [job contract](../contracts/job-persistence.md) and [event contract](../contracts/event.md). No DB/Kafka code exists at foundation.

## Execution sequence
```mermaid
sequenceDiagram
  participant C as Client
  participant A as HTTP/use case
  participant D as PostgreSQL
  participant W as Worker
  participant R as Relay
  participant K as Kafka
  C->>A: POST job + idempotency key
  A->>D: Atomic admission and key
  D-->>A: committed job
  A-->>C: 202 + job ID
  W->>D: claim with lease/fence
  W->>W: run pinned processor
  W->>D: fenced transaction: result + outbox
  R->>D: claim outbox with fence
  R->>K: immutable event
  K-->>R: ACK receipt
  R->>D: fenced receipt + completed state
```

- Use database time for leases, bounded claim batch, deterministic claim order and compare-and-swap/fence on every result/receipt update. Expired worker cannot commit. Multiple replicas may execute a processor more than once; require side-effect-free deterministic processors in MVP. Do not assume exactly-once execution. Processing retry counts and deadline persisted; use separate relay budget.
- Atomic processing commit includes result, event envelope bytes, topic/key/revision, outbox and phase update. Never write result then publish in the same non-atomic HTTP handler. No Kafka I/O while holding DB transaction/lock.
- Relay may use producer idempotence and acks=all; ACK success followed by database crash leaves possible duplicates even with idempotent producer. Stable event_id reused across retries; downstream idempotency contract. Kafka key determines partition affinity, not global ordering; concurrent jobs/retries may reorder; strict per-key ordering not promised.
- Distinguish retryable transient network/broker/DB errors from invalid payload, schema, credentials/ACL/config or permanent rule errors. Explicit budget, capped exponential backoff with jitter, timeout per attempt; never retry forever. Operator requeue audit retains original immutable event and resets a separate authorized retry budget, not prior attempt history.
- Admission uses durable backlog/capacity and rate limits; return retryable error before accepting if DB unavailable or capacity exceeded. Kafka outage alone can permit admission while capacity remains. No silent drop or unbounded goroutine/memory queue.
- On shutdown stop intake/claims, set not-ready, drain to bounded deadline, cancel external calls and leave recoverable records. Never mark unfinished work complete. DB and producer close after workers stop. Configure K8s grace period above internal drain time; do not use process restart to heal broker outages.

## Fault matrix
| Failure | Expected outcome | Required test |
|---|---|---|
| DB commit fails | No 202; no partial admission | rollback / disconnect |
| Crash after admission | Same job reclaimable | process kill/restart |
| Worker lease lost | stale commit rejected | two workers with fence |
| Crash during result/outbox transaction | both absent or both committed | rollback/injection |
| Kafka timeout / outage | pending or visible exhausted; no false complete | real test broker outage |
| ACK before SQL commit crash | retry same event_id, possible duplicate | fault injection at window |
| Invalid destination/ACL | visible terminal or bounded failure; no admin attempt | ACL denied |
| Shutdown with active work | recoverable state; bounded exit | live signal/active request |

Open decisions: exact lease duration, concurrency, backlog limits, retry budget and ordering policy. Establish SLOs after real workload data; synthetic initial settings are not production sizing.

EW-DESIGN01 candidate detail: [execution](../design/execution.md), [persistence](../design/persistence.md), [configuration](../design/configuration.md). Those documents specify recommended bounds and atomic protocols; not measured SLO or accepted implementation. PR04/05 split is proposed in ADR-006.
