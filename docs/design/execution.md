# Worker, relay and lifecycle design

Status: PR04 processing-side worker pool, lease renewal, reaper, and T1–T5/T9 orchestration accepted (Decision J) and implemented in `internal/application/execution` on `feature/ew-pr04-durable-runtime` (isolated composition; production worker activation and PR05 publication relay T6–T8 remain disabled/deferred). State enum lives in [job contract](../contracts/job-persistence.md); SQL atomic operations in [persistence](persistence.md). No separate message queue required inside EventWorks; PostgreSQL durable polling is used. Pinned pipeline revision lookup runs under the store's bounded operation timeout prior to starting the attempt timer; `AttemptTimeout` (bounded by `min(AttemptTimeout, remainingDBDeadline)`) governs input construction, processor execution, output schema/key validation, canonical event construction, pre-T4 checks, and the T4 commit attempt. Claim and renewal leases are capped by `processing_deadline`; renewal goroutines are strictly joined before slot release; arbitrary Go processors cannot be forcibly terminated, so noncooperative processors occupy their slot until returning rather than leaking abandoned goroutines.

## Execution algorithm
```
worker loop (N fixed slots):
  when running and a slot is free, claim <= free slots in short T2
  if no jobs, wait with bounded jitter / service cancellation
  for each claim in its slot:
    start attempt context with timeout bounded by persisted job deadline
    renew current lease on bounded cadence; cancel on lost lease
    resolve pinned snapshot, call processor synchronously in slot
    validate output and key; construct immutable event
    on success T4; on classified error T5; stale claim => no write
    release slot after processor actually returns; do not abandon goroutine
```
Retry only classified transient errors (DB outage, temporary resource failure, timeout with cooperative processor); permanent input/processor/schema/config failures visible immediately. Panic recovery at worker boundary may record sanitized permanent processor fault and alert; no automatic panic retry loop, no stack/payload in public output. Deadline/attempt exhaustion processed by reaper even if no worker claims; reaper must respect fences. Fixed worker count and bounded batch; no goroutine per incoming job. Context cancellation after HTTP response does not cancel accepted job. Database outage backs off claims, readiness false if cannot durably admit; do not fabricate completion. Processor execution can repeat after crash; side-effect-free contract required.

Relay independent fixed slots use T6→Publish→T7/T8. Claim only when capacity available; delivery timeout bounded by remaining lease/deadline with renewal. Client-internal retries within one application attempt; relay retries persisted on each claim. A publish may still reach broker after lease expiry, shutdown or client timeout; stale receipt rejected, duplicates possible. Fence protects SQL, not Kafka. Do not guarantee strict event order across workers/replicas or retries. A new pipeline revision never modifies already persisted record.

## Retry/backpressure
Candidate dev profile in [configuration](configuration.md). Capped exponential jitter (`min(cap, base * 2^(attempt-1))`, saturating calculation then full jitter 0..cap); injectable randomness and clock for tests. Persist next_at DB time + delay. Do not retry permanently invalid schema/auth/topic config indefinitely; ACL/credentials faults visible and operator controlled. After generation budget exhaustion, mark terminal phase, alert, keep data for authorized requeue if eligible. Retain history of attempts; no automatic reset. Global outstanding capacity counts active jobs (ACCEPTED through publication, excludes terminal states) and stored bytes separately; transactional admission guard under concurrent replicas. At capacity return 429 for capacity policy, 503 for durable dependency/storage unavailable; same-key read may succeed if DB and auth available. No unbounded in-memory queue. Kafka outage: ready remains true only while admission gate enabled, DB/schema ready and capacity policy permits; not ready if full sustained/unavailable (define probe thresholds PR06). Liveness independent of Kafka/DB transient failures.

## Lifecycle & fault boundaries
Service-level cancellation stops intake/claims first, tracks active work with join/wait group; keep bounded drain context separate from immediate signal cancellation. Shutdown budget includes HTTP, workers, relay, pool close and logs. On grace timeout cancel contexts and leave uncommitted work recoverable; process exit is final fallback for noncooperative code. Do not mark success for cancelled work. Tests: kill after admission, after claim, before/after T4, after publish before T7, during T7, on stale fence; all outcomes traceable to durable state. Crash injection in isolated fixtures only. For actual release see [qualification](qualification.md).
