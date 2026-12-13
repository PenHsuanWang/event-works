# ADR-003 — Durable jobs and transactional outbox
Date: 2026-12-14. Status: proposed; detailed implementation pending PR04/05.

Context: asynchronous HTTP admission and an operations history require durable state. DB and Kafka do not share one atomic transaction.

Options: direct synchronous producer (simple but weak history/crash recovery), in-memory queue (not durable), application PostgreSQL + outbox. Proposal: commit job before 202, claim with lease/fence, commit result + immutable event/outbox atomically, separate relay and ACK receipt. At-least-once within retry/recovery policy, stable ID and consumer dedupe. No end-to-end exactly-once promise. See [reliability](../architecture/reliability.md).

Consequences: extra storage, migration, retention and operational work; independent failure recovery; duplicate window explicitly tested. Confirm actual PG availability, SLA, retry/lease defaults and broker policy before implementation. R-03–06/R-11; C-04/05.
