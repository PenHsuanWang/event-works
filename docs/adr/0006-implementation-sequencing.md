# ADR-006 — Safe incremental activation

Date: 2026-12-14. Status: PR04 subset accepted (Decision I — atomic T1 admission and T4 result/outbox storage with real PostgreSQL, business routes and workers remaining disabled in production); PR05 Kafka relay and explicit business activation remain proposed/gated. R-01/03/04/05, C-04/05.

Context: previous roadmap placed durable jobs in PR04, atomic result/outbox in PR05. A worker that processes before atomic event persistence creates a loss window. Exposing successful admission too early would falsely imply reliable event delivery.

Decision candidate: PR03 validates isolated handler/contracts only. PR04 introduces minimum outbox table and atomic result+outbox operation with real PostgreSQL, but keeps business admission/worker activation out of public runtime (test composition only). PR05 implements relay and Kafka, verifies complete path, then provides explicitly enabled business profile with default off. PR06 adds richer operations/telemetry. PR07 governs production activation. Earlier PR04 minimal GET can be tested in isolation; publish active business paths only once feature is safe in PR05. No accepted job is silently discarded between phases. Alternative: merge PR04/05 as one larger PR; rejected as candidate due to review/qualification size. No premature fake producer or in-memory durable fallback.

Consequence: PR04 scope slightly expands storage, PR05 focuses delivery. Public APIs delayed one PR; isolated tests enable parallel contract review. Roadmap/PR packets must match. No runtime change in this docs PR. Owner can revise sequencing via ADR before implementation.
