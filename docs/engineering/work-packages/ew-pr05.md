# EW-PR05 — Kafka Producer, Relay & End-to-End Activation

Status: implemented candidate on `feature/ew-pr05-kafka-outbox` (base `1987892eb2379bdb5bc178951dacb28183470bcf`; Decisions M–Q approved for PR05 development scope; default business activation OFF; candidate Docker container rebuild pending host Docker VM disk headroom). No permission to merge, tag, or deploy inferred from this packet.

## Preconditions
PR04 accepted; immutable outbox semantics; approved test Kafka; D-07/08 reviewed. Verify current git status and base; preserve local/ignored files. Read root AGENTS and task router; record blockers before changing code.

## Requirement and context
R-01/03/05/06; C-03/04/05/06; ADR-006/008. Read [event](../../contracts/event.md), [Kafka](../../design/kafka-integration.md), [persistence](../../design/persistence.md), [execution](../../design/execution.md), [HTTP](../../contracts/http-api.md). only the relevant sections; consult actual component index/symbols. [QA plan](../../design/qualification.md).

## Implementation scope
Implement franz-go producer port, bounded relay and T6–T9 publication side, ACK/failure mapping, immutable event retry, audited publication requeue service, lifecycle coordination. Integrate actual auth+DB+worker+relay composition and expose POST/GET minimal job only in explicit approved business profile (default false). Update active OpenAPI to implemented behavior only. No broker admin, consumer runtime or Kafka provisioning in prod.

## Expected touchpoints
internal/adapter/outbound/kafka, internal/application/publication, bootstrap/config, active API for implemented routes, integration/E2E tests. Paths proposed, create only necessary packages. No unrelated refactor or broad dependency change. Keep domain independent of adapters. Use typed errors, bounded timeouts, tests first for boundaries.

## Acceptance and handoff
Q-05A–D real PG and Kafka, ACK/SQL crash window, no new ID/no processor rerun; make check/race/doccheck; record receipt and consumer test evidence. Report actual version, commands, pass/fail/skip and evidence; update actual paths/status/contracts/index and verification ledger. Use [delivery report](../templates/delivery-report.md). Do not mark functionality complete on mocks or design files. Revert only scoped changes if needed, preserve durable records for integration tests.

## Open environment decisions
Broker protocol/security/ACL/topic limits, version, dedupe/order agreement and external environment smoke permission. No production topic writes by default.
