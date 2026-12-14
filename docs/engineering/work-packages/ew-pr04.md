# EW-PR04 — Durable Job Runtime & Atomic Outbox Storage

Status: implemented candidate on `feature/ew-pr04-durable-runtime` (base `468765600d78b201a5f1255ce44cd0810fd6e51c`, PR04 Decisions H–L approved for PR04 scope; real PostgreSQL 16.13 Q-04A–E PASS; live business routes/workers OFF until PR05). No permission to merge, tag or deploy inferred from this packet.

## Preconditions
PR03 accepted; D-01/05/06/09/11/12 reviewed; approved isolated PG available. Verify current git status and base; preserve local/ignored files. Read root AGENTS and task router; record blockers before changing code.

## Requirement and context
R-03/04/05/06/07/11; C-04/05/06; ADR-006/008. Read [job](../../contracts/job-persistence.md), [persistence](../../design/persistence.md), [execution](../../design/execution.md), [configuration](../../design/configuration.md). only the relevant sections; consult actual component index/symbols. [QA plan](../../design/qualification.md).

## Implementation scope
Implement reviewed migrations, app-owned PG adapter, immutable snapshot, T1–T5/T9 processing side, durable capacity/reservation, fenced claims/renew/reaper, bounded worker and atomic result/outbox insertion. Test minimal query/processing retry with isolated composition. Preserve exact input and outbox bytes; no producer. Keep business route/worker off in default server until PR05. No live 202 without full activation.

## Expected touchpoints
internal/adapter/outbound/postgres, internal/application/execution, migrations, config/bootstrap, integration tests; go.mod/go.sum and Docker dependency copies if needed. Paths proposed, create only necessary packages. No unrelated refactor or broad dependency change. Keep domain independent of adapters. Use typed errors, bounded timeouts, tests first for boundaries.

## Acceptance and handoff
Q-04A–E against real PostgreSQL, transaction/claim/concurrency and restart tests; make check/race/doccheck; no production routes; migration version check. Report actual version, commands, pass/fail/skip and evidence; update actual paths/status/contracts/index and verification ledger. Use [delivery report](../templates/delivery-report.md). Do not mark functionality complete on mocks or design files. Revert only scoped changes if needed, preserve durable records for integration tests.

## Open environment decisions
Actual DB version/role, logical/physical quotas, lease/deadline profile, retention and migration tool; no fake real qualification.
