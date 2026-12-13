# EW-PR06 — Operations API & Observability

Status: planned candidate, not implemented. Use latest intended master only after prerequisites/owner decisions. Branch `feature/ew-pr06-operations`. No permission to push, merge, tag or deploy inferred from this packet.

## Preconditions
PR05 accepted; review D-10 and metric/health policy. Verify current git status and base; preserve local/ignored files. Read root AGENTS and task router; record blockers before changing code.

## Requirement and context
R-07/08/11; C-06/07. Read [operations](../../design/operations.md), [HTTP](../../contracts/http-api.md), [security](../../architecture/security.md), [runtime](../../operations/runtime.md). only the relevant sections; consult actual component index/symbols. [QA plan](../../design/qualification.md).

## Implementation scope
Implement scoped query projections/pagination, payload retention status, timeline, pipeline/publication/overview/runtime endpoints, phase-specific audited retry controls; instrument logs, metrics, trace linkage, bounded dependencies/probes; private diagnostics. Active OpenAPI reflects only implemented endpoints. No UI.

## Expected touchpoints
internal/application, postgres read/control adapter, HTTP, observability, bootstrap/config, API; test query authorization and metrics. Paths proposed, create only necessary packages. No unrelated refactor or broad dependency change. Keep domain independent of adapters. Use typed errors, bounded timeouts, tests first for boundaries.

## Acceptance and handoff
Q-06A/B; contract/auth/redaction/cardinality and telemetry failure tests; make check/race/doccheck, actual integration evidence. Report actual version, commands, pass/fail/skip and evidence; update actual paths/status/contracts/index and verification ledger. Use [delivery report](../templates/delivery-report.md). Do not mark functionality complete on mocks or design files. Revert only scoped changes if needed, preserve durable records for integration tests.

## Open environment decisions
Actual authorization claims, scrape/collector endpoint, alert/SLO and payload policy.
