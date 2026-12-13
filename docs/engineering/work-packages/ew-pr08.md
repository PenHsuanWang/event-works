# EW-PR08 — Operations Portal (Deferred)

Status: planned candidate, not implemented. Use latest intended master only after prerequisites/owner decisions. Branch `feature/ew-pr08-operations-ui`. No permission to push, merge, tag or deploy inferred from this packet.

## Preconditions
Separate owner approval; PR06 query/control contracts and backend evidence. Verify current git status and base; preserve local/ignored files. Read root AGENTS and task router; record blockers before changing code.

## Requirement and context
R-10/11; C-01/06. Read [UI vision](../../product/operations-ui.md), [operations](../../design/operations.md), [HTTP](../../contracts/http-api.md). only the relevant sections; consult actual component index/symbols. [QA plan](../../design/qualification.md).

## Implementation scope
Design React/TS/Vite frontend after approval, choose hosting (same-origin embed or static deployment); read-only first, query cache and bounded polling, authorized actions and confirmation, route/accessibility/error states. No direct DB/Kafka or new backend semantics without ADR.

## Expected touchpoints
web or separate repo after decision; API contract integration, frontend tests; no changes now. Paths proposed, create only necessary packages. No unrelated refactor or broad dependency change. Keep domain independent of adapters. Use typed errors, bounded timeouts, tests first for boundaries.

## Acceptance and handoff
Q-08A plus API compatibility, auth/permissions, accessibility, smoke real backend. Report actual version, commands, pass/fail/skip and evidence; update actual paths/status/contracts/index and verification ledger. Use [delivery report](../templates/delivery-report.md). Do not mark functionality complete on mocks or design files. Revert only scoped changes if needed, preserve durable records for integration tests.

## Open environment decisions
UI hosting, identity flow, design system, polling SLA and separate scope approval.
