# EW-PR07 — Deployment & Production Qualification

Status: planned candidate, not implemented. Use latest intended master only after prerequisites/owner decisions. Branch `test/ew-pr07-production-qualification`. No permission to push, merge, tag or deploy inferred from this packet.

## Preconditions
PR05/06 accepted; owner approves test environment and retention/SLO review. Verify current git status and base; preserve local/ignored files. Read root AGENTS and task router; record blockers before changing code.

## Requirement and context
R-08/09/11; C-06/07/09. Read [deployment](../../design/deployment.md), [QA](../../design/qualification.md), [configuration](../../design/configuration.md), [runtime](../../operations/runtime.md). only the relevant sections; consult actual component index/symbols. [QA plan](../../design/qualification.md).

## Implementation scope
Complete Docker and app-only Kubernetes artifacts, migration job, security/network/probes, immutable dependency/image references, rollback and runbooks. Run actual VM/K8s, failure/restore/restart/load/soak capacity tests. Qualify single replica first; additional replicas only with evidence. Record unresolved environment limitations, no infrastructure admin.

## Expected touchpoints
deploy/kubernetes, Docker/Compose, tests/integration/e2e/performance, operations docs and CI only with justified scope. Paths proposed, create only necessary packages. No unrelated refactor or broad dependency change. Keep domain independent of adapters. Use typed errors, bounded timeouts, tests first for boundaries.

## Acceptance and handoff
Q-F01/Q-07A–C plus rerun required previous gates; approved SLO, retention, backup/restore, TLS/ACL/security, evidence and go/no-go. Report actual version, commands, pass/fail/skip and evidence; update actual paths/status/contracts/index and verification ledger. Use [delivery report](../templates/delivery-report.md). Do not mark functionality complete on mocks or design files. Revert only scoped changes if needed, preserve durable records for integration tests.

## Open environment decisions
Real infrastructure approvals, CPU/memory limits, RTO/RPO, topic/DB/identity policy. Never tag or deploy prod without authorization.
