# EW-DOC02 — Modular Hexagonal Architecture Alignment & SDD Conformance

Status: merged PR #4 at 366446d; basic PR/master CI passed. Planned architecture tests and remaining design/qualification gates are not promoted. Base `944385a5ea4f0beda807ce66741bcc6f3a17367f`; branch `feature/ew-doc02-architecture-alignment`. Owner authorized documentation implementation, branch and PR, not merge or tag. ADR-009 records the selected architecture; other decisions remain gated.

Objective: independently developed/tested ingress, processors and egress within one modular monolith with hexagonal boundaries. Preserve one Go module, shared executable/release, REST ingress, external Kafka, PostgreSQL durability, atomic outbox and activation gates.

Scope: HLD/LLD, ADR/constitution, module/processor extension, deployment evolution, Q-ARCH design, PR02 and engineering/agent navigation, documentation status/evidence. No runtime code, test implementation, active OpenAPI, dependencies, Docker, CI or deployment changes; no speculative packages. See [dependency policy](../../architecture/component-design.md), [module specification](../../design/modules.md), [ADR-009](../../adr/0009-modular-hexagonal-architecture.md) and [qualification](../../design/qualification.md).

Acceptance: changed paths docs/ and AGENTS.md only; valid links/index, no implemented-status promotion or unrelated decisions accepted, explicit import policy and test-to-requirement mapping. Existing doccheck/basic CI; record NOT RUN if local execution unavailable. Independent review before merge. PR02 implements relevant conformance tests after Foundation gate/exception and reviewed decision gates.
