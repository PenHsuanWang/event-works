# EW-DOC03 — Human Developer Onboarding & README Enhancement

Status: review candidate. Base `366446d363e7f4c5c770a68548c464e1f0de4819`; branch `feature/ew-doc03-developer-onboarding`. Owner authorized docs, branch and PR, not merge/tag or repository settings changes.

## Objective
A new human engineer can understand product intent, supported and planned capabilities, architecture and module boundaries, run the current Foundation, locate code, plan processor/adapter extensions, collaborate and verify changes without reading the entire knowledge base. Maintain a separate human entry point from the existing agent entry point while sharing canonical requirements and design.

## Scope
Rewrite [README](../../../README.md) and [CONTRIBUTING](../../../CONTRIBUTING.md): product/use cases, feature matrix, three Mermaid views, reliability, technology, quick start/config/API/troubleshooting, actual/target package map, extension and SDD/QA/Git workflow, roadmap and navigation. Sync documentation alignment status (PR #4, EW-DOC02), master CI and verified ruleset, and human summary lifecycle. Preserve historical observations and unrelated decision gates. No Go code/tests, active API, dependencies, CI, Docker, deployment, agent entry rules or settings changes.

## Acceptance
- New-reader walkthrough from clone to expected health responses and shutdown; distinguish documented commands from execution evidence. No unsupported business API or live integration claim.
- Three complementary views: container/data relationships, import direction and durable flow; one executable, external Kafka, app PostgreSQL, correct ACK/202 semantics, no microservice implication.
- Feature/status and actual/target paths match source and roadmap; all proposed examples labeled. Extension steps respect ADR-009 and narrow ports.
- Human contribution steps include branch/ownership, acceptance IDs, tests, review, explicit CI exceptions, no unauthorized merge or destructive operation. Governance matches verified ruleset and no new paid features.
- Existing doccheck/basic CI, changed-file scope and links verified; independent review before merge. Record checks actually run and remaining limitations; do not promote Foundation qualification.

See [engineering workflow](../development.md), [knowledge integrity](../knowledge-integrity.md) and [verification ledger](../../verification.md).
