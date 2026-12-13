# Architecture decision register

Decisions record rationale and consequences. Accepted scope is distinct from proposed implementation details; no document silently promotes a proposal. Add new ADRs instead of rewriting historical decisions; mark superseded IDs with replacement.

| ADR | Status | Decision |
|---|---|---|
| [0001](0001-foundation.md) | existing; Go/general boundary selected, foundation design proposed at kickoff | single module, stdlib, explicit bootstrap |
| [0002](0002-generic-boundary.md) | selected by owner; consolidation | REST ingress, processing, external Kafka egress; no specific enterprise dependencies |
| [0003](0003-durable-delivery.md) | proposed | PostgreSQL jobs, outbox, at-least-once, fenced claims |
| [0004](0004-processor-extension.md) | proposed | compiled processors and pinned pipeline revision, no workflow engine |
| [0005](0005-agent-knowledge.md) | proposed EW-DOC01 | canonical docs, thin agent entry files, indexed progressive disclosure |

Template: title, date, status (proposed/accepted/rejected/superseded), context, options, decision, consequences, affected contract/requirement IDs, evidence and unresolved questions. Acceptance must be recorded by owner/review, not inferred from generation.

## EW-DESIGN01 proposed decisions
| ADR | Status | Decision |
|---|---|---|
| [0006](0006-implementation-sequencing.md) | proposed | safe incremental activation, minimal outbox PR04 |
| [0007](0007-contract-profile.md) | proposed | strict JSON, exact-body fingerprint |
| [0008](0008-runtime-persistence.md) | proposed | DB polling/fencing, immutable publication |

## Owner-selected architecture alignment
| ADR | Status | Decision |
|---|---|---|
| [0009](0009-modular-hexagonal-architecture.md) | owner-selected direction; recording under review | modular monolith, hexagonal boundaries, independent module development, shared initial runtime |

ADR-009 does not promote ADR-003/004/005/006/007/008 or their detailed parameters.
