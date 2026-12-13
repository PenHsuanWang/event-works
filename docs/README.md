# EventWorks documentation index

Baseline EW-DOC01, 2026-12-14. English is the canonical engineering language to avoid maintaining duplicated translations. Start at [AGENTS.md](../AGENTS.md) and [task router](agent/task-router.md) for coding; read this catalog for navigation only.

| Knowledge | Canonical document | Status/role |
|---|---|---|
| Engineering boundaries | [Constitution](constitution.md) | binding scope and invariants |
| Product goals and requirements | [Vision](product/vision.md) | selected direction; detailed requirements proposed |
| Actors and acceptance | [User stories](product/user-stories.md) | target backlog, not delivered |
| Runtime scenarios | [Use cases](product/use-cases.md) | target sequences |
| High-level architecture | [Architecture](architecture.md) | target with as-built link |
| Module design | [Component design](architecture/component-design.md) | target LLD |
| Recovery, concurrency | [Reliability](architecture/reliability.md) | target LLD |
| Security model | [Security](architecture/security.md) | target controls |
| Public API | [HTTP contract](contracts/http-api.md), [active OpenAPI](../api/openapi.yaml) | proposed jobs API vs actual health API |
| Data processing | [Processor and pipeline](contracts/processor-pipeline.md) | proposed contract |
| Event format/delivery | [Event contract](contracts/event.md) | proposed contract |
| Jobs and database | [Job and persistence](contracts/job-persistence.md) | proposed contract |
| Operations UI | [Operations UX](product/operations-ui.md) | deferred design |
| Observability/deployment | [Operations](operations/runtime.md) | target and initial run commands |
| Current code truth | [Implementation status](implementation-status.md) | source snapshot |
| Decisions | [ADR index](adr/README.md) | selected vs proposed |
| Delivery sequence | [Roadmap](roadmap.md) | work packages / gates |
| First package | [EW-PR01](ew-pr01.md) | qualification pending |
| Documentation package | [EW-DOC01](engineering/work-packages/ew-doc01.md) | proposed, review before merge |
| Next package | [EW-PR02](engineering/work-packages/ew-pr02.md) | proposed, not started |
| Development workflow | [Engineering guide](engineering/development.md) | process |
| Verification | [Evidence](verification.md), [Verification map](agent/verification-map.md) | actual vs planned |
| GitHub | [Setup](github-setup.md) | checklist |
| Agent task routing | [Task router](agent/task-router.md) | read on demand |
| Code locator | [Code navigation](agent/code-navigation.md), [Component index](agent/component-index.json) | actual paths / proposed paths separate |
| Tool integration | [Compatibility](agent/compatibility.md) | reference and smoke plan |
| Context management | [Context budget](agent/context-budget.md) | policy + evaluation |
| Knowledge maintenance | [Integrity](engineering/knowledge-integrity.md) | ownership/checks |
| Agent handoff | [Task packet](engineering/templates/task-packet.md), [Delivery report](engineering/templates/delivery-report.md) | reusable templates |
| Shared skills | [Skill catalog](agent/skills.md) | portable procedures |

Authority: constitution/accepted ADR for intent; active contracts and current source/tests for behavior; evidence tied to commit/environment; work packages define authorized changes. Unresolved mismatch is drift, not a license to rewrite. Target documents never assert that future capabilities exist. For historical initial scaffold report see [foundation evidence history](history/foundation-pre-push.md).
