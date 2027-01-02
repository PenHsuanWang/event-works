# EventWorks documentation index

EW-DOC01, EW-DESIGN01 and EW-DOC02 merged; EW-DOC03 human developer onboarding candidate, 2026-12-14. English is the canonical engineering language to avoid maintaining duplicated translations. Human developers start at [README](../README.md) and [CONTRIBUTING](../CONTRIBUTING.md); coding agents start at [AGENTS.md](../AGENTS.md) and [task router](agent/task-router.md). This catalog is navigation only.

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
| Operations UI | [Operations UX](product/operations-ui.md), [UI hosting](operations/operations-ui-hosting.md) | EW-PR08 implemented (`web/`); hosted CI pending |
| Observability/deployment | [Operations](operations/runtime.md), [Deployment runbook](operations/deployment-runbook.md), [Backup/restore](operations/backup-restore.md) | PR07-A runbooks and initial commands |
| Current code truth | [Implementation status](implementation-status.md) | source snapshot |
| Decisions | [ADR index](adr/README.md) | selected vs proposed |
| Delivery sequence | [Roadmap](roadmap.md) | work packages / gates |
| First package | [EW-PR01](ew-pr01.md) | qualification pending |
| Documentation package | [EW-DOC01](engineering/work-packages/ew-doc01.md) | merged PR #2; basic CI passed |
| Next package | [EW-PR02](engineering/work-packages/ew-pr02.md) | proposed, not started |
| Development workflow | [Engineering guide](engineering/development.md), [CI & qualification](engineering/ci-qualification.md) | process & CI gates |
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

## Detailed software design (EW-DESIGN01)
[Design index](design/README.md) links module implementation specifications, transaction protocols, execution, Kafka integration, configuration/bounds, operations, deployment, QA, review-only OpenAPI/schema fixtures and decision gates. [Roadmap](roadmap.md) links individual coding packets PR02–08. Read only the relevant section(s), not the entire design by default. PR #3 merged the EW-DESIGN01 documents; candidate ADRs 006–008 still require review; active source and contracts remain Foundation. EW-DOC01 was merged as PR #2, basic CI passed; earlier proposed labels above describe the original design package, not remote status.

Review work package: [EW-DESIGN01](engineering/work-packages/ew-design01.md).

## Architecture alignment (EW-DOC02)
[ADR-009](adr/0009-modular-hexagonal-architecture.md) records the owner-selected architecture; [dependency policy](architecture/component-design.md), [extension rules](design/modules.md) and [qualification](design/qualification.md) define planned conformance. [EW-DOC02 work package](engineering/work-packages/ew-doc02.md) merged as PR #4; basic CI passed. No source capability changes.

## Human developer onboarding (EW-DOC03)
[EW-DOC03](engineering/work-packages/ew-doc03.md) consolidates human-facing product overview, architecture, quick start, feature status and collaboration guidance in the root README and CONTRIBUTING. Design/contract authority remains here; source capability is unchanged.
