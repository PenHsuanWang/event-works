# Knowledge integrity and document lifecycle

One canonical home per fact. Product requirements R-xx live in vision, US/UC in story/scenario catalogs, cross-layer invariants in constitution, rationale in ADR, target contracts in docs/contracts, active transport in api/openapi.yaml, as-built source in implementation-status and component-index, run evidence in verification, future work in roadmap. Cross-reference IDs, do not clone text into vendor rule files. Historical logs/reports are not current instructions.

| Change type | Update in same PR |
|---|---|
| New/removed package or renamed symbol | component-index actual paths/symbols, code navigation, implementation status, verification map |
| State/HTTP/event/schema behavior | applicable semantic contract, active schema/OpenAPI if implemented, tests, ADR if decision changes, status |
| Product scope/requirement | vision/story/use case, roadmap and accepted ADR if boundary changes |
| Tooling/agent workflow | AGENTS or task router/skills, compatibility and doccheck, not duplicated wrappers |
| Qualification run | verification with exact commit/run, limitations; status only when justified |
| Human onboarding summary affected by product/architecture/API/config/status or governance change | Root README and CONTRIBUTING as appropriate; keep summaries aligned with canonical documents, distinguish target/current and avoid duplicate specifications |

Use status labels IMPLEMENTED/CONFIGURED/PLANNED/DEFERRED/BLOCKED for capability, and PASS/FAIL/NOT RUN/NOT VERIFIED for evidence. Do not conflate code existence with production qualification. Historical records immutable except corrections labeled; no auto-import of history. For proposals, explicitly state status; don't claim future endpoints in active OpenAPI.

Run `go run ./tools/doccheck` from root for required entry files, thin wrappers, local Markdown links (outside fenced blocks), component path existence for implemented/configured entries, references, unique IDs and size limits. Structural checks do not prove semantic equivalence or run agents. The repository-wide `go test ./...` invoked by the existing `make check` includes TestRepositoryKnowledge once this package is applied, so existing CI will exercise structural validation without workflow changes. A separate explicit CLI step is optional. Existing Makefile formatting checks cover cmd/internal only; run `gofmt -l tools/doccheck` for checker edits. For semantic drift, code review verifies actual symbols and test coverage; future symbol checks/manifest hash and token qualification are incremental, not mandatory new infrastructure on day one. No generated giant file manifest by default.

If a doc conflicts with actual behavior: record both, classify intended contract violation vs stale documentation, request owner decision if uncertain; fix minimal relevant boundary and test. Do not let agent memory or generated summaries override repository facts. Never rewrite accepted ADR history silently. Keep entry <=5 KiB and task router <=8 KiB; review excessive docs growth and remove duplication, not required semantics. Measure real agent usage as described in [context budget](../agent/context-budget.md).
