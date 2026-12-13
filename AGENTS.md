# EventWorks — shared coding-agent instructions

EventWorks (`github.com/PenHsuanWang/event-works`) is a domain-agnostic Go backend: REST JSON in → one registered processor → Kafka event out. Kafka is externally managed. `master` is the default branch. Foundation implements HTTP health only; do not confuse target design with code. The owner has selected Go, the generic boundary and modular monolith with hexagonal architecture (ADR-009), not every proposed contract.

## Start here (progressive disclosure)
1. Inspect `git status --short --branch`, `git rev-parse HEAD`, intended base, and `go.mod`. Preserve local changes; do not fetch/switch/reset blindly.
2. Read `docs/agent/task-router.md`; select the task row. Read `docs/implementation-status.md` and the active work package only as needed. `docs/README.md` is the complete directory, not a reading assignment.
3. Use `docs/agent/component-index.json` and `docs/agent/code-navigation.md` to find relevant existing code/tests; confirm symbols at the checkout. Read only applicable contract/ADR sections. Expand context for correctness, safety or unresolved dependencies; never recursively ingest all docs/logs by default.
4. State task scope, requirements/contract IDs, affected paths, expected checks and blockers before substantial changes. Search/reuse before creating abstractions. One bounded objective per branch.

## Non-negotiable rules
- Follow `docs/constitution.md`. Domain never imports concrete infrastructure; application owns narrow consumer-side ports; bootstrap wires adapters. Concrete processors and adapters must not import sibling implementations; follow the [dependency policy](docs/architecture/component-design.md). Keep one initial executable/deployment, single Go module and stdlib-first; justify dependencies, commit go.sum if generated. No empty packages or fake success paths.
- No ML/factory/enterprise SDKs, Kafka administration, untrusted topic selection, arbitrary scripts, or dynamic plugins. Do not add external HTTP enrichment without approved scope.
- No 202 before durable admission; stable event identity; atomic result/outbox; fenced claims; publish retry never reruns processor. Do not claim end-to-end exactly-once. These are target invariants, not current capabilities.
- Bound timeouts, concurrency, payloads, backlog, retries and log volume. Protect credentials/payloads; public repo uses synthetic fixtures only. Do not read/write outside worktree except approved tooling outputs. Never delete local/ignored files, reset user changes, force-push, change visibility, merge or tag without explicit authorization.
- Run `make check` for code changes; race/integration tests as appropriate; doccheck for documentation changes. Do not invent evidence or silently bypass CI. Record commands, results/skips, toolchain, branch/HEAD, working tree, risks and next step. Update impacted docs/contracts/index only when behavior or decisions change.

## Source of truth
The constitution and accepted ADRs govern intended behavior; active OpenAPI/schema and tests/code describe observed implementation. Proposed contracts are not implemented endpoints. If they disagree, report drift with exact evidence and seek a scoped decision; do not silently pick one. Work package authorizes scope, not overriding invariants. Vendor memory/skill files do not supersede these rules. Keep this file under 5 KiB; no whole-doc imports.
