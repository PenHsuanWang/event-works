# Contributing to EventWorks

This guide is for human contributors; coding agents also follow [AGENTS.md](AGENTS.md). Start with the [README](README.md), then read the applicable [work package](docs/roadmap.md), [constitution](docs/constitution.md), [component design](docs/architecture/component-design.md) and relevant contracts. Do not treat proposed interfaces or paths as implemented.

## Before starting
- Confirm approved scope, requirement/contract IDs, exact base SHA, non-goals, expected files, acceptance checks and blockers. Inspect git status and preserve local changes. Use exact Go version from .go-version.
- One bounded work package per branch/PR, from current intended master. Branch examples: feature/ew-pr02-domain, fix/..., docs/..., test/.... Do not commit directly to master.
- For concurrent work, agree on owned paths and shared contract versions. Assign an integration owner for go.mod, OpenAPI, migrations, registry/bootstrap, shared configuration and documentation indexes. Review cross-boundary changes before implementing; never overwrite another contributor's changes.

## Implementation rules
- One modular monolith, one Go module, hexagonal dependencies; domain is pure, application owns narrow ports, bootstrap wires concrete implementations. Processors and adapters must not import siblings; no inbound/outbound coupling. Follow the [import policy](docs/architecture/component-design.md) and [extension rules](docs/design/modules.md).
- Small cohesive packages, constructor injection, context-first, explicit errors/errors.Is/As, bounded concurrency/timeouts, no speculative framework. Colocate table-driven and negative-path tests; prefer deterministic fakes and injected time over arbitrary sleeps.
- Keep idempotency, durable commit, result/outbox atomicity and publication receipts intact. No stub success or exactly-once claim. Real integration is distinct from mocks.
- No secrets, real payloads or employer IP in public source, fixtures, screenshots or logs. Use least privilege; no destructive reset/clean, force push, unauthorized visibility change, paid service or deployment.

## Before opening a PR
1. Run focused tests, then `make check`, relevant `make race`/integration checks and `go run ./tools/doccheck` for documentation changes. If editing doccheck, also run `gofmt -l tools/doccheck`. Follow [verification map](docs/agent/verification-map.md) and [QA design](docs/design/qualification.md).
2. Review `git diff --check`, actual diff and status; stage only intended files; use Conventional Commit-style messages (feat/fix/test/docs/chore). Do not delete ignored files or use git clean -fdx.
3. Update changed contracts, active OpenAPI only for implemented routes, implementation status, index/navigation, README summary and relevant acceptance IDs. Do not duplicate canonical design. See [knowledge integrity](docs/engineering/knowledge-integrity.md).
4. Push feature branch and open a PR against master using the [PR template](.github/pull_request_template.md). Include scope, base/head, requirement/spec IDs, test commands/results/limitations, risk and rollback, and [delivery evidence](docs/engineering/templates/delivery-report.md).

## Review and merge
Review correctness, dependencies, input/security boundaries, failure and retry behavior, tests and documentation drift. One person/agent owning implementation should not substitute self-review for independent scrutiny; where no separate reviewer is available, record an explicit owner review/exception. Do not invent approvals. GitHub currently requires a PR, linear history, no deletion/force push, and zero formal approvals; required CI status checks are disabled by owner choice. CI remains expected, and a failed/skipped check requires explicit owner approval and a recorded reason, supporting evidence and follow-up. Never mark a failed check PASS. See [verified ruleset](docs/github-setup.md).

Use squash merge by preference; linear history excludes ordinary merge commits. Merge/tag only with owner authorization; delete merged feature branches only when authorized or under configured repository policy. No automatic production approval. A design merge is not implementation qualification. Return exact commit and evidence to the next contributor; preserve the canonical knowledge rather than forwarding full chat logs.
