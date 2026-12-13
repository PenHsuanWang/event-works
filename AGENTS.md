# Repository instructions for coding agents
- Start from the latest intended base commit; inspect status and preserve user changes. Do not force-push, reset user changes, change visibility, or merge unless explicitly authorized.
- Read README, docs/architecture.md, docs/roadmap.md and the current work package before coding. Keep one bounded objective per branch.
- Domain packages must not import HTTP, Kafka, PostgreSQL, configuration or telemetry implementations. Application defines ports it consumes. Adapters implement ports; bootstrap wires concrete dependencies.
- Use Go standard library first. Add versioned dependencies only with a justified need; commit go.sum when generated. Do not create empty packages or fake implementations.
- No ML-specific or enterprise-system SDKs; no broker administration; no production credentials. Topic destinations come from approved configuration, not untrusted callers.
- Bound timeouts, concurrency, payloads and retry budgets. Preserve idempotency and immutable event identity. Never log raw secrets/payload by default. No exactly-once claim.
- Run `make check`; run race and integration tests when relevant. Report toolchain, commands, results, skipped tests, actual branch/HEAD and clean/dirty state. Do not mark unexecuted tests passed. Do not silently bypass CI.
- Do not read/write outside the worktree except approved tooling outputs; never remove local/ignored files without authorization.
