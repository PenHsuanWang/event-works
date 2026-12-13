# EW-PR01 — Foundation qualification

Current source baseline: `9768873f12d538ebc92db9f4509efc121a4a0595` on master. Foundation is already committed; do not recreate repo or overwrite scaffold. Read [verification](verification.md) for observed evidence. Status `EW_PR01_QUALIFICATION_PENDING`.

Goal: qualify minimal stdlib HTTP process, typed config, health/ready, bounded timeouts, graceful shutdown, OpenAPI health contract, low-cost CI and non-root container. No new product behavior. Use `.go-version` and preserve public/master. If fixes needed use scoped branch and PR; no merge/tag without owner authorization.

Remaining gates: execute existing `qualification.yml` (race + container smoke); verify actual non-root, loopback host port, bounded SIGTERM while serving, exit code, readiness semantics; run semantic OpenAPI/YAML check or record limitation; review ruleset/branch protection and public IP/license policy. Basic CI and local exact toolchain are already evidenced. Unit shutdown test uses a pre-cancelled context and is not a live drain test. No DB/Kafka or UI expected. Report exact commit, commands, run URL, skips and remaining risks; no production claim.

See [GitHub setup](github-setup.md) for governance and [roadmap](roadmap.md) for next PR. `EW_PR01_READY_FOR_REVIEW` only after mandatory evidence passes; `EW_PR01_QUALIFICATION_PENDING` otherwise. Owner may record a specific exception, not silently bypass.
