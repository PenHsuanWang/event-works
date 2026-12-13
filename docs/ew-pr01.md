# EW-PR01 — Foundation qualification prompt

You are the Go backend development agent. Work only in the new EventWorks repository. Read AGENTS.md, README, architecture and ADR. If scaffold files already exist, inspect and qualify rather than overwrite. Use Go 1.27.5. Confirm module owner/path, master baseline, and preserve worktree. The existing public remote is empty with default branch master; preserve visibility and review contents before the bootstrap push. If master is empty, report bootstrap commit strategy. Otherwise create feature/ew-pr01-foundation from latest master.

Goal: verify a minimal standard-library HTTP process with typed config, health/readiness, bounded server timeouts, graceful shutdown, tests, OpenAPI health contract, low-cost CI, non-root Docker and Compose. Ensure future architecture is documented and no business/job endpoints pretend to work. No ML/MES/E3 adapters, Kafka cluster, DB schema, UI, live credentials, deployment to enterprise or speculative plugin framework. No license selection without owner.

Acceptance:
1. Pinned Go version matches go.mod/.go-version/Dockerfile; gofmt, vet, test, build, tidy with clean diff; race test.
2. Health 200; ready 200 when listening and 503 while not ready in unit test; unsupported method 405 and job POST 404; invalid config rejected; bind failure surfaced; SIGTERM exits bounded.
3. Build and smoke container; confirm user non-root and loopback host port. No secrets in image/build logs. Run CI and record exact status; check Actions quota first. Validate YAML/OpenAPI and document tool limitations.
4. Review dependency direction, scope, documentation, PR template, CODEOWNERS and Dependabot. Review SHA/digest pins for governed use. No production readiness claim.
5. Report base/head, branch, changed files, commands and results, skips/blockers, risks and rollback, CI URL/status, proposed next PR02. Do not merge or tag without explicit user instruction.

Decision labels: EW_PR01_READY_FOR_REVIEW only after all mandatory checks pass; EW_PR01_QUALIFICATION_PENDING when pinned toolchain, container or CI evidence is absent. Do not invent test evidence.
