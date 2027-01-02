# GitHub setup checklist

## Local and remote
Repository `https://github.com/PenHsuanWang/event-works` exists, is public, has default branch master and initial commit `9768873f12d538ebc92db9f4509efc121a4a0595`. Do not recreate it or change visibility. For new work use a clean feature branch and PR, not a new bootstrap commit. See [development workflow](engineering/development.md).

Inspect staged contents for secrets and employer-owned IP before any public push. First commit already bootstrapped master; subsequent changes use PRs. Basic CI passed through PR #4. Master protection is now verified as described below; manual qualification remains unverified. No license selected; do not represent the project as open source until a license is chosen.

## Repository settings (not set by tracked files)
- Description: Domain-agnostic Go event processing backend — REST in, Kafka out.
- Topics: golang, kafka, event-driven, rest-api, clean-architecture, cloud-native.
- Default branch master; enable issues; disable wiki/discussions unless needed. Prefer squash merge; auto-delete head branches only if desired; do not enable auto-merge by default. The actual merge method configuration is described below.
- Actions: default GITHUB_TOKEN read-only; do not permit Actions to create/approve PRs; allow required official actions only; verify runner compatibility. Choose retention 7–14 days if available. Review major-tag pins and replace with verified full commit SHAs before governed rollout (Dependabot handles action updates). Docker base tags also need digest pinning for governed release.
- Current owner policy: require PR and Git integrity rules; run go-check but do not require it as a GitHub status gate so owner-approved CI exceptions remain possible. Independent review and conversation resolution are engineering practices, not currently enforced. Consider a separate quality-gate ruleset with PR-only admin bypass only after owner approval. Do not switch visibility to bypass cost.
- Enable Dependabot alerts/security updates, private vulnerability reporting and secret scanning/push protection where plan and policy permit. CODEOWNERS is not enforced without supporting protection/rules. Do not enable paid security or hosted larger runners without owner approval.
- Actions budget: verify account/organization budget and remaining minutes. Default CI one Linux hosted job, no matrix, no real broker, cancels superseded runs; manual qualification is not a required check. If usage is blocked, use local checks and retain PR pending or record owner-approved exception (never pretend CI passed). Do not use public exposure as cost workaround.

## GitHub Projects (optional, owner creates)
Create user/org Project v2 named EventWorks Engineering, add repository issues. Status: Backlog, Ready, In Progress, Review, Blocked, Done. Custom fields: Phase (M0–M3), Work package (text), Priority (P0/P1/P2), Target release (text). Views: Board grouped by Status; Table grouped by Phase; Roadmap only when dates agreed. Add issue per roadmap package with acceptance criteria; link PR with closing keyword. Label suggestions: bug, enhancement, architecture, security, reliability, observability, documentation, testing, blocked. Milestones M0–M3 as roadmap. These are setup instructions, not a board already provisioned. No project automation required initially.

## References
- https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/about-rulesets
- https://docs.github.com/en/actions/tutorials/build-and-test-code/go
- https://docs.github.com/en/code-security/reference/supply-chain-security/dependabot-options-reference

## Verified active master ruleset (2026-12-14 Taipei)
GitHub API: repository public, default branch master, protected=true. [master-protection, ID 29426335](https://github.com/PenHsuanWang/event-works/rules/29426335), enforcement active, target default branch, no bypass actors or exclusions. Rules: deletion restriction, non-fast-forward restriction, pull request required (0 approvals; no required code owner, last push approval, review thread resolution or extra Copilot approval), required linear history. Merge methods listed merge/squash/rebase; ordinary merge commits conflict with linear history. No required status check, deployment, code scanning, code quality or automatic Copilot review rule in this ruleset. CI still runs; a failed check is not a PASS and exceptions require explicit owner approval and evidence under the engineering policy. GitHub does not distinguish humans and agents using identical credentials. This is an API observation, not a destructive enforcement test or account billing audit. Settings can drift; verify before relying on them. No settings changes in EW-DOC03.

## Proposed required status-check policy (CIH-PR01 WP-07 — NOT YET ENABLED)
Following CIH-PR01 hardening (see [CI & qualification governance](engineering/ci-qualification.md)), `.github/workflows/ci.yml` defines a single stable aggregate gate job named `ci-required` (`if: always()`, `needs:` all 8 mandatory CI jobs, verifying downloaded commit-bound evidence JSONs via `tools/testevidence aggregate`).

- **Proposed ruleset update (awaits separate owner authorization AFTER remote `ci.yml` executes green on GitHub Actions):** Add `ci-required` as the single required status check on `master-protection` (ID `29426335`).
- **Status:** Ruleset `29426335` was **not modified** during CIH-PR01. No billing, runner, permission, or branch-protection settings were changed.
