# GitHub setup checklist

## Local and remote
Repository `https://github.com/PenHsuanWang/event-works` exists, is public, has default branch master and no branches as checked on 2026-12-14. Do not recreate it or change visibility. From a clean local checkout of the empty remote, copy the scaffold contents (including dotfiles) into the checkout, without overwriting `.git` or user files. Then:
```sh
git status --short --branch
git branch -M master
make check
make race
git add --all
git diff --cached --stat
git diff --cached --check
git commit -m "chore: initialize EventWorks backend foundation"
git push -u origin master
```
Inspect staged contents for secrets and employer-owned IP before any public push. First commit bootstraps master; subsequent changes use PRs. No license selected; do not represent the project as open source until a license is chosen.

## Repository settings (not set by tracked files)
- Description: Domain-agnostic Go event processing backend — REST in, Kafka out.
- Topics: golang, kafka, event-driven, rest-api, clean-architecture, cloud-native.
- Default branch master; enable issues; disable wiki/discussions unless needed. Squash merge only; auto-delete head branches; do not enable auto-merge by default.
- Actions: default GITHUB_TOKEN read-only; do not permit Actions to create/approve PRs; allow required official actions only; verify runner compatibility. Choose retention 7–14 days if available. Review major-tag pins and replace with verified full commit SHAs before governed rollout (Dependabot handles action updates). Docker base tags also need digest pinning for governed release.
- Run initial CI before setting required check. Ruleset targeting master: require PR and `go-check` status (select actual displayed check name), block force pushes/deletion, require conversation resolution; require one independent approval if a reviewer is available. Solo owner cannot self-approve; document temporary review rule separately and enable once reviewer joins. Restrict bypass. Verify ruleset availability and permissions; enforce review manually if unavailable. Do not switch visibility to bypass cost.
- Enable Dependabot alerts/security updates, private vulnerability reporting and secret scanning/push protection where plan and policy permit. CODEOWNERS is not enforced without supporting protection/rules. Do not enable paid security or hosted larger runners without owner approval.
- Actions budget: verify account/organization budget and remaining minutes. Default CI one Linux hosted job, no matrix, no real broker, cancels superseded runs; manual qualification is not a required check. If usage is blocked, use local checks and retain PR pending or record owner-approved exception (never pretend CI passed). Do not use public exposure as cost workaround.

## GitHub Projects (optional, owner creates)
Create user/org Project v2 named EventWorks Engineering, add repository issues. Status: Backlog, Ready, In Progress, Review, Blocked, Done. Custom fields: Phase (M0–M3), Work package (text), Priority (P0/P1/P2), Target release (text). Views: Board grouped by Status; Table grouped by Phase; Roadmap only when dates agreed. Add issue per roadmap package with acceptance criteria; link PR with closing keyword. Label suggestions: bug, enhancement, architecture, security, reliability, observability, documentation, testing, blocked. Milestones M0–M3 as roadmap. These are setup instructions, not a board already provisioned. No project automation required initially.

## References
- https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/about-rulesets
- https://docs.github.com/en/actions/tutorials/build-and-test-code/go
- https://docs.github.com/en/code-security/reference/supply-chain-security/dependabot-options-reference
