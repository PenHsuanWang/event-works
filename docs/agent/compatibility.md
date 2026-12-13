# Cross-agent compatibility

Checked official documentation on 2026-12-14. Compatibility is based on documented entry behavior, not a live run of four installed CLIs. Version/configuration may differ; do smoke test in each environment.

| Agent | Repo entry | How to use |
|---|---|---|
| Codex | AGENTS.md | native root discovery; launch at repo root; no nested overrides required |
| Claude Code | CLAUDE.md | only `@AGENTS.md` import; use `/memory` to inspect loaded instructions if available |
| Gemini CLI | GEMINI.md | only `@AGENTS.md` import; inspect `/memory show` if supported; do not additionally configure AGENTS and import same file |
| Cursor | AGENTS.md | native project instructions; no .cursor/rules duplication now |
| Other | AGENTS.md | explicitly ask agent to read root file and task router |

Do not introduce `.claude/settings.json`, `.gemini/settings.json`, `.codex/config.toml`, `.cursor/rules` or symlinks just to duplicate instructions. No global changes, tool permissions, destructive hooks or untested CLI flags. If a supported version requires a thin wrapper, document why and avoid duplicate loading. Portable skills live in `.agents/skills/`; load explicitly by path when discovery is unsupported, not via vendor copies. Do not assume all agents discover skills automatically or enforce markdown as security policy.

Smoke test: start clean session at root; ask agent to report canonical rules file, current health-only status, task route and relevant source/test paths without editing. Repeat with processor and Kafka task; ensure planned directories are not reported as implemented. Verify imports/load behavior in installed client and record version/model, files opened, usage if exposed. If import fails manually instruct read AGENTS; don't copy all docs into a vendor file. If AGENTS loaded twice, remove redundant local configuration only with user approval. Cursor rule not needed unless specific conditional behavior later.

Official references:
- Codex: https://developers.openai.com/codex/guides/agents-md
- Claude Code: https://code.claude.com/docs/en/memory
- Gemini CLI: https://geminicli.com/docs/cli/gemini-md/ and https://geminicli.com/docs/reference/memport/
- Cursor: https://cursor.com/docs/rules
- Agent Skills format: https://agentskills.io/specification
