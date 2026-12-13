# Portable skill catalog

Skills are small task procedures, not extra always-loaded instructions. Canonical `.agents/skills/<name>/SKILL.md` follows common Agent Skills frontmatter. Discover natively where supported or explicitly read the matching file. Do not require vendor copies or symlinks. AGENTS remains authoritative.

| Skill | Activate when |
|---|---|
| [plan-change](../../.agents/skills/plan-change/SKILL.md) | feature/fix planning and source localization |
| [review-change](../../.agents/skills/review-change/SKILL.md) | code review / dependency / contract review |
| [qualify-change](../../.agents/skills/qualify-change/SKILL.md) | local/CI verification and delivery report |
| [maintain-knowledge](../../.agents/skills/maintain-knowledge/SKILL.md) | changed behavior, docs/index drift |

Only read relevant skill body; none is a permission grant. Use existing make targets and scripts, no new dependency install or remote mutation by default. No skill auto-discovery claim across all tools.
