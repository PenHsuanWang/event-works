# ADR-005 — Cross-agent knowledge architecture
Date: 2026-12-14. Status: proposed EW-DOC01.

Context: long-running development across multiple coding agents must minimize repeated context acquisition without losing architecture and safety. Options: duplicate vendor instructions; automatically load all docs; one canonical shared entry and indexed targeted reading. Proposal: root AGENTS.md, thin CLAUDE/GEMINI imports, Cursor native AGENTS, task router, actual/target component index, semantic contracts, portable skills and evidence-driven handoff. No vendor permissions, hooks, global configs or nested rule dependence. Deterministic Go doccheck validates structural integrity; live model token savings must be measured separately.

Consequences: facts have a canonical owner, docs need updates in behavior-changing PRs, agents must verify source. Initial English engineering language avoids duplicated translation; human-facing summaries may be localized. R-12; C-07–10.
