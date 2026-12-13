---
name: maintain-knowledge
description: Update canonical EventWorks contracts, as-built status and navigation after code or decision changes.
---
Read AGENTS and docs/engineering/knowledge-integrity.md. Compare actual diff to contracts; update only affected canonical docs and actual component paths, status, tests and evidence. Mark proposals vs implementation. Keep wrappers thin; no recursive imports or vendor duplicates. Run doccheck, report semantic drift and any unresolved approvals. Do not rewrite accepted ADR history or invent results.
