# Context budget and qualification protocol

Goal: reduce repeated context acquisition, not merely shorten docs or force a lower reasoning setting. Progressive disclosure: L0 root AGENTS (<=5 KiB); L1 task router (<=8 KiB), current status if needed, one work packet; L2 relevant contracts/ADR sections + component lookup; L3 targeted source and tests; L4 broader dependency/incident investigation only when evidence requires. Do not import entire docs recursively. Byte caps are structural guardrails, not token counts. Typical simple task target: initial 2–4 docs, then targeted source; larger tasks expand freely for correctness. Avoid repeated reads, huge command outputs, full git history, stale handoffs and duplicated vendor rules. Use bounded excerpts and exact file/line references. Do not omit relevant security or semantic constraints for budget.

## Comparative study (not yet run)
Use a clean checkout and separate fresh session for each model/tool, same version, prompt, reasoning setting, cache condition, task and environment. Compare A: previous broad-reading workflow; B: shared AGENTS + task routing. Do not instruct A to deliberately waste context. Use at least 3 repeated tasks per arm/tool when feasible; report median and spread, cold/warm cache separately. Example tasks: locate readiness error behavior (no edits), plan processor interface, plan ACK/SQL crash test. For edits use isolated worktree and compare acceptance tests, no remote pushes.

| Metric | Definition |
|---|---|
| Input tokens | provider-reported input; separate cached and uncached when exposed |
| Output/reasoning tokens | provider-reported, separate where available; N/A if not exposed |
| Total cost/time | only measured or provider-reported; distinguish wall time from reasoning |
| Read footprint | unique files/bytes opened, tool calls, repeated reads |
| Quality gate | correct source location, planned vs actual, invariant coverage, tests pass, no unrelated edits |

Savings = (A input - B input)/A input, only for comparable measurements with nonzero A. Report token savings only if quality does not regress; distinguish cached billing savings from total context. If vendor doesn't expose tokens, report file bytes and tool calls only, not inferred reasoning tokens. Log versions and prompt, use synthetic tasks, no transcripts with sensitive data. A static doccheck or small entry-file size is not proof of faster reasoning. Update protocol if agent tooling changes. Optional future ADR can add automated token benchmark; no heavy instrumentation at kickoff.
