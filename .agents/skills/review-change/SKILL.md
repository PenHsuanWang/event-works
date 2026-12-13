---
name: review-change
description: Review an EventWorks diff for correctness, boundary violations, failure handling and evidence.
---
Read AGENTS, scoped task/contract, diff and relevant tests. Check inward dependencies, auth, idempotency, fencing, immutable event, ACK semantics, bounded resources and logging where applicable. Distinguish implemented behavior from target; don't flag deferred work outside scope unless it breaks an invariant. Report severity, exact path/line, reproducible evidence, smallest fix, residual risk. Verify CI from actual run, not assumptions. Do not merge without authorization.
