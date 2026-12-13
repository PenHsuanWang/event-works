---
name: qualify-change
description: Select focused tests and produce evidence-based EventWorks delivery qualification.
---
Read AGENTS and docs/agent/verification-map.md. Check actual environment/toolchain and prerequisites; run focused tests then make check, race and relevant integration checks. For docs use go run ./tools/doccheck. Record commands, commit, environment, results/skips/run URLs. Mocks are not real Kafka/PG evidence. Use delivery-report template; never mark unexecuted tests pass or bypass CI silently. No remote actions without authorized scope.
