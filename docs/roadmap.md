# Work packages and gates
| Work package | Scope | Gate |
|---|---|---|
| EW-PR01 | Foundation, module, CI, docs, health, container | pinned Go check/race, container smoke; remote CI |
| EW-PR02 | Domain, processor registry, pass-through, simple deterministic transform | no external dependencies, versioned contract tests |
| EW-PR03 | REST contract, validation, auth/authorization, idempotency contract | negative/security tests; do not expose unfinished job admission |
| EW-PR04 | PostgreSQL migrations, durable admission, job lease/fencing and worker | transaction rollback, restart, concurrent claims, no 202 before commit |
| EW-PR05 | Transactional outbox integrated with result commit, franz-go relay, ACK/retry | broker outage, ACK/SQL crash window, stable IDs, duplicate semantics |
| EW-PR06 | Telemetry, health policies, operations read API | redaction, bounded metrics cardinality, query authorization |
| EW-PR07 | Compose and K8s app-only deployment, fault/soak/load acceptance | reproducible evidence, capacity and security review |
| EW-PR08 (optional) | Separate frontend/operations UI | separate design approval |

Milestones: M0 foundation (PR01); M1 processing and admission (PR02–04); M2 reliable delivery (PR05); M3 operability and deployment (PR06–07). Do not tag v1.0.0 until real external Kafka integration and agreed SLO qualification pass. No production acceptance on mocks alone. PR01 initially becomes first commit if repository empty, or branch/PR after a minimal master commit; do not fabricate a PR against an empty branch.
