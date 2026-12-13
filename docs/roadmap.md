# Engineering roadmap and release gates

Status as of source baseline `9768873f12d538ebc92db9f4509efc121a4a0595`. Sequence, not calendar commitments. Each package requires bounded scope, current base, explicit acceptance, review and evidence. Do not mark a planned item complete based on docs.

| Work package | Scope | Exit gate | State |
|---|---|---|---|
| EW-PR01 | Foundation, module, CI, docs, health, container | pinned Go/race, real container smoke, live shutdown, remote CI | basic CI/local PASS; qualification pending |
| EW-DOC01 | Canonical product/design/agent knowledge | structural validation, no runtime edits; tool smoke/token study tracked | proposed package |
| EW-PR02 | Domain, processor interface/registry and reference processors | pure Go invariant/registry/transform tests, dependency boundary | planned |
| EW-PR03 | REST semantic contract, validation, auth/authorization, idempotency contract | negative/security/contract tests; no public unfinished admission | planned |
| EW-PR04 | PostgreSQL migrations, durable admission, worker, leases and fencing | transaction rollback, restart, concurrent claims, durable 202 | planned |
| EW-PR05 | Atomic outbox integrated with result commit, franz-go relay, delivery receipt | real test broker, outage, ACK/SQL crash window, immutable retry, stable ID | planned |
| EW-PR06 | Telemetry, health policy, operations APIs | redaction, cardinality, query authorization, useful correlation | planned |
| EW-PR07 | VM/Compose and application-only K8s, capacity/fault/security acceptance | reproducible real integration, load/soak/recovery, agreed SLO | planned |
| EW-PR08 | Future React UI | separate design approval and backend contracts | deferred |

M0 foundation (PR01, docs parallel); M1 core processing/admission (PR02–04); M2 reliable event delivery (PR05); M3 operable deployment (PR06–07). v0.1.0 proposed engineering foundation after qualification; v1.0.0 only after real external Kafka integration and agreed production gates. Tags require owner authorization. PR04 must not expose a production success path that discards results before PR05; implement safe durable state or keep business admission disabled until outbox semantics are available.

Open decisions and owner gates: authentication mechanism/principal scope (PR03), schema version/canonical fingerprint (PR03/04), retention/limits/lease (PR04), Kafka auth/topic/key and ordering/retry policy (PR05), ops authorization/SLO (PR06/07), UI hosting (PR08), license/IP and repository ruleset (owner). Do not resolve by inventing corporate settings.

Next bounded implementation: [EW-PR02](engineering/work-packages/ew-pr02.md), after Foundation gates or explicit documented exception. Use [task packet](engineering/templates/task-packet.md) for new packages and [delivery report](engineering/templates/delivery-report.md) for evidence.
