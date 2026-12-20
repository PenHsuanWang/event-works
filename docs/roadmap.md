# Engineering roadmap and release gates

Status as of master `1987892eb2379bdb5bc178951dacb28183470bcf` (PR #8 / EW-PR04 merged); EW-PR05 + EW-PR05-FIX is an implementation candidate on `feature/ew-pr05-kafka-outbox`. Detailed PR06+ sequencing still requires review. Sequence, not calendar commitments. Each package requires bounded scope, current base, explicit acceptance, review and evidence. Do not mark a planned item complete based on docs.

| Work package | Scope | Exit gate | State |
|---|---|---|---|
| EW-PR01 | Foundation, module, CI, docs, health, container | pinned Go/race, real container smoke, live shutdown, remote CI | basic CI/local PASS; qualification pending |
| EW-DOC01 | Canonical product/design/agent knowledge | structural validation, no runtime edits; tool smoke/token study tracked | merged PR #2; basic CI PASS |
| EW-DESIGN01 | Detailed contracts, LLD, draft fixtures, coding packets, QA | design review, doccheck, proposed decision gates | merged PR #3; basic master CI PASS; decisions pending |
| [EW-DOC02](engineering/work-packages/ew-doc02.md) | Modular hexagonal architecture alignment | ADR-009, dependency policy, extension rules, Q-ARCH specs, doccheck | merged PR #4; basic CI PASS |
| [EW-DOC03](engineering/work-packages/ew-doc03.md) | Human developer onboarding and README | architecture views, as-built quick start, contributor guide, doccheck | merged PR #5; master CI PASS |
| [EW-PR02](engineering/work-packages/ew-pr02.md) | Domain, processor interface/registry and reference processors | pure Go invariant/registry/transform tests, dependency boundary | merged PR #6 (`23311be`); master CI PASS |
| [EW-PR03](engineering/work-packages/ew-pr03.md) | REST semantic contract, validation, auth/authorization, idempotency contract | negative/security/contract tests; no public unfinished admission | merged PR #7 (`4687656`; live route off) |
| [EW-PR04](engineering/work-packages/ew-pr04.md) | PostgreSQL migrations, durable admission, worker, leases/fencing, minimum atomic outbox storage (ADR-006 PR04) | transaction rollback, restart, concurrent claims, atomic result/outbox; isolated admission semantics | merged PR #8 (`1987892`); PR CI #15 PASS; real PG 16.13 Q-04A–E PASS |
| [EW-PR05](engineering/work-packages/ew-pr05.md) | franz-go relay, delivery receipt, integrated explicit business activation | real test broker, outage, ACK/SQL crash window, immutable retry, stable ID, real durable 202 | candidate on `feature/ew-pr05-kafka-outbox` (real PG 16.13 + Kafka 3.9.0 Q-05A–D, ACL & `SIGKILL` PASS; default OFF; container rebuild pending) |
| [EW-PR06](engineering/work-packages/ew-pr06.md) | Telemetry, health policy, operations APIs | redaction, cardinality, query authorization, useful correlation | planned |
| [EW-PR07](engineering/work-packages/ew-pr07.md) | VM/Compose and application-only K8s, capacity/fault/security acceptance | reproducible real integration, load/soak/recovery, agreed SLO | planned |
| [EW-PR08](engineering/work-packages/ew-pr08.md) | Future React UI | separate design approval and backend contracts | deferred |

M0 foundation (PR01, docs parallel); M1 core processing/admission (PR02–04); M2 reliable event delivery (PR05); M3 operable deployment (PR06–07). v0.1.0 proposed engineering foundation after qualification; v1.0.0 only after real external Kafka integration and agreed production gates. Tags require owner authorization. Candidate ADR-006: PR04 implements minimum atomic result/outbox storage in isolated real-DB composition; default live business route remains disabled until PR05 completes Kafka relay and integrated qualification. No 202 on a stub or loss-prone path.

Proposed defaults and owner gates are in [decision register](design/decisions.md). Open decisions and owner gates: authentication mechanism/principal scope (PR03), schema version/canonical fingerprint (PR03/04), retention/limits/lease (PR04), Kafka auth/topic/key and ordering/retry policy (PR05), ops authorization/SLO (PR06/07), UI hosting (PR08), license/IP (owner); repository baseline ruleset verified active, see [GitHub setup](github-setup.md). Do not resolve by inventing corporate settings.

Next bounded implementation after EW-PR05 review/merge: [EW-PR06](engineering/work-packages/ew-pr06.md) (telemetry, health policy, and operations APIs), subject to applicable decision gates and outstanding container qualification closure. Use [task packet](engineering/templates/task-packet.md) for new packages and [delivery report](engineering/templates/delivery-report.md) for evidence.
