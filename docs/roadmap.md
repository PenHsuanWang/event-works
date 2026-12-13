# Engineering roadmap and release gates

Status as of master `366446d363e7f4c5c770a68548c464e1f0de4819`; EW-DESIGN01 and EW-DOC02 documents merged, detailed sequencing still requires review. EW-DOC03 is a documentation candidate; no runtime promotion. Sequence, not calendar commitments. Each package requires bounded scope, current base, explicit acceptance, review and evidence. Do not mark a planned item complete based on docs.

| Work package | Scope | Exit gate | State |
|---|---|---|---|
| EW-PR01 | Foundation, module, CI, docs, health, container | pinned Go/race, real container smoke, live shutdown, remote CI | basic CI/local PASS; qualification pending |
| EW-DOC01 | Canonical product/design/agent knowledge | structural validation, no runtime edits; tool smoke/token study tracked | merged PR #2; basic CI PASS |
| EW-DESIGN01 | Detailed contracts, LLD, draft fixtures, coding packets, QA | design review, doccheck, proposed decision gates | merged PR #3; basic master CI PASS; decisions pending |
| [EW-DOC02](engineering/work-packages/ew-doc02.md) | Modular hexagonal architecture alignment | ADR-009, dependency policy, extension rules, Q-ARCH specs, doccheck | merged PR #4; basic CI PASS |
| [EW-DOC03](engineering/work-packages/ew-doc03.md) | Human developer onboarding and README | architecture views, as-built quick start, contributor guide, doccheck | review candidate, no runtime edits |
| [EW-PR02](engineering/work-packages/ew-pr02.md) | Domain, processor interface/registry and reference processors | pure Go invariant/registry/transform tests, dependency boundary | planned |
| [EW-PR03](engineering/work-packages/ew-pr03.md) | REST semantic contract, validation, auth/authorization, idempotency contract | negative/security/contract tests; no public unfinished admission | planned |
| [EW-PR04](engineering/work-packages/ew-pr04.md) | PostgreSQL migrations, durable admission, worker, leases/fencing, minimum atomic outbox storage (proposed ADR-006) | transaction rollback, restart, concurrent claims, atomic result/outbox; isolated admission semantics | planned |
| [EW-PR05](engineering/work-packages/ew-pr05.md) | franz-go relay, delivery receipt, integrated explicit business activation | real test broker, outage, ACK/SQL crash window, immutable retry, stable ID, real durable 202 | planned |
| [EW-PR06](engineering/work-packages/ew-pr06.md) | Telemetry, health policy, operations APIs | redaction, cardinality, query authorization, useful correlation | planned |
| [EW-PR07](engineering/work-packages/ew-pr07.md) | VM/Compose and application-only K8s, capacity/fault/security acceptance | reproducible real integration, load/soak/recovery, agreed SLO | planned |
| [EW-PR08](engineering/work-packages/ew-pr08.md) | Future React UI | separate design approval and backend contracts | deferred |

M0 foundation (PR01, docs parallel); M1 core processing/admission (PR02–04); M2 reliable event delivery (PR05); M3 operable deployment (PR06–07). v0.1.0 proposed engineering foundation after qualification; v1.0.0 only after real external Kafka integration and agreed production gates. Tags require owner authorization. Candidate ADR-006: PR04 implements minimum atomic result/outbox storage in isolated real-DB composition; default live business route remains disabled until PR05 completes Kafka relay and integrated qualification. No 202 on a stub or loss-prone path.

Proposed defaults and owner gates are in [decision register](design/decisions.md). Open decisions and owner gates: authentication mechanism/principal scope (PR03), schema version/canonical fingerprint (PR03/04), retention/limits/lease (PR04), Kafka auth/topic/key and ordering/retry policy (PR05), ops authorization/SLO (PR06/07), UI hosting (PR08), license/IP (owner); repository baseline ruleset verified active, see [GitHub setup](github-setup.md). Do not resolve by inventing corporate settings.

Next bounded implementation: [EW-PR02](engineering/work-packages/ew-pr02.md), after Foundation gates or explicit documented exception, with applicable PR02 decisions reviewed. EW-DOC03 can be reviewed independently. Use [task packet](engineering/templates/task-packet.md) for new packages and [delivery report](engineering/templates/delivery-report.md) for evidence.
