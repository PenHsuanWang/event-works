# Backend qualification plan and traceability

Status: PR02–PR05 unit, architecture conformance (`Q-ARCH-01`–`07`), real PostgreSQL 16.13 (`Q-04A`–`E`), and real Apache Kafka 3.9.0 + `SIGKILL` (`Q-05A`–`D`) suites are implemented and verified in isolated developer runs (see [verification](../verification.md)). Foundation Q-F01 active in-flight drain, remote `qualification.yml` dispatch, latest candidate container rebuild (blocked on host Docker VM disk saturation), governed external infra, and PR06/07 gates remain pending/deferred. Every result records commit, environment, toolchain, command, actual observed outcomes, run ID/artifacts, failures/skips and reviewer. Synthetic data only. Gate missing required real integration as BLOCKED, not PASS. Keep short automatic CI; run expensive isolated integration/fault/load on demand or before release. Do not claim coverage percentages until measured.

| ID | Requirement / gate | Scenario and assertion |
|---|---|---|
| Q-F01 | Foundation PR01 | exact Go version, gofmt/vet/test/build/race/tidy; real container UID/read-only, health status/body, active SIGTERM drain, exit code; record Docker image ID |
| Q-02A | R-02 PR02 | invalid IDs/versions, all allowed/forbidden state transitions, COMPLETED terminal, PROCESSED timeline only; pure-Go imports |
| Q-02B | R-02 PR02 | duplicate registry registration, missing version, frozen concurrent reads/race; input/result copying and no mutation; context cancellation |
| Q-02C | R-02 PR02 | pass-through preserves 9007199254740993, nested object/array; transform rename deterministic, missing/non-number/collision rejected; invalid UTF-8/JSON, no external IO |
| Q-03A | R-01/11 PR03 | strict JSON, duplicate keys at all levels, unknown envelope, depth and size cap exact boundaries, content type/encoding, trailing value; schema local-ref constraints; no uncontrolled schema fetching |
| Q-03B | R-01/11 PR03 | missing/invalid/expired/wrong issuer/audience/signature, forbidden pipeline and cross-principal queries; no token/body/key in logs; auth first and bounded request handling |
| Q-03C | R-03 PR03 | isolated handler maps admitted/new vs existing/conflict/unknown commit, error codes/status and Location; same-body vs different-whitespace fingerprint; live business POST remains unavailable |
| Q-04A | R-03 PR04 | real PostgreSQL concurrent 50 same-key identical submissions => exactly one row/job/idempotency/history; conflicting body 409 outcome; same key across authorized scopes independent; lost response safe same-key retry; duplicate bypass capacity |
| Q-04B | R-03/11 PR04 | new job at 100% quota rejected transactionally, concurrent admits do not exceed slots/bytes; rollback/DB unavailable no acceptance; reservation converted to actual bytes; active rows not purged |
| Q-04C | R-04 PR04 | concurrent claim with two connections, lease renewal and expiry, stale worker write rejected (including expired but not yet reclaimed), attempts monotonic, reaper exhaustion terminal; no wall-clock sleeps where deterministic DB fixtures can advance timestamps |
| Q-04D | R-04/05 PR04 | real T4 rollback at each insert/update boundary: result+outbox+job status all-or-nothing; ambiguous commit reconciliation; restart between admit/claim/process/T4; no false complete; no public route before relay |
| Q-04E | R-09 PR04 | fresh/upgrade migrations, failed migration rollback, incompatible schema startup rejected, least-privilege grants and bounded connection pool |
| Q-05A | R-05 PR05 | real isolated Kafka producer ACK; test consumer observes exact bytes, key, headers, ID; receipt topic/partition/offset match; no topic auto-create/admin; allowed routing only |
| Q-05B | R-05/06 PR05 | broker down, timeout, ACL denied/invalid topic/oversize, bounded buffer; durable retry/backoff/exhaustion; same bytes/id, no processor rerun; operator retry only eligible state |
| Q-05C | R-05/06 PR05 | kill after ACK before SQL receipt, stale relay fence, SQL ACK commit ambiguity; same event may be redelivered, test consumer dedupe; no false complete; eventually recover when dependency returns within budget |
| Q-05D | R-01/03/05 PR05 | real REST→PG→processor→Kafka→receipt end-to-end; 202 after durable commit, replay 200, conflict 409, minimal GET; default activation off, auth/config gate |
| Q-06A | R-07/11 PR06 | authorization before pagination, stable cursor and filters, 404 inaccessible, 410 authorized purged payload, redacted list, concurrent audited retry; overview bounded |
| Q-06B | R-08 PR06 | stage metrics, logs and trace correlation; no payload/secrets/high-cardinality IDs; telemetry failure does not break business; scrape freshness; dependency readiness semantics |
| Q-07A | R-09/11 PR07 | actual VM and approved Kubernetes deploy, migration job, TLS/ACL/network, image non-root/digest, probe/drain, no broker/ML workloads |
| Q-07B | R-04/05 PR07 | live kill/restart at every durable boundary, DB/broker outage and restore, active SIGTERM, two replicas if intended; accounting and retention restore; stable IDs and zero silent-loss assertion on reconciliation |
| Q-07C | R-08/09 PR07 | benchmark, saturation, soak, failure recovery, security review, capacity sizing and agreed SLOs; no claim based on mocks |
| Q-08A | R-10 deferred | authorized UI state/empty/error/retry confirmations, query contract, no direct DB/Kafka, polling cleanup/reconnect, accessibility and payload permissions |

## Performance protocol (proposal, not SLO)
Use reproducible load generator (k6 or Go tool), fixed seed synthetic input, fixed processor mix (pass-through/rename), body sizes 1/10/100 KiB and valid unique keys. Compare same image, CPU/memory limits, external DB/broker config, ACK policy, telemetry sampling. Start at 10/50/100 requests/s; ramp until saturation or configured cap, not a promise that target load fits. Warm up 5 min, measure 15 min per rate, repeat >=3, 2h soak then optional 24h agreed release soak. Include duplicate rate, invalid requests, burst and broker outage, slow/failed DB separately. Record input accepted rate vs completion rate, HTTP p50/p95/p99, processing and ACK latency, end-to-end accepted→durable receipt, backlog/oldest age, CPU/RSS/GC, goroutines, DB pool/locks/WAL/disk, Kafka errors, duplicate IDs, terminal failed states. Account every accepted job: active, completed with receipt, or visible failed; no silent disappearance. Stop load if resource/infra policy exceeded; use approved test topic only. Derive throughput envelope, latency and capacity from measurements; no arbitrary fixed pass threshold before owner agrees SLO, RTO/RPO, limits, workload and cost. Report confidence/variance, actual runner and version. No tests using company production data.

## Release gates
M0 Foundation requires Q-F01, doc/CI evidence, owner governance. M1 pure core + admission runtime requires Q-02/03/04; no external business traffic yet. M2 requires Q-05 including real broker and end-to-end, default-disabled deployment, explicit activation permission. M3 requires Q-06/07, actual intended environment security, approved retention/backup/restore and SLO. UI optional independent gate. Failed or skipped mandatory test blocks qualification except documented owner exception for non-production development; never label skipped test passed. No v1.0 until required live integrations and operational gates. Use [delivery report](../engineering/templates/delivery-report.md).

## Architecture conformance (planned, ADR-009)
These IDs extend Q-02A/B and later adapter gates; design requirements, not executed tests. Use the canonical [dependency policy](../architecture/component-design.md). PR02 introduces a deterministic standard-library check of direct internal production imports (e.g. go list or parser with build constraints considered); inspect descendants and internal helpers, test rejection of representative forbidden edges. Do not misclassify legitimate transitive imports. Extend rules as package families appear. Include check in existing go test ./... / make check; no new workflow/dependency. Unit/composition tests prove behavior; scoped diff review proves extension isolation.

| ID | Requirement / gate | Assertion and evidence |
|---|---|---|
| Q-ARCH-01 | C-02 / PR02 | Domain has no application, adapter, concrete processor, config, bootstrap or telemetry/infra SDK imports; negative fixture. |
| Q-ARCH-02 | C-02/03 / PR02 | Application base/ports do not import concrete processors, adapters or bootstrap; no execution/publication cross-imports when present. |
| Q-ARCH-03 | C-02 / PR03–05 | Adapters do not import each other or sibling implementations; SDKs at owning boundaries; isolated contract tests. |
| Q-ARCH-04 | R-02/C-03 / PR02 | Independent reference processors do not import each other or adapters; isolated unit tests. |
| Q-ARCH-05 | R-02/US-03 / PR02 | Add/register second or test-only processor against unchanged core port/registry; diff/fixture proves no edits to existing processor or unrelated runtime logic. |
| Q-ARCH-06 | C-02 / PR02, extend PR04–05 | Substitute processor via port; later substitute persistence/publisher with fakes without domain edits; real DB/Kafka qualification separate. |
| Q-ARCH-07 | C-02/03 / PR02, extend PR03–05 | Composition fixture wires multiple trusted IDs/versions; duplicate/unknown config rejected; later verify actual adapter wiring and activation gates. |

PR02 must execute Q-ARCH-01/02/04/05 and applicable processor portions of 06/07. Unimplemented adapter/runtime portions are out of scope, not PASS. Extend checks with actual packages and report test names, commands, commit and findings.
