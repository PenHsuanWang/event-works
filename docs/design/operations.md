# Operations API, observability and diagnostic design

Status: implemented in EW-PR06 + EW-PR06-FIX (`feature/ew-pr06-operations`, Decisions S–W, F01–F07, gated behind `EVENTWORKS_BUSINESS_ENABLED=true`; default Foundation runtime remains health-only). HTTP paths/status contract (13 business/operations method+path routes across 12 `/api/v1/*` paths + 4 `GET`/`HEAD` health routes = 17 total) in [active OpenAPI](../../api/openapi.yaml) and [HTTP](../contracts/http-api.md); UI remains deferred in [operations UX](../product/operations-ui.md). Unfiltered historical keyset pagination (`<= 200`/page) is supported when date filters are omitted; supplied date filters require both `created_from` and `created_to` within 31 days. Overview and cached backlog queries use bounded time-window and partial active-state indexes (`idx_jobs_active_processing_backlog`, `idx_publications_active_backlog`) with oldest publication age measured from immutable `publications.created_at`. Physical retention purge and production SLO/alert thresholds remain PR07+.

## Query surfaces
| View | Required data | Authorization |
|---|---|---|
| Overview | bounded time-window accepted/processed/ACKed/failed counts, active backlog, oldest pending age, safe dependency state | operator scoped aggregate |
| Pipeline list | active/pinned revisions, processor/schema versions, approved event type, enabled flag | permitted pipeline; omit secret config |
| Job list/detail | ID, state, revision, timestamps, attempt counts, safe failure code, correlation | ownership or explicitly authorized operator |
| Input/result | retained validated bytes or JSON, retention status | separate payload-read permission |
| Timeline | append-only state changes, actor/reason/attempt/fence metadata | authorized job scope, sensitive actor policy |
| Publication | event ID, state, topic/key policy (key masked if sensitive), attempts, ACK topic/partition/offset/time | scoped publication read |
| Runtime | build version, readiness, dependency observation age, worker/relay occupancy, configured safe limits | privileged diagnostics |
| Retry | processing failure vs publication failure distinct endpoints; reason, audit ID, state | explicit phase-specific role and eligible state |

Use keyset pagination and bounded date ranges, SQL indexed projection; no `SELECT *` or payload in list results. Status age/observed_at surfaced, not false real-time certainty. No direct UI DB/Kafka. Polling first; SSE optional later, no pod-local durable notifications. Request correlation ID generated/validated, returned in errors/logs, propagates in worker context via persisted bounded metadata. Trace across async job using links or safe stored context; no secret headers, no raw payload, no unbounded baggage. Use slog JSON, severity, event/action, component, sanitized code, job/event IDs only in logs (not metrics), duration, version, attempt. No debug payload by default. Logging volume rate limited for repetitive outage; never sample away required audit.

## Metrics implemented (PR06, `internal/adapter/outbound/telemetry`)
| Metric | Type / labels | Meaning |
|---|---|---|
| eventworks_http_requests_total | counter route template, method, status class | admission/query outcome |
| eventworks_http_request_duration_seconds | histogram same bounded labels | HTTP latency, not completion |
| eventworks_jobs_accepted_total | counter pipeline bucket | committed new jobs only |
| eventworks_job_state_transitions_total | counter phase/outcome | durable transitions observed; process restarts affect counters |
| eventworks_processing_duration_seconds | histogram processor bounded ID,outcome | attempt elapsed |
| eventworks_publication_duration_seconds | histogram outcome | broker attempt elapsed |
| eventworks_job_end_to_end_duration_seconds | histogram bounded pipeline,outcome | accepted→durable ACK, not downstream consumption |
| eventworks_backlog_jobs / eventworks_oldest_pending_seconds | gauge phase | DB-derived snapshot, scrape failures explicit |
| eventworks_active_workers / eventworks_active_publishers | gauge | slot utilization |
| eventworks_retries_total / eventworks_lease_lost_total | counter phase, normalized reason | recovery |
| eventworks_dependency_up | gauge dependency | last bounded probe, record observation age |
| eventworks_build_info | gauge version | build identity |

Avoid job/event ID, principal, raw topic, arbitrary user field or error string labels. Across replicas, counters sum; global DB backlog gauge must not be summed per replica (select max/single collector). Metrics are observational, DB audit/receipt is authoritative. Add Go runtime and process metrics, DB pool metrics; protect metrics and pprof, default pprof off. OpenTelemetry SDK/exporter candidate with bounded queues/timeouts/sampling and nonblocking failure; unavailable telemetry must not stop core job success. Use route templates and stage traces; measure p50/p95/p99 from workload. Alerts candidate: sustained backlog age, terminal failure rate, DB admission outage, Kafka ACK outage, expired leases, storage headroom, worker saturation, metrics stale; thresholds from PR07 measured SLO, not invented.

Readiness: foundation remains existing behavior; after business activation readiness reflects startup/schema/config/DB and admission policy, not broker reachability alone. A healthy process at capacity may reject 429; define sustained readiness hysteresis/probe policy before activation. Liveness detects process health, not downstream dependencies. Probe endpoints disclose only safe status. Separate Kubernetes startup probe from readiness, keep failure budget explicit.
