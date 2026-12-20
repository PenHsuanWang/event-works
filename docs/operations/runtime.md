# Deployment, observability and operations

Status: Foundation health-only commands default ON; PR05 durable business pipeline and PR06 operations API, Prometheus metrics, OpenTelemetry tracing, and separate protected diagnostic listener implemented behind explicit `EVENTWORKS_BUSINESS_ENABLED=true` + `EVENTWORKS_CONFIG_FILE` (`feature/ew-pr06-operations`). Production VM/Kubernetes deployment and SLOs remain PR07. See [verification](../verification.md).

Current: `make check`, `make race`, `make run`; `docker compose config --quiet`, `docker compose up -d --build`, curl health/ready, inspect logs and stop/down. Compose only app container, loopback host exposure. No Kafka/PG infrastructure deployed. Go version from `.go-version`, CGO-disabled binary, non-root image. Exact Docker execution still pending at baseline.

Target: one app Deployment/Service, Ingress/TLS if approved, ConfigMap for nonsecret config, Secret references for credentials, migration Job before app compatibility, NetworkPolicy allow approved dependencies. External Kafka/PG credentials provided by operator; no broker controller or admin. Start one replica until fenced concurrent claim, failure and shutdown qualification. VM Compose and K8s share application image/config contract; integration tests may use disposable test containers only, not production Kafka provisioning. Split API/worker/relay only with evidence.

| Signal | Target design |
|---|---|
| Logs | slog JSON; safe job/event IDs and correlation, error class, never raw payload or secret by default |
| Metrics | request count/duration, admission rejects, processing attempts/duration, oldest pending age, backlog, publication retry/fail/ACK latency, worker capacity, DB pool, Go runtime |
| Traces | OTel HTTP → admission → asynchronous worker/relay (propagate/link persisted safe context) → Kafka headers; sampling policy |
| Health | liveness process only; readiness admission capability, DB/capacity; broker outage not automatic liveness failure |
| Diagnostics | private/restricted pprof and runtime metrics, not public endpoint |

Metric prefix `eventworks_`; labels only bounded enumerations (route template, outcome, configured pipeline if bounded). No job ID/event ID/user/payload in metrics labels. Prometheus/OTel/Grafana use existing infrastructure; no new observability stack mandated. Proposed config `EVENTWORKS_` prefix; only `EVENTWORKS_HTTP_ADDR` implemented. Add settings and examples together; validate startup; never log DSN/SASL credentials. Configure shutdown deadlines and resource requests from measured profiles. Define alarms and SLOs after benchmark; p50/p95/p99 end-to-end, accepted and delivered throughput, backlog, duplicates/loss, CPU/RSS, outage recovery. Test baseline with synthetic load and real test Kafka/PG; capacity not guaranteed by language choice.

Runbook outline: classify unhealthy component → examine safe metrics/logs → confirm admission policy/backlog → investigate auth/config/network without leaking secrets → recover dependency → verify stable event IDs and receipts → authorized replay only eligible events → retain evidence. Do not delete outbox or restart blindly.

Target detailed operations/telemetry and deployment specifications: [operations](../design/operations.md), [deployment](../design/deployment.md), [qualification](../design/qualification.md). All are EW-DESIGN01 candidates; existing runtime commands and active health endpoints remain the only implemented runtime behavior.
