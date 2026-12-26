# EventWorks Deployment, Qualification, and Rollback Runbook

Status: **EW-PR07 PR07-A deployment engineering complete (including F01–F08 hardening)** under Decisions X, Y, Z-1, AA, AB. Offline Kustomize rendering (`kubectl kustomize`), real-handler `tools/loadgen` compatibility tests, and Go security/manifest conformance tests PASS; live PR07-B container, Kubernetes cluster, external PostgreSQL/Kafka, backup/restore, and load/soak executions remain **pending authorized infrastructure** (see [verification](../verification.md)).

## 1. Single Qualified Release Artifact & Supply-Chain Gate (Decision X / F03 / F06)
1. Capture verified immutable `@sha256:<64hex>` base image digests from an approved registry pull for `GO_BUILDER_IMAGE` (`golang:1.27.5-bookworm`) and `RUNTIME_BASE_IMAGE` (`debian:bookworm-slim`). Never invent digests or use tag-only base images for release qualification.
2. Build the static single-executable container image once and publish/record its immutable **registry manifest digest** (`APP_IMAGE="<registry>/<repo>@sha256:<64hex>"`, distinct from the local Docker image configuration ID reported by `docker inspect --format='{{.Id}}'`).
   ```bash
   docker build \
     --build-arg GO_BUILDER_IMAGE="${GO_BUILDER_IMAGE}" \
     --build-arg RUNTIME_BASE_IMAGE="${RUNTIME_BASE_IMAGE}" \
     --build-arg BUILD_VERSION="${BUILD_VERSION}" \
     --build-arg GIT_COMMIT="${GIT_COMMIT}" \
     --build-arg BUILD_TIME="${BUILD_TIME}" \
     -t "${APPROVED_IMAGE_TAG}" .
   ```
3. Bind source SHA, platform, base image digests, build metadata, OS package inventory, and SBOM/scan evidence to that single `APP_IMAGE` digest using pinned candidate scanners (where installed on the qualification host):
   - **Syft `v1.26.1` (Apache-2.0):** `syft "${APP_IMAGE}" -o spdx-json=eventworks.spdx.json`
   - **Trivy `v0.62.1` (Apache-2.0):** `trivy image --severity HIGH,CRITICAL --exit-code 1 "${APP_IMAGE}"`
   - Note: Debian apt repositories are mutable; base digest pinning verifies build inputs while the captured SBOM records the actual OS package inventory.
4. Run the effective deployment preflight gate (`scripts/release-preflight.sh`) against the **actual** release configuration, release Compose files, and rendered Kubernetes Deployment + Migration Job manifests:
   ```bash
   GO_BUILDER_IMAGE="${GO_BUILDER_IMAGE}" \
   RUNTIME_BASE_IMAGE="${RUNTIME_BASE_IMAGE}" \
   APP_IMAGE="${APP_IMAGE}" \
   BUILD_VERSION="${BUILD_VERSION}" \
   GIT_COMMIT="${GIT_COMMIT}" \
   BUILD_TIME="${BUILD_TIME}" \
   ./scripts/release-preflight.sh \
     --config /path/to/approved-config.json \
     --compose-file compose.release.yaml \
     --compose-file compose.business.yaml \
     --compose-migrate compose.migrate.yaml \
     --rendered-manifests /path/to/rendered-app.yaml \
     --migrate-manifests /path/to/rendered-migrate.yaml
   ```
   This delegates to pure-stdlib structural validator `tools/deploycheck` in **effective release preflight mode** by default (requiring at least one explicitly selected deployment artifact, rejecting empty manifests, binding validation to the actual Compose-mounted configuration file and actual Kubernetes ConfigMap referenced by the Deployment with canonical SHA-256 digest verification when `--config` is also supplied, rejecting missing local Compose bind sources and missing env vars rather than supplying synthetic defaults, and never printing raw resolved Compose YAML/JSON or credentials on failure; synthetic interpolation defaults are permitted ONLY when `--offline-conformance` is explicitly passed for offline conformance checks). It uses an explicit allowed EventWorks Kubernetes resource topology (rejecting unexpected `Pod`, `CronJob`, `Secret`, or unapproved resource types) and a bounded rendered-YAML parser that rejects duplicate mapping keys, tab indentation, anchors/aliases/merge keys, tags, folded scalars, and flow mappings. It structurally validates: single matching `@sha256` `APP_IMAGE` across resolved Compose services and every Kubernetes container/initContainer, expected runtime vs `migrate` commands/args, zero `build:` in release Compose, zero unresolved `example.invalid` / `CHANGE_ME` / `REPLACE_ME` / RFC 5737 CIDRs, actual `shutdown_timeout_seconds + 10s <= stop_grace_period / terminationGracePeriodSeconds`, read-only config/schema/CA mounts, non-optional diagnostics TLS Secret volume and `secretKeyRef` bearer-token wiring, **all** `Ingress` documents including `spec.defaultBackend` for diagnostics exclusion, Restricted PSS on every container, `replicas: 1` + `Recreate`, and strict migrator/runtime credential isolation across `env`, `envFrom`, and Secret volumes. Local preflight validates manifest Secret references and local bind sources; actual Kubernetes Secret objects and cluster admission require live deployment verification. Offline conformance is NOT live deployment qualification.

## 2. Mandatory 8-Step Deployment Sequence (Decision Y / F03 / F06)
All five release consumers (**Foundation release Compose**, **Business Compose**, **Migration Compose**, **Kubernetes Deployment**, and **Kubernetes Migration Job**) MUST consume the **exact same reviewed `APP_IMAGE` digest** with zero implicit rebuilds. Never embed automatic migrations into application startup.

1. **Environment preflight:** Confirm external PostgreSQL 16+, Kafka cluster (`auto.create.topics.enable=false`, scoped producer ACLs), OIDC/JWKS endpoint, private CA bundles (`compose.ca.runtime.yaml` for runtime, `compose.ca.migrate.yaml` for migration, or optional Kubernetes ConfigMap `eventworks-ca-bundle` mounted read-only at `/etc/eventworks/certs`), non-placeholder secrets, and approved NetworkPolicy CIDRs covering **both Kafka bootstrap and metadata-advertised broker addresses** (`advertised.listeners`).
2. **Run reviewed migration artifact (separate from Deployment):**
   - Compose: `EVENTWORKS_IMAGE="${APP_IMAGE}" docker compose -f compose.migrate.yaml run --rm eventworks-migrate` (add `-f compose.ca.migrate.yaml` if private CA is used; never merge `compose.ca.runtime.yaml`).
   - Kubernetes: `kubectl apply -k deploy/kubernetes/migrate` (patched to `APP_IMAGE` and approved PostgreSQL CIDR).
   - Uses `EVENTWORKS_MIGRATOR_DSN` + `EVENTWORKS_RUNTIME_ROLE` (`ew_runtime`) only; never mounts Kafka, OIDC, cursor HMAC, or diagnostics secrets.
3. **Wait for confirmed migration completion:** Confirm exit code `0` / Job `Complete=True`. `eventworks migrate` verifies the full `0001–0005` ledger checksums AND validates effective PostgreSQL object/column/PUBLIC/inherited privileges BEFORE committing runtime grants (F02). On `AMBIGUOUS_COMMIT`, inspect `eventworks.schema_migrations` before rerunning.
4. **Verify schema & privilege compatibility:** Confirm `eventworks.schema_migrations` versions `1..5` and zero unexpected `PUBLIC` or inherited privileges.
5. **Deploy Foundation profile first (`EVENTWORKS_BUSINESS_ENABLED=false`) using the same `APP_IMAGE`:**
   - Release Compose: `EVENTWORKS_IMAGE="${APP_IMAGE}" docker compose -f compose.release.yaml up -d` (local dev convenience: `docker compose up -d --build`).
   - Kubernetes: `kubectl apply -k deploy/kubernetes/overlays/dev` (patched to `APP_IMAGE`; `replicas: 1`, `strategy: Recreate`).
6. **Verify application & security boundaries:** Confirm UID/GID `65532:65532`, read-only rootfs, `GET /healthz` and `GET /readyz` HTTP `200`, live `POST /api/v1/jobs` HTTP `404`, and isolated diagnostics (`404` on public listener).
7. **Explicitly activate approved Business profile (`EVENTWORKS_BUSINESS_ENABLED=true`) using the same `APP_IMAGE`:**
   - Release Compose: `EVENTWORKS_IMAGE="${APP_IMAGE}" docker compose -f compose.release.yaml -f compose.business.yaml up -d` (add `-f compose.ca.runtime.yaml` if private CA is used; never merge `compose.ca.migrate.yaml`).
   - Kubernetes: `kubectl apply -k deploy/kubernetes/overlays/staging` (patched to `APP_IMAGE`, real non-placeholder endpoints/CIDRs, and out-of-band Secrets).
   - Confirm effective shutdown margin: `stop_grace_period` (`35s`) / `terminationGracePeriodSeconds` (`40s`) MUST remain `>= runtime.shutdown_timeout_seconds + 10s`.
8. **Run synthetic end-to-end qualification:** Execute authenticated synthetic admission -> worker -> Kafka ACK -> `COMPLETED` verification, live active in-flight `SIGTERM` drain, and dependency outage readiness check (`/readyz` `503` on PG outage while `/healthz` stays `200`).

## 3. Rollback & Schema Compatibility Policy (Decision AB)
- **Schema evolution is forward-only:** `eventworks migrate` refuses automatic downgrade from schema v5 to v4. Schema recovery requires the governed [backup/restore runbook](backup-restore.md), not an automatic rollback.
- **Configuration rollback is forward-moving:** Publish a higher `config_generation` (`N+1`) referencing the desired historical pipeline revision with explicit `allow_revision_rollback: true` (Decision R).
- **Replica rollout boundary:** Keep `replicas: 1` with `strategy: Recreate` (no-overlap rollout) until single-replica qualification (Q-F01, Q-05A–D, Q-06A/B, Q-07A–C) and controlled two-replica fenced concurrent claim/capacity/shutdown qualification succeed.

## 4. Staged Synthetic Load & Soak Protocol (`tools/loadgen`, Decision AA / F01 / F04 / F05)
Run strictly against isolated, explicitly authorized non-production targets. `tools/loadgen` generates canonical `pipeline`/`payload`/`metadata.correlation_id` admission envelopes, assigns a unique crypto-random `run-id` per run by default, verifies actual loopback IP resolution at dial time for default loopback targets, rejects HTTP redirects and URL credentials/queries/fragments/paths/placeholders/production hosts, validates `200`/`202` `JobResponse` DTOs and canonical domain `JobID`s strictly, separates four explicit evidence dimensions (`admission_evidence_status`, `durable_accounting_status`, `authoritative_perf_evidence_status`, and overall `qualification_status`: `ESTIMATE_ONLY`, `ADMISSION_ONLY`, `QUALIFICATION_INCOMPLETE` exit `3`, `QUALIFICATION_FAIL` exit `2`, `QUALIFICATION_PASS` exit `0`), evaluates stop conditions during BOTH warm-up and measured phases (`503 CAPACITY_UNAVAILABLE`, `> 1%` unexpected 5xx/unresolved/malformed responses, redirect rejection), treats ALL non-`CAPACITY_UNAVAILABLE` HTTP `5xx` responses (including `500`, `502`, `504`, and `503 DEPENDENCY_UNAVAILABLE`) and transport drops as uncertain admission outcomes requiring bounded exact-byte `Idempotency-Key` reconciliation or preservation as unresolved unknown outcomes, labels accepted throughput explicitly by HTTP client observation time (`accepted_throughput_time_basis: "client_http_response_observation_time"`), reads authoritative high-precision `RFC3339Nano` `ACCEPTED` and `COMPLETED` timestamps from `GET /api/v1/jobs/{id}/events` for `DurableT7E2ELatency` and `InWindowDeliveredThroughputRPS` (keeping second-truncated `JobResponse` `created_at`/`updated_at` fallback proxies strictly separate and leaving `e2e_positive` `QUALIFICATION_INCOMPLETE` whenever authoritative timeline evidence is missing), and supports up to the approved 2-hour soak + 15-minute warm-up when Z-1 logical & physical storage budgets are verified.

### Candidate Experimental Matrix (NOT Production SLOs)
- **Payloads:** exact `1024` (1 KiB), `10240` (10 KiB), `102400` (100 KiB) across `transform` and `passthrough` profiles.
- **Offered rates:** `10`, `50`, `100` req/s.
- **Candidate pod profiles:** `500m CPU / 512 MiB` and `1000m CPU / 1 GiB`.

```bash
# 1. Pre-flight Z-1 logical & physical storage estimate (sends zero traffic)
go run ./tools/loadgen \
  --target http://127.0.0.1:8080 \
  --pipeline transform-demo \
  --payload-bytes 1024 \
  --rate 10 \
  --warmup 5s \
  --duration 30s \
  --logical-storage-budget 268435456 \
  --physical-storage-budget 1073741824 \
  --dry-run-estimate

# 2. Execute bounded isolated stage (bearer token strictly via env var)
EVENTWORKS_LOADGEN_BEARER_TOKEN="${SYNTHETIC_SUBMITTER_JWT}" \
go run ./tools/loadgen \
  --target http://127.0.0.1:8080 \
  --pipeline transform-demo \
  --payload-bytes 1024 \
  --rate 10 \
  --concurrency 4 \
  --warmup 5s \
  --duration 30s \
  --logical-storage-budget 268435456 \
  --physical-storage-budget 1073741824
```

### Automatic vs Operator-Monitored Stop Conditions (F05)
- **Automatic harness stop conditions (warm-up & measured):** `503 CAPACITY_UNAVAILABLE` (capacity integrity gate tripped), sustained unexpected `5xx` or malformed success responses `> 1%` (experimental abort threshold, excluding `429 CAPACITY_EXCEEDED` quota rejections, NOT a production SLO), or any HTTP redirect.
- **Operator-monitored stop conditions:** PostgreSQL pool exhaustion or lock contention, unbounded RSS/CPU/goroutine growth, physical DB/WAL disk saturation, or Kafka broker quota/ISR degradation.

## 5. Production Go / No-Go Release Checklist
Do **not** declare production readiness until **all** gates record real observed evidence:
- [ ] Single digest-pinned `APP_IMAGE` built, `scripts/release-preflight.sh` passed, Syft `v1.26.1` SPDX SBOM captured, Trivy `v0.62.1` scan verified.
- [ ] `eventworks migrate` verified against clean and populated historical schema datasets, including F02 effective privilege matrix and multi-session advisory-lock tests.
- [ ] Live Foundation & Business container smoke + active in-flight `SIGTERM` drain verified (Q-F01).
- [ ] Latest-HEAD real Kafka Q-05A–D, ACL denial, and persistent-storage Kafka broker restart verified.
- [ ] Live governed TLS/SASL/mTLS external PostgreSQL, Kafka, OIDC/JWKS, and OTLP verified.
- [ ] Live Kubernetes Restricted PSS, probes, NetworkPolicy (including Kafka advertised brokers), and `Recreate` rollout verified.
- [ ] Isolated `pg_dump`/`pg_restore` + non-active pre-activation verification + `ReconcileCapacity` + Kafka redelivery drill executed.
- [ ] Staged single-replica (and controlled two-replica if scaling) `tools/loadgen` runs measured with `QUALIFICATION_PASS` and owner-approved SLO/RTO/RPO set.
- [ ] Separate owner-approved production retention/purge policy ratified (superseding Z-1 staging-only limitation).
