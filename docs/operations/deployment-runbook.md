# EventWorks Deployment, Qualification, and Rollback Runbook

Status: **EW-PR07 PR07-A deployment engineering complete** (Decisions X, Y, Z-1, AA, AB). Offline Kustomize rendering (`kubectl kustomize`) and Go security/manifest conformance tests PASS; live container, Kubernetes cluster, external PostgreSQL/Kafka, backup/restore, and load/soak executions remain **PR07-B pending authorized infrastructure** (see [verification](../verification.md)).

## 1. Release Image & Supply-Chain Gate (Decision X)
1. Capture verified immutable `@sha256:<64hex>` base image digests from an approved registry pull for `GO_BUILDER_IMAGE` (`golang:1.27.5-bookworm`) and `RUNTIME_BASE_IMAGE` (`debian:bookworm-slim`). Never invent digests or deploy tag-only base images for release qualification.
2. Run the release preflight gate before building or applying manifests:
   ```bash
   GO_BUILDER_IMAGE="golang@sha256:<verified-64-hex>" \
   RUNTIME_BASE_IMAGE="debian@sha256:<verified-64-hex>" \
   BUILD_VERSION="0.7.0-rc1" \
   GIT_COMMIT="$(git rev-parse HEAD)" \
   BUILD_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
   ./scripts/release-preflight.sh \
     --config /path/to/approved-config.json \
     --rendered-manifests /path/to/rendered-overlay.yaml
   ```
3. Build the static single executable container image:
   ```bash
   docker build \
     --build-arg GO_BUILDER_IMAGE="${GO_BUILDER_IMAGE}" \
     --build-arg RUNTIME_BASE_IMAGE="${RUNTIME_BASE_IMAGE}" \
     --build-arg BUILD_VERSION="${BUILD_VERSION}" \
     --build-arg GIT_COMMIT="${GIT_COMMIT}" \
     --build-arg BUILD_TIME="${BUILD_TIME}" \
     -t "${APPROVED_IMAGE_TAG}" .
   ```
4. Capture SBOM and vulnerability evidence using pinned candidate scanners (where installed on the qualification host):
   - **Syft `v1.26.1` (Apache-2.0):** `syft "${APPROVED_IMAGE_REF}" -o spdx-json=eventworks.spdx.json`
   - **Trivy `v0.62.1` (Apache-2.0):** `trivy image --severity HIGH,CRITICAL --exit-code 1 "${APPROVED_IMAGE_REF}"`
   - Record registry identity, manifest platform, base image digests, final image digest, and OS package inventory (base digest pinning verifies build inputs, not bit-for-bit OS repository immutability).

## 2. Mandatory 8-Step Deployment Sequence (Decision Y)
Never embed automatic schema migrations into application startup. Execute strictly in order:

1. **Environment preflight:** Confirm external PostgreSQL 16+, Kafka cluster (with `auto.create.topics.enable=false` and scoped producer ACLs), OIDC/JWKS endpoint, TLS CA bundles, non-placeholder endpoints/secrets, and approved NetworkPolicy CIDRs covering **both Kafka bootstrap and metadata-advertised broker addresses** (`advertised.listeners`).
2. **Run reviewed migration artifact (separate from Deployment):**
   - Compose: `docker compose -f compose.migrate.yaml run --rm eventworks-migrate`
   - Kubernetes: `kubectl apply -k deploy/kubernetes/migrate`
   - Uses `EVENTWORKS_MIGRATOR_DSN` + `EVENTWORKS_RUNTIME_ROLE` (`ew_runtime`) only; never mounts Kafka, OIDC, cursor HMAC, or diagnostics secrets.
3. **Wait for confirmed migration completion:** Confirm exit code `0` / Job `Complete=True`. On failure or `AMBIGUOUS_COMMIT`, inspect `eventworks.schema_migrations` before retrying; `eventworks migrate` is advisory-locked and idempotent.
4. **Verify schema compatibility:** Confirm `eventworks.schema_migrations` contains exact versions `1..5` with verified checksums and least-privilege grants for `ew_runtime`.
5. **Deploy Foundation profile first (`EVENTWORKS_BUSINESS_ENABLED=false`):**
   - Compose: `docker compose up -d`
   - Kubernetes: `kubectl apply -k deploy/kubernetes/overlays/dev` (or Foundation overlay with `replicas: 1`, `strategy: Recreate`).
6. **Verify application & security boundaries:** Confirm UID/GID `65532:65532`, read-only rootfs, `GET /healthz` and `GET /readyz` HTTP `200`, live `POST /api/v1/jobs` HTTP `404`, and isolated diagnostics (`404` on public listener).
7. **Explicitly activate approved Business profile (`EVENTWORKS_BUSINESS_ENABLED=true`):**
   - Compose: `docker compose -f compose.yaml -f compose.business.yaml up -d`
   - Kubernetes: `kubectl apply -k deploy/kubernetes/overlays/staging` (after replacing template image digest, `*.example.invalid` endpoints, RFC 5737 template CIDRs, and creating out-of-band Secrets).
   - Verify effective shutdown margin: `stop_grace_period` (`35s`) / `terminationGracePeriodSeconds` (`40s`) MUST remain at least `10s` above `runtime.shutdown_timeout_seconds` (`25s`).
8. **Run synthetic end-to-end qualification:** Execute authenticated synthetic admission -> worker -> Kafka ACK -> `COMPLETED` verification, `SIGTERM` active-drain test, and dependency outage readiness test (`/readyz` `503` on PG outage while `/healthz` stays `200`).

## 3. Rollback & Schema Compatibility Policy (Decision AB)
- **Schema evolution is forward-only:** `eventworks migrate` refuses automatic downgrade from schema v5 to v4. Schema recovery to an earlier state requires the governed [backup/restore runbook](backup-restore.md), not an automatic rollback.
- **Configuration rollback is forward-moving:** Publish a higher `config_generation` (`N+1`) referencing the desired historical pipeline revision with explicit `allow_revision_rollback: true` (Decision R). Lower `config_generation` values are rejected unconditionally.
- **Replica rollout boundary:** Keep `replicas: 1` with `strategy: Recreate` (no-overlap rollout) until single-replica qualification (Q-F01, Q-05A–D, Q-06A/B, Q-07A–C) and controlled two-replica fenced concurrent claim/capacity/shutdown qualification succeed. Never enable overlapping `RollingUpdate` before verifying generation, processor registry, logical Kafka cluster, cursor HMAC secret, and DB pool connection budget compatibility.

## 4. Staged Synthetic Load & Soak Protocol (`tools/loadgen`, Decision AA)
Run only against isolated, explicitly authorized non-production targets. Because Decision Z-1 prohibits automatic purge, always run `--dry-run-estimate` first to verify Z-1 logical and physical storage headroom.

### Candidate Experimental Matrix (NOT Production SLOs)
- **Payloads:** `1024` (1 KiB), `10240` (10 KiB), `102400` (100 KiB) across `transform` and `passthrough` profiles.
- **Offered rates:** `10`, `50`, `100` req/s.
- **Candidate pod profiles:** `500m CPU / 512 MiB` and `1000m CPU / 1 GiB`.
- **Stage order:** Dry-run storage estimate -> warm-up -> measured stage -> post-stage durable T7 accounting -> repeat -> sustained soak (sized strictly inside available Z-1 logical/physical storage headroom).

```bash
# 1. Pre-flight Z-1 storage estimate (sends zero traffic)
go run ./tools/loadgen \
  --target http://127.0.0.1:8080 \
  --pipeline transform-demo \
  --payload-bytes 1024 \
  --rate 10 \
  --warmup 5s \
  --duration 30s \
  --logical-storage-budget 268435456 \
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
  --logical-storage-budget 268435456
```

### Experimental Stop Conditions
Abort immediately if any occurs:
- Unexpected `capacity.integrity_blocked=TRUE` activation.
- Sustained unexpected `5xx` rate `> 1%` (experimental abort threshold, distinct from expected `429`/quota rejections, and NOT a production SLO).
- Sustained PostgreSQL pool exhaustion or unbounded RSS/goroutine growth.
- Insufficient Z-1 logical or physical DB/WAL storage headroom.

## 5. Production Go / No-Go Release Checklist
Do **not** declare production readiness until **all** gates record real observed evidence:
- [ ] Digest-pinned release image built, Syft SPDX SBOM captured, Trivy scan verified.
- [ ] `eventworks migrate` verified against clean and populated historical schema datasets.
- [ ] Live Foundation & Business container smoke + active in-flight `SIGTERM` drain verified (Q-F01).
- [ ] Latest-HEAD real Kafka Q-05A–D, ACL denial, and persistent-storage Kafka broker restart verified.
- [ ] Live governed TLS/SASL/mTLS external PostgreSQL, Kafka, OIDC/JWKS, and OTLP verified.
- [ ] Live Kubernetes Restricted PSS, probes, NetworkPolicy (including Kafka advertised brokers), and `Recreate` rollout verified.
- [ ] Isolated `pg_dump`/`pg_restore` + `ReconcileCapacity` + Kafka redelivery verification executed.
- [ ] Staged single-replica (and controlled two-replica if scaling) load/soak results measured and owner-approved SLO/RTO/RPO set.
- [ ] Separate owner-approved production retention/purge policy ratified (superseding Z-1 staging-only limitation).
