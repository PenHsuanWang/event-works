# Deployment and environment integration blueprint

Status: target PR07, no new manifests in EW-DESIGN01. Initial service is one Go binary and one container, not an infrastructure platform. No Kafka/ML system deployments. Existing Dockerfile/Compose remain unchanged until implementation. External PostgreSQL (isolated schema/role) and Kafka supplied by operator; local test infra in explicit test profiles only. Web UI deferred.

## Runtime topology
```
Client -> TLS Ingress / reverse proxy -> Service -> eventworks-server (1 replica)
                                                    |- bounded worker
                                                    |- bounded outbox relay
                                                    |- PostgreSQL (external, app schema)
                                                    |- Kafka (external cluster)
                                                    `- telemetry collector (optional)
Migration Job -> PostgreSQL (migration role only)
```
VM: multi-stage image, non-root UID, read-only fs, minimal caps/no-new-privileges, trust CA bundle, bind loopback or approved proxy. Compose default app only with config/secret refs; integration-only profile separate and never production. Kubernetes: Deployment, ClusterIP Service, Ingress/TLS if allowed, ConfigMap (nonsecret), Secret references, service account minimal/no API permissions, one migration Job, NetworkPolicy ingress from authorized gateway/monitoring and egress approved DB/broker/identity/JWKS/telemetry/DNS. No hostPath, privileged or NodePort by default. No Kafka broker admin. Explicit requests/limits after benchmark; startup/readiness/liveness and terminationGracePeriod aligned with bounded shutdown. Restrict metrics/pprof to monitoring policy. Resource requests initial dev experiment 250m CPU/256MiB, limits 1 CPU/512MiB only as illustrative test starting point; not measured and can change. Database pool total across replicas must respect provider quota. Single replica does not imply no crash duplicate; multi-replica only after real lease/fence and capacity tests. No HPA until measured bottlenecks and suitable metrics.

## Release steps and acceptance
1. Record immutable app image digest, Go module/checksum, reviewed action refs and SBOM/vulnerability findings (tool choice PR07); versioned config and schema compatibility. No secret baked into image or build context; verify non-root actual UID/read-only and local port restriction.
2. Preflight network/DNS/advertised broker listeners, TLS hostname/CA, IAM/JWT issuer and DB grants, topic ACL and limits, available storage/backups and approved synthetic test data. No external addresses invented. Obtain environment approval before connecting or publishing.
3. Run migration job with bounded lock/statement timeout; verify version then deploy app with business disabled. Smoke health/readiness, dependency observations, auth negative tests. Activate only explicit approved profile after checks, submit synthetic job to approved disposable topic, verify receipt and test consumer record.
4. Exercise restart during job/publish, broker/DB outage, shutdown with active work, multi-replica claims if intended, capacity and load. Evidence includes exact commit/image/config redacted, commands, logs/metrics summary, test receipt and failure recovery. Verify active OpenAPI and deployed version.
5. Rollback app image/config only if compatible with stored pinned revisions/schema; keep old processor versions until backlog drained, never reroute old outbox. For schema change prefer forward fix/compatible expand-contract; backup/restore plan and migration owner approval before destructive rollback. Stop intake if incompatible, preserve DB/outbox. Do not purge pending events to fix deployment.

Production SLO/workload, RPO/RTO, storage retention, TLS/identity policy, namespaces and broker/topic specifics remain open. Verify restore in isolated environment; no claim of production readiness based on health endpoints or mocks. Run acceptance in [qualification](qualification.md).

## Runtime evolution boundary (ADR-009)
Initial API, worker and relay share one executable, process, resource budget and deployment. Independent module development is not independent deployment. Consider extraction only with measured bottlenecks or explicit availability, release or environment requirements and a separate ADR. Before independent release, qualify compatible schema migrations/mixed-version images, pinned processor claim eligibility (unsupported jobs must not be accidentally claimed), lease/atomic result-outbox ownership, least-privilege credentials, readiness/shutdown and independent rollback with pending jobs. Do not add another broker, split DB or introduce network calls merely for code ownership. Preserve durability and external Kafka boundaries.
