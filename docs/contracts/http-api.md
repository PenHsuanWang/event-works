# HTTP API semantic contract

Status: default Foundation runtime remains health-only (`GET`/`HEAD` `/healthz` and `/readyz`; `/api/v1/*`, `/metrics`, and `/debug/pprof/*` return `404`). Under explicit opt-in (`EVENTWORKS_BUSINESS_ENABLED=true` with validated `EVENTWORKS_CONFIG_FILE`), PR05+PR06 (`feature/ew-pr06-operations`) mount all 13 authenticated admission, scoped operations query, and audited retry method+path routes across 12 `/api/v1/*` paths (17 total method+path combinations including `GET`/`HEAD` `/healthz` and `/readyz`) documented in [active OpenAPI](../../api/openapi.yaml) (`v0.3.0`), with business `/readyz` reflecting PostgreSQL admission availability, active config generation, and the shared capacity integrity gate while `/healthz` stays dependency-independent. OpenAPI 3.1 is the transport source for implemented routes.

## Admission
`POST /api/v1/jobs`, JSON, authenticated principal, `Idempotency-Key` required for durable MVP submissions (proposed). Caller selects a permitted pipeline identifier, never arbitrary Kafka topic, executable processor name, URL or version override. Server derives principal/source identity; caller-supplied metadata is untrusted. Example:
```json
{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":92.5},"metadata":{"correlation_id":"demo-correlation"}}
```
Validate content type, byte limits, well-formed single JSON value, request schema and selected pipeline schema. The candidate strict-envelope and exact-body fingerprint profile below requires review before PR04. Persist request fingerprint, scoped key and frozen pipeline revision in same transaction. Only after commit return 202 + `Location: /api/v1/jobs/{id}` and `{ "job_id":"demo-job", "status":"ACCEPTED", "status_url":"/api/v1/jobs/demo-job" }`. A duplicate returns same job ID (candidate 200 with current authorized state; see profile below); never create a second job. Do not expose this route until the PR05 activation gate proposed in ADR-006; PR03 contract tests may exercise an isolated handler with explicit test doubles; PR04 real durable integration tests in isolation.

| Status | Intended meaning |
|---|---|
| 400 | malformed request/invalid envelope |
| 401 / 403 | missing/invalid identity / unauthorized operation |
| 404 | absent or inaccessible resource according to non-disclosure policy |
| 409 | conflicting idempotency fingerprint / invalid operation state |
| 413 / 415 | payload too large / unsupported media type |
| 422 | syntactically valid but schema/rule invalid input (candidate mapping below; confirm PR03) |
| 429 | caller or admission capacity throttled; Retry-After when meaningful |
| 503 | durable dependency unavailable; no successful admission |
| 500 | unexpected internal error, sanitized response |

Stable error shape candidate `{ "code":"INVALID_INPUT", "message":"...", "correlation_id":"..." }`; never expose SQL, auth secrets or internal host details. List queries cursor pagination with bounded limits, stable sort and authorization filtering before pagination.

## Query/control routes (implemented in PR06 behind `EVENTWORKS_BUSINESS_ENABLED=true`)
| Method/path | Scope |
|---|---|
| GET /api/v1/jobs | authorized paginated jobs |
| GET /api/v1/jobs/{id} | status, pinned revision, timestamps and sanitized error |
| GET /api/v1/jobs/{id}/input | restricted input, retention aware |
| GET /api/v1/jobs/{id}/result | restricted processed output |
| GET /api/v1/jobs/{id}/events | timeline (JSON first; separate SSE route later) |
| POST /api/v1/jobs/{id}/retry | authorized processing retry only in eligible failed state; never for published/pending event |
| GET /api/v1/pipelines | authorized configured versions |
| GET /api/v1/publications | authorized publication records |
| GET /api/v1/publications/{id} | delivery state/receipt |
| POST /api/v1/publications/{id}/retry | authorized requeue of eligible failed publication, same bytes/id |
| GET /api/v1/overview | aggregate operations summary |
| GET /api/v1/runtime/status | runtime and dependency observations, no secrets |

PR04 isolated minimal job status query, PR05 activated minimum routes under proposed ADR-006; PR06 richer operations APIs; exact route/version and auth mechanisms approved during work packages. Polling first; SSE needs reconnect/replay, proxy timeouts and cross-replica handling. Health GET/HEAD currently active; ready=HTTP foundation only. Future readiness reflects admission policy, not Kafka alone. Metrics separate protected endpoint.

## EW-DESIGN01 candidate profile (D-02 to D-04)

Business endpoints are enabled only after PR05 joins durable execution and outbox delivery, owner-approved auth/config and explicit activation; PR03 handler is isolated, PR04 real DB tests use isolated composition, no public admission path. PR05 enables POST plus minimal GET job status; PR06 expands authorized operations. No `202` for a non-durable stub. Active OpenAPI is unchanged until the corresponding implementation gate.

Admission order: bound headers/body and supported content type (application/json, optional UTF-8 charset; reject unsupported content encoding); authenticate before reading large body; strict decode (single UTF-8 object, reject duplicate keys at every level, trailing content, unknown envelope or metadata keys); authorize named pipeline; fingerprint exact raw body with SHA-256; lookup scoped key under transaction; if existing same bytes, return existing job (200 current status and same Location) without revalidating against a new pipeline schema or consuming capacity; if mismatch, 409. New jobs validate currently approved pinned schema before atomic admission. Recheck key under lock on admission; same-key race returns same job. Authenticate/authorize even on replay; retained pipeline identity may be inactive but caller must still be entitled to read its existing job. Disabled pipeline rejects new admission. No `source`, `topic`, `processor`, `schema_version`, `url` or revision override accepted from caller. Optional correlation ID `[A-Za-z0-9._:-]{1,128}` or generate one; Idempotency-Key 1–128 visible ASCII characters, no whitespace/control, never log raw key. Fingerprint includes metadata exactly as submitted; headers not included. Semantically identical JSON with different spaces/key order is a conflict, documented intentional simplification (not RFC canonical JSON). Require safe retry with identical body and key after timeout/503/ambiguous commit. Commit result unknown: resolve by read of scope/key; if cannot confirm, 503 not accepted response. New 202 only after confirmed commit; response status may be ACCEPTED snapshot even if worker advances immediately. Existing 200 uses current authorized snapshot.

Error codes: `INVALID_JSON`/`INVALID_ENVELOPE` 400; `UNAUTHENTICATED` 401 (WWW-Authenticate Bearer), `FORBIDDEN` 403 for pipeline permissions, `NOT_FOUND` 404 for absent/inaccessible resource, `IDEMPOTENCY_CONFLICT`/`INVALID_STATE` 409, `PAYLOAD_TOO_LARGE` 413, `UNSUPPORTED_MEDIA_TYPE` 415, `SCHEMA_VIOLATION` 422, `CAPACITY_EXCEEDED` 429 (Retry-After when meaningful), `DEPENDENCY_UNAVAILABLE` 503, `INTERNAL_ERROR` 500. Error messages bounded and sanitized; stable code not human string for branching. Retained but purged payload endpoints return 410 only after resource authorization; otherwise 404. No token/SQL/stack trace. Validation errors can report bounded safe field pointers, not submitted values. Use Cache-Control no-store for protected resources; UTC RFC3339 timestamps. List defaults 50, max 200, cursor `(created_at,id)` descending with exclusive keyset; bound filters and cursor length, bind cursor to normalized filters/principal or reject tampering; filter authorization before pagination. Return `items` and `next_cursor` (null at end); no total count requirement. Retry control atomic only from matching failed state and role; repeat during pending/retrying may return 409 (no extra budget); user must explicitly confirm a new retry after another terminal failure. Include observed state and audit ID; no promise of immediate delivery. [Draft OpenAPI](../design/draft/openapi-target.yaml) is target only; PR03/06 contract tests must resolve final shapes and publish active routes only as implemented.
