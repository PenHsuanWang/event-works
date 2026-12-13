# HTTP API semantic contract

Status: proposed target, except health endpoints in [active OpenAPI](../../api/openapi.yaml). Do not add proposed routes to active OpenAPI until implementation and tests match. OpenAPI 3.1 is the transport source for implemented routes.

## Admission
`POST /api/v1/jobs`, JSON, authenticated principal, `Idempotency-Key` required for durable MVP submissions (proposed). Caller selects a permitted pipeline identifier, never arbitrary Kafka topic, executable processor name, URL or version override. Server derives principal/source identity; caller-supplied metadata is untrusted. Example:
```json
{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":92.5},"metadata":{"correlation_id":"demo-correlation"}}
```
Validate content type, byte limits, well-formed single JSON value, request schema and selected pipeline schema. Unknown fields policy and canonical hashing algorithm must be pinned before PR04; semantic-equivalent vs byte-identical retries must be documented and tested. Persist request fingerprint, scoped key and frozen pipeline revision in same transaction. Only after commit return 202 + `Location: /api/v1/jobs/{id}` and `{ "job_id":"demo-job", "status":"ACCEPTED", "status_url":"/api/v1/jobs/demo-job" }`. A duplicate returns same job ID (proposed 200 or 202 with documented stable representation; settle PR03); never create a second job. Do not expose this route on PR03 until durable admission exists in PR04; contract tests may exercise an isolated handler with explicit test doubles.

| Status | Intended meaning |
|---|---|
| 400 | malformed request/invalid envelope |
| 401 / 403 | missing/invalid identity / unauthorized operation |
| 404 | absent or inaccessible resource according to non-disclosure policy |
| 409 | conflicting idempotency fingerprint / invalid operation state |
| 413 / 415 | payload too large / unsupported media type |
| 422 | syntactically valid but schema/rule invalid input (final mapping PR03) |
| 429 | caller or admission capacity throttled; Retry-After when meaningful |
| 503 | durable dependency unavailable; no successful admission |
| 500 | unexpected internal error, sanitized response |

Stable error shape candidate `{ "code":"INVALID_INPUT", "message":"...", "correlation_id":"..." }`; never expose SQL, auth secrets or internal host details. List queries cursor pagination with bounded limits, stable sort and authorization filtering before pagination.

## Query/control routes (proposed)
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

PR04 minimal job status query; PR06 richer operations APIs; exact route/version and auth mechanisms approved during work packages. Polling first; SSE needs reconnect/replay, proxy timeouts and cross-replica handling. Health GET/HEAD currently active; ready=HTTP foundation only. Future readiness reflects admission policy, not Kafka alone. Metrics separate protected endpoint.
