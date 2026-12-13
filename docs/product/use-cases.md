# Use case catalog

Status: target flows, except UC-00 foundation. Each scenario links to [user stories](user-stories.md). Examples are synthetic. API and event formats are proposals, not active OpenAPI.

| ID | Actors / precondition | Main flow | Alternative / postcondition |
|---|---|---|---|
| UC-00 | Developer, foundation configured | Start server → GET health/ready → stop | Invalid config/bind fails; no job route. |
| UC-01 | Authorized caller, enabled pipeline | Validate auth, schema, size and key → transaction stores input/version → return 202 + job ID → worker claim → processor → atomic result/outbox → Kafka ACK → completed | Reject invalid input before commit; DB failure never reports accepted. |
| UC-02 | Caller times out after submission | Repeat identical key and body → lookup scoped record → return original job | Different content: 409; do not reveal other caller jobs. |
| UC-03 | Worker crashes or processor fails | Lease expires → reclaim with new fence → retry within budget | Nonretryable/budget exhaustion visible as processing failed; stale result rejected. |
| UC-04 | Broker unavailable | Outbox remains durable → bounded retry and backoff → eventual ACK | At exhaustion operator sees failure; authorized requeue of same bytes/event_id; no processor re-execution. |
| UC-05 | Crash after broker ACK before SQL receipt | Relay recovers outbox → retry immutable event → consumer dedupe | Possible duplicate offset; completion only after persisted receipt. |
| UC-06 | Operator investigates job | Query authorized job/input/result/publication and timeline → correlate trace | Redacted/expired payload may be absent; use metadata/audit state; no direct DB or broker via UI. |
| UC-07 | Admin changes pipeline version | Validate startup config and processor registration → activate new revision | Old jobs keep old immutable execution/routing snapshot; if old version unavailable, block visibly, never silently reinterpret. |
| UC-08 | Operator deploys/restarts | Stop admission, drain bounded active workers, persist recoverable state, restart | Expired claims recovered; no data loss assumption without fault test. |
| UC-09 | Backlog at capacity | Admission checks durable capacity → rejects new work with retry guidance | Existing accepted jobs recover; liveness remains independent. |

## Synthetic examples
- Pass-through pipeline: `{ "entity_id": "demo-01", "value": 12 }` becomes an envelope with unchanged data (JSON semantic equivalence, not necessarily original serialization).
- Transform pipeline: map the field `value` to `processed_value`; input `92.5` → output `92.5`, add an explicitly configured classification only in a custom processor. No generic rule engine required.
- External inference example: a caller obtains a prediction through its own API client, then submits the result as generic JSON. EventWorks does not import any model SDK or query model storage.
- Business order example: a caller submits order status and a processor normalizes the status into an event. No industry-specific fields enter the core Job or Event model.

Failure scenario success means the failure is observable and recoverable according to budget, not that every event is delivered despite permanently invalid credentials or indefinite outage.
