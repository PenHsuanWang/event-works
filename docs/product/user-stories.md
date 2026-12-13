# User stories and acceptance catalog

All stories are target unless explicitly marked as-built. Given/When/Then conditions are acceptance intent; use the linked semantic contracts for precise error and state behavior. See [use cases](use-cases.md) and [verification map](../agent/verification-map.md).

| Story | As a / I want / so that | Acceptance criteria | Requirements / package |
|---|---|---|---|
| US-01 | Integrator: submit JSON via REST to initiate processing | Given authorized pipeline and valid bounded input, POST creates one durable job; 202 includes job ID/location only after commit. Invalid or unauthorized input creates no job. | R-01/03; PR03/04 |
| US-02 | Integrator: retry network requests safely | Same principal/pipeline/key and request fingerprint returns same job; concurrent duplicate submissions yield one job; changed fingerprint gets conflict; another principal cannot read it. | R-03; PR04 |
| US-03 | Business developer: add a new processor without rewriting runtime | Register trusted name/version, validate input/output, test deterministic transformation with no DB/Kafka; duplicate registration or unresolved version fails startup. | R-02; PR02 |
| US-04 | Operator: know if work is queued, processing or published | Query authorized job and phase status; expose failure class and timestamps; never show completed without recorded ACK. | R-07; PR04/06 |
| US-05 | Operator: recover work after restart | Expired processing lease can be reclaimed; stale worker cannot commit result; attempt/deadline budget persists. | R-04/06; PR04 |
| US-06 | Consumer: receive a versioned business event | Valid processed result yields immutable envelope; topic/key from approved pipeline; receipt contains topic/partition/offset; consumers can dedupe event_id. | R-05; PR05 |
| US-07 | Operator: survive broker outage | Accepted work stays durable subject to capacity; outbox retries within budget; exhaustion is visible; no false ACK; authorized replay uses same stored event. | R-05/06; PR05 |
| US-08 | Security admin: restrict access and routing | Deny unauthorized pipeline/read/retry; no caller topic, URL or code execution; credentials not exposed; sensitive payload policy enforced. | R-01/11; PR03–07 |
| US-09 | SRE: investigate latency and errors | Correlate HTTP/job/publication traces and safe logs, monitor low-cardinality latency, queue age and retries; liveness distinct from admission readiness. | R-08; PR06 |
| US-10 | Platform engineer: deploy portable backend | App uses external Kafka/PG config and secrets; non-root image, bounded shutdown, no broker provisioning; verify recovery and capacity. | R-09; PR07 |
| US-11 | Operator: use browser UI instead of CLI | Read-only views first, authorized controls separate; distinguish input, processing result and publication; reconnect refreshes server truth. | R-10; PR08 deferred |
| US-12 | Maintainer/agent: resume a scoped task efficiently | Start from AGENTS + task route, navigate verified paths and requirements, report tests/limitations; update index with changed implementation. | R-12; EW-DOC01 onward |

As-built foundation story US-F01: developer starts Go process and reads health/readiness; invalid bind config fails; no business submission route. Verified local and basic remote CI at baseline; container/live shutdown evidence still pending.
