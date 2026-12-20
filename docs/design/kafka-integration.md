# External Kafka producer integration specification

Status: PR05 accepted (Decisions M–N) and implemented in `internal/adapter/outbound/kafka/` using `github.com/twmb/franz-go v1.22.4` (`pkg/kgo`, `pkg/sasl/plain`, `pkg/sasl/scram`). Event envelope and delivery guarantees are canonical in [event contract](../contracts/event.md); outbox SQL in [persistence](persistence.md). EventWorks consumes no Kafka topics, administers no broker, creates no topics, and does not deploy Kafka in application production manifests. Isolated test broker allowed for integration/CI only. Governed external broker credentials, CA trust and ACLs remain environment decisions supplied by owner.

### As-built PR05 producer semantics (`franz-go v1.22.4`)
- **Single reusable producer:** `kafka.NewProducer` creates one `kgo.Client` per service profile with `kgo.RequiredAcks(kgo.AllISRAcks())`, idempotent producer enabled (default), `kgo.AllowIdempotentProduceCancellation()` so per-attempt deadlines and shutdown cancellations bound in-flight calls (treating cancelled attempts as ambiguous outcomes), and no Kafka transactions.
- **Explicit timeout mapping:** `RequestTimeout` (`[1s, DeliveryTimeout]`, default `5s`) maps to `kgo.ProduceRequestTimeout(reqTimeout)`, `kgo.RequestTimeoutOverhead(min(reqTimeout, 5s))`, and `kgo.DialTimeout(min(reqTimeout, 5s))`; `DeliveryTimeout` (`[1s, 5m]`, default `10s`, must be `<= Runtime.PublishDeliveryTimeout`) maps to `kgo.RecordDeliveryTimeout(DeliveryTimeout)`; `MaxClientRetries` (`[0, 5]`, default `2`) maps to `kgo.RecordRetries`.
- **Transport security:** `RequireTLS=true` (default) enforces TLS 1.2+ certificate and hostname verification (`MinVersion: tls.VersionTLS12`, `InsecureSkipVerify: false`); supports mTLS (`tls_client_cert_file`/`tls_client_key_file`) and SASL (`SCRAM-SHA-256`, `SCRAM-SHA-512`, or `PLAIN` over verified TLS only). Plaintext requires explicit `AllowInsecureTestMode=true` (`RequireTLS=false`) and is forbidden with SASL `PLAIN`.
- **Trust boundary note:** Bootstrap brokers seed initial discovery, while Kafka broker metadata may advertise additional broker endpoints; egress allowlists and TLS hostname/SAN verification must cover advertised listeners in governed deployments.
- **Deterministic headers & receipt verification:** Stored JSONB headers are sorted lexicographically by key and validated against count/size limits; ACK receipts verify returned topic matches the immutable stored topic, non-negative partition/offset, and non-zero observed timestamp.

## External interface contract
| Item | Expected configuration |
|---|---|
| Bootstrap brokers | approved list of host:port, reachable advertised listeners |
| Security | TLS verification and provider-required SASL mechanism or mTLS, secret refs, no plaintext fallback in governed profile |
| Producer | franz-go `kgo`, client ID `eventworks` configurable, all-ISR ACK, idempotent writes enabled, explicit buffer and delivery bounds |
| Destination | pre-provisioned approved topic in pinned pipeline; key derived from validated output string field `entity_id` for reference fixture, UTF-8 non-empty bounded; no caller override |
| Message | immutable JSON UTF-8 bytes, stable event_id and schema_version, bounded headers correlation/trace if approved, no auth tokens |
| Receipt | exact topic/partition/offset and observed ACK timestamp; downstream consumption not implied |
| External requirements | write/describe ACL as necessary, broker limits, RF/min ISR managed externally; agreed consumer dedupe window |

Adapter validates record and allowed topic before call; do not allow auto topic creation; verify selected franz-go options (e.g. RequiredAcks(AllISRAcks), delivery timeout, max buffered records/bytes and TLS/SASL) against pinned SDK and broker. Reference: https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo . Preserve default idempotent producer unless explicit ADR. No Kafka transaction needed for SQL outbox, no cross-system exactly-once. One reusable client per service profile, not per record. Use synchronous receipt semantics (ProduceSync or awaited callback) in bounded relay slots; do not treat accepted into buffer as delivery. Batching/compression tunable after measuring; initial simple path. Validate actual broker and client record/batch/header overhead; enforce conservative application byte cap before outbox insertion. Reject oversized output without generating event. A topic or schema change uses new approved pipeline revision; persisted old record stays pinned.

## Failure mapping
| Condition | Action |
|---|---|
| Timeout, network interruption, retriable broker error | ambiguous/transient; retry same immutable event with bounded budget |
| ACK received but SQL unavailable | retain/recover pending record; retry same event if receipt not confirmed; duplicate possible |
| Invalid topic/ACL/auth/schema/size | sanitized visible permanent/config failure or explicitly bounded retry for known transient case; no admin repair |
| Buffer full | bounded wait/timeout, persist retry; no memory queue growth |
| Stale publication fence | never persist receipt/failure; recover from DB, duplicate possible |

Use record key for partition affinity only. No global or strict per-key order guarantee. Consumers must dedupe by event_id with retention appropriate to replay. No new event ID, timestamp or payload serialization on retry. Trace metadata frozen or separate attempt telemetry; never mutate stored Kafka record headers. Distinguish client errors from broker error code safely (no credentials/host detail in user errors). Health check uses bounded dependency observation, not produce a business event; do not require broker admin rights. On shutdown stop claims, await bounded delivery callbacks and persist receipts before closing producer; unconfirmed sends recovered as ambiguous.

## Integration checklist
Get exact cluster auth, CA/rotation, ACL, topic, RF/min ISR, max message size, advertised listener reachability, egress DNS/TLS, producer quota, supported Kafka version, dedupe/ordering agreement. Run against isolated test Kafka: valid ACK receipt read by test consumer (consumer is test-only), record envelope bytes/headers/key match, outage recovery, ACL deny, oversize, timeout, stale lease and ACK-before-SQL-crash scenario. External environment smoke uses approved disposable topic and synthetic data; do not write production topics without explicit authorization. Evidence records actual versions/config redacted, run ID and receipt; no mock-only qualification.
