# Event and publication semantic contract

Status: PR05 producer-only Kafka publication contract accepted (Decisions M–O) and implemented in `internal/application/publication_ports.go`, `internal/application/publication/`, and `internal/adapter/outbound/kafka/` using `github.com/twmb/franz-go v1.22.4` (verified against isolated Apache Kafka 3.9.0 including ACL denial and subprocess `SIGKILL` recovery; governed external Kafka clusters and production consumer rollout remain environment decisions). Do not claim schema registry or CloudEvents compliance unless explicitly adopted and tested.

Proposed envelope (synthetic):
```json
{
  "event_id":"demo-event-01",
  "event_type":"data.processed",
  "schema_version":"1.0",
  "source":"event-works",
  "timestamp":"2026-12-13T00:00:00Z",
  "correlation_id":"demo-correlation",
  "job_id":"demo-job-01",
  "pipeline":{"name":"default-transform","revision":"1"},
  "processor":{"name":"transform","version":"1.0.0"},
  "data":{"entity_id":"demo-01","processed_value":92.5}
}
```
Runtime creates stable unique event_id at successful processing commit; UTC event creation time and versioned data schema; source configured by service, not forged by input. Topic, partition key, bytes and relevant headers persisted with event. MVP one output event per successful job (proposed; fan-out needs separate ADR). Consumer dedupe on event_id; key mapping may preserve entity affinity, not global or strict per-key order. Correlation/tracing headers bounded; no secrets or full payload in logs.

Publisher returns ACK receipt with topic, partition, offset and observed time. ACK is broker acknowledgement under configured durability policy, not proof a downstream consumer acted. Prefer franz-go, idempotent producer, acks=all and explicit bounded delivery timeouts; validate supported client/broker options and corporate ACL/TLS/SASL. Topic RF/min ISR are external owner policy, not managed by EventWorks. Avoid uncontrolled auto topic creation. Application cannot guarantee durability under external misconfiguration.

At-least-once design: retry until configured budget; durable failure visible for operator recovery; duplicates possible (especially ACK/SQL crash window). Do not promise eventual success despite permanent failure. Requeue same event bytes/key/topic/id; processing retry is different. No event mutation to 'fix' a previously generated event; corrected business result requires a new explicitly linked job/event. Schema changes require compatibility review, versioning and consumer communication; define retention and payload authorization before rollout.

EW-PR05 as-built contract: `PublicationRecord` validates strict RFC 8259 UTF-8 JSON envelope bytes and verifies exact `"event_id"` and `"job_id"` correspondence without reserializing immutable bytes; string headers are mapped deterministically in sorted-key order with bounded count and byte limits; one immutable event per successful job. Delivery/adapter design, external integration checklist and failure classification: [Kafka integration](../design/kafka-integration.md). Draft event schema/fixture: [review-only fixtures](../design/draft/README.md). Exact bytes, receipts, ACL denial, response stall, outage recovery and `SIGKILL` ACK-before-T7 recovery verified against isolated Apache Kafka 3.9.0; no claims of strict ordering or exactly-once.
