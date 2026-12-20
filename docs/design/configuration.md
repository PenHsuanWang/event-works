# Configuration, boundary conditions and environment profiles

Status: development profile defaults implemented through EW-PR05 (Decisions D–R), not production sizing. Default Foundation mode (`EVENTWORKS_BUSINESS_ENABLED=false` or unset) requires only `EVENTWORKS_HTTP_ADDR` and starts the health-only server with zero external dependencies. Explicit opt-in (`EVENTWORKS_BUSINESS_ENABLED=true`) loads and strictly validates `EVENTWORKS_CONFIG_FILE` (<=1 MiB UTF-8 stdlib JSON in `internal/config/strictjson.go` and `internal/config/business.go`, requiring monotonic `config_generation` in `1..1_000_000_000`, optional `allow_revision_rollback` default `false`, rejecting `null` scalars/elements, floats/overflow on integers/durations, duplicate keys, unknown or case-variant fields, invalid cross-field limits such as `kafka.delivery_timeout > runtime.publish_delivery_timeout` or `postgres.max_conns < worker_slots + relay_slots + 2`, and empty explicit env overrides) plus documented env overrides (`EVENTWORKS_HTTP_ADDR`, `EVENTWORKS_DATABASE_DSN`, `EVENTWORKS_KAFKA_BOOTSTRAP_SERVERS`, `EVENTWORKS_KAFKA_CLIENT_ID`, `EVENTWORKS_KAFKA_SASL_USERNAME`, `EVENTWORKS_KAFKA_SASL_PASSWORD`). Configuration is validated completely offline before publishing generation-fenced atomic pipeline activations; `allow_revision_rollback` expresses trusted deployment configuration intent (not an authentication/authorization control), and the activation-set SHA-256 digest covers only sorted `(pipeline_id, revision, snapshot_digest, enabled)` (never credentials or secrets). All secret-bearing `String()` methods redact credentials. A validated synthetic JSON example lives at [business-config.example.json](draft/business-config.example.json). No implicit file discovery outside repo, no automatic network schema refs, no credentials in committed examples. All durations explicit units, all bytes explicit integers; secrets never printed.

| Setting / conceptual key | Dev candidate | Boundary / policy |
|---|---:|---|
| HTTP addr | 127.0.0.1:8080 | container :8080, expose only authorized ingress |
| business enabled | false | explicit true only PR05 after gates; default off |
| request body | 262144 bytes | limit before decode; 413 for overflow |
| JSON depth | 32 | reject deeper, bound schema evaluation & collection sizes |
| payload/output object | 131072 bytes each | bound independently; reject invalid types |
| event record value | 262144 bytes | include envelope; account for key/header overhead vs broker limit |
| correlation/idempotency key | 128 chars | strict allowlist, no raw key in log |
| Kafka key | 256 UTF-8 bytes | nonempty approved output string |
| workers / relay slots | 4 / 2 | positive bounded, no unbounded queues |
| claim batch | <= free slots, max 4 | no prefetch leases beyond slots |
| poll interval | 250 ms | bounded jitter/backoff when idle/outage |
| process attempt timeout | 10 s | <= remaining job deadline |
| publish delivery timeout | 10 s | <= remaining publication deadline |
| lease duration / renewal | 30 s / 5 s | renewal < lease/3, DB timeout < renewal, margin for scheduling |
| process / publish attempts | 3 / 5 | counts successful claims per generation, finite |
| process / publish phase deadline | 120 s / 600 s | persisted absolute deadline, not SLO; retry only while remaining |
| retry base / cap | 1 s / 30 s | cap saturating, full jitter, next_at persisted |
| outstanding active jobs | 1000 | serialized durable capacity guard; storage bytes cap separately |
| stored data ceiling | 512 MiB logical payload/event bytes (dev experiment) | enforce accounting incl. reserves for result/outbox; physical DB overhead/WAL separately monitor; reject if capacity uncertain |
| DB pool max / timeout | 12 / 2 s | `>= worker_slots + relay_slots + 2` headroom; bounded statement/lock/acquire time |
| query page | 50 / max 200 | stable cursor, authorized filters; no unlimited list |
| shutdown total | 25 s | K8s/Compose grace >= 35 s; existing foundation still 10s HTTP/15s Compose |
| metrics | private, no payload | labels bounded by configured pipeline set or normalized buckets |
| retention | UNSET | owner approves before production; no automatic purge by default, stop admissions on storage cap |

Storage admission reserves worst-case result/event bytes per new job in addition to input and accounts actual bytes on completion; do not reserve only input then fail final commit due to a logical cap. Distinguish logical quota from physical disk headroom; monitor WAL/index/bloat and storage. If cleanup/retention not approved, fail closed at capacity and report operator action. Values are starting points, not throughput or production sizing. Rate limits per principal and global backlog guard, even with multiple replicas; do not add unbounded per-principal maps. Set CPU/memory based on PR07 benchmark. Startup validates combined budget, worker/pool relationship and timeouts; avoid division/overflow.

## Profiles
- Foundation: health only, no external services. Existing current Go/Compose settings unchanged.
- Test: isolated DB/broker or explicit test doubles only, synthetic data, ephemeral credentials. No production network access; live integration required at designated gates.
- Development: local or approved isolated external infra, explicit auth (dev static adapter only if reviewed, no silent auth bypass), business off until all components qualified.
- Governed: verified identity provider, TLS, least privilege, approved pipeline/schema/ACL/retention/quotas, app-owned DB; no unsafe overrides. Unknown environment details block production, not pure-Go development.

Active environment variables (precedence: env > strict JSON `EVENTWORKS_CONFIG_FILE` > defaults): `EVENTWORKS_HTTP_ADDR`, `EVENTWORKS_BUSINESS_ENABLED` (default `false`), `EVENTWORKS_CONFIG_FILE` (required when business enabled), `EVENTWORKS_DATABASE_DSN` (secret), `EVENTWORKS_KAFKA_BOOTSTRAP_SERVERS`, `EVENTWORKS_KAFKA_CLIENT_ID`, `EVENTWORKS_KAFKA_SASL_USERNAME`, `EVENTWORKS_KAFKA_SASL_PASSWORD` (secret). Empty/whitespace-only explicit overrides fail closed without disclosing secrets. Usable validated JSON example: [business-config.example.json](draft/business-config.example.json) (YAML [profile.example.yaml](draft/profile.example.yaml) remains review-only draft).
