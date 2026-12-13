# Processor and pipeline contract

Status: PR02 processor port, immutable registry, and reference processor subset accepted and implemented on `feature/ew-pr02-domain` (`internal/application`, `internal/processor/passthrough`, `internal/processor/transform`). Pipeline config/schema persistence and runtime activation remain proposed for PR03–PR05.

A processor is a trusted compiled implementation, registered by `(id, version)` and selected by a named approved pipeline. Runtime owns IDs, retries, persistence, routing, security and telemetry; processor returns business data, not an arbitrary destination or transport response. One processor per pipeline; no DAG, external I/O, scripts or dynamic library loading in MVP.

```go
// Implemented in internal/application/processor.go (EW-PR02).
type Processor interface {
    Process(ctx context.Context, input ProcessInput) (ProcessResult, error)
}
```
Input: immutable job identity/context, validated JSON payload, restricted metadata and pinned config. Output: JSON business data and explicitly allowed metadata; validated against pinned output schema before event creation. Never overwrite runtime-owned event ID, source, principal, revision, correlation or timestamps. `json.RawMessage` is a candidate at the boundary; copy byte slices/maps to prevent aliasing, use typed domain values within business code. Preserve numeric semantics (avoid accidental float64 precision loss); define semantic vs byte-preservation policy.

Registry must reject duplicates and unknown version references, freeze after bootstrap, and support safe concurrent reads. No mutable global registry. Processors respect cancellation, deterministic inputs, no hidden clock/random dependency or unbounded goroutines; inject deterministic dependencies if required. Classify invalid input/permanent failure vs transient system failure. No automatic retry of external side effects; they are out of scope. Pass-through returns semantically equivalent JSON; transform maps an explicit small set of fields, collision/missing/type rules tested. Do not create a generic DSL or rule engine.

Pipeline revision includes processor identity/version, input/output schema identity/version, event type, approved Kafka topic/key policy, processing/publication budgets. Config validated before activation; freeze revision/content identity on job acceptance. Old pending jobs must continue with exact resolved version or fail visibly; never reroute to current config. Proposed sample (not active config):
```yaml
pipelines:
  - name: default-transform
    revision: '1'
    processing:
      processor: transform
      version: '1.0.0'
    input_schema: input-v1
    output_schema: output-v1
    output:
      event_type: data.processed
      topic: demo.processed.v1
      key_field: entity_id
```
Unknown key mapping, missing key, invalid schema or destination fails configuration/processing according to stage; no fallback to arbitrary topic. No admin calls to create topics. Future HTTP enrichment is a separate ADR with SSRF/allowlist, timeout, credential and replay design.

## EW-DESIGN01 candidate implementation profile (D-02, D-09)

MVP input/output `payload` and `data` are JSON objects (not scalar/array at root); nested JSON arrays/objects are allowed within schema limits. Reject duplicate keys recursively and invalid UTF-8, trailing values, excessive depth and unknown envelope keys. Pipeline schemas determine allowed business keys. Use `json.Decoder.UseNumber` or raw tokens so numbers such as 9007199254740993 are not rounded; avoid converting via float64 unless the business contract explicitly accepts it. Pass-through copies validated raw object bytes, preserving numeric semantics; no canonical byte equality guarantee for transformed data. Reference transform renames `value` to `processed_value`, preserves other business keys, fails on absent `value`, non-number or preexisting target; no thresholds or rule engine in core. Output must satisfy the output schema; failures never create an event. Registry key `(processor_id, processor_version)` unique; freeze via constructor that copies inputs; return read-only handles; no late mutation. One input produces one output object and one event. Registry supports multiple compiled versions simultaneously. Unknown version fails pipeline activation; old accepted job with unavailable processor is explicit `PROCESSOR_UNAVAILABLE`, no silent new-version substitution. Processors must be concurrency-safe, deterministic for pinned inputs and configuration, side-effect-free, and promptly honor context. No sleep/retry loop in processor. CPU-heavy loops need cooperative checkpoints; no isolation promise for untrusted code.

Pipeline revision snapshot includes identifier/revision, processor/config bytes or content digest and immutable content, both schema digests and locally resolvable content, event type, event schema version, topic/key rule and retry budgets. Compute content digest over deterministic serialization of typed validated config (no secrets); explicit revision must not be reused for changed content. Store referenced snapshot in DB; startup verifies version/content collisions. No hot reload in MVP. Controlled restart activates new revisions for new jobs only; pending jobs retain old snapshot. Pipeline examples and schemas in [draft fixtures](../design/draft/README.md) are review-only.

## Independent business extension (ADR-009)
Each independent business implementation owns its package (or cohesive private subpackage), domain-specific types, tests and versioned schema/config as applicable. Import the application-owned processor contract, never sibling concrete processors, adapters or bootstrap. Bootstrap explicitly registers supported ID/version implementations. Adding a processor against unchanged contracts must not require edits to existing processors, HTTP, persistence, publication or Kafka logic; shared configuration/registration and relevant tests/docs may change. Build/redeploy the single executable. Keep pinned versions; no dynamic loading or new side effects. Detailed registry/profile decisions remain subject to existing gates. See [module design](../design/modules.md).
