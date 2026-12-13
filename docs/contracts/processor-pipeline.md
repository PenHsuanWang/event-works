# Processor and pipeline contract

Status: proposed for EW-PR02. Intended Go interfaces, not current symbols.

A processor is a trusted compiled implementation, registered by `(id, version)` and selected by a named approved pipeline. Runtime owns IDs, retries, persistence, routing, security and telemetry; processor returns business data, not an arbitrary destination or transport response. One processor per pipeline; no DAG, external I/O, scripts or dynamic library loading in MVP.

```go
// Illustrative, confirm exact types in PR02.
type Processor interface {
    Process(ctx context.Context, in ProcessInput) (ProcessResult, error)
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
