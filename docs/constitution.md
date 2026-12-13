# Engineering constitution

Status: proposed EW-DOC01 consolidation of owner-selected boundaries and established engineering principles. Changes require owner review and an ADR when they affect architecture or delivery semantics.

| ID | Invariant |
|---|---|
| C-01 | Domain-agnostic Go service; REST JSON is the business ingress and Kafka is the business event egress. No mandatory ML/enterprise system, broker deployment/admin or Kafka consumer runtime. Ops query HTTP is a separate management surface. |
| C-02 | One Go module and modular monolith first (owner-selected architecture, ADR-009); explicit composition root; imports point inward. Domain independent of adapters, transport, telemetry and environment. Consumer owns narrow ports. Concrete processor modules and inbound/outbound adapters must remain independently testable and must not import sibling implementations. Initial release/deployment is shared; independent runtime extraction requires a new decision. See [dependency policy](architecture/component-design.md). |
| C-03 | Business processors are compiled and registered by trusted code. Named, versioned pipeline config controls allowed destinations. No arbitrary topic/URL, script, dynamic loading or unapproved plugin framework. |
| C-04 | A successful asynchronous admission means durable commit; no in-memory fallback that claims durability. Idempotency is scoped to authenticated principal/pipeline; same key with conflicting content rejected. |
| C-05 | Result and outbox are atomic; stable event identity and immutable publication bytes; ACK before completion; duplicate delivery possible across SQL/Kafka crash window. Publish retry never invokes processor. |
| C-06 | Bound resources, fail closed on invalid config/auth, isolate secrets, use least privilege. No raw sensitive payloads in public repository, logs or telemetry. |
| C-07 | Evidence first: no invented functionality, CI result, coverage or production readiness. Mocks do not qualify real integrations. Separate implemented, proposed, deferred and blocked states. |
| C-08 | Minimal change and reuse before create; no speculative abstractions, broad refactors or unrelated work. Validate contracts and tests for each changed boundary. |
| C-09 | Preserve user's worktree and local data; no destructive actions, merge, tag, visibility changes or paid resources without authorization. |
| C-10 | One canonical home per fact; update changed contracts/status/navigation together. Do not load the whole knowledge base by default. |

Conflict policy: identify the actual implementation and intended rule with exact paths/IDs. Escalate unresolved security/semantic differences; never weaken an invariant to make a test pass. The owner can explicitly approve new scope through a recorded decision. Vendor agent instructions are not enforcement; review, repository permissions and CI remain required.
