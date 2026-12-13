# Future Operations Portal (deferred)

Status: planned PR08, not part of backend kickoff or backend MVP gate. React/TypeScript/Vite candidate, TanStack Query for server state, charts as needed. Prefer logical frontend/backend separation; optional Go embed distribution vs independent static deployment decided later. No frontend dependencies now.

| View | User goal | Backend dependency |
|---|---|---|
| Overview | throughput, backlog, errors, latency | authorized overview/read API |
| Pipelines | active processor/schema/revision and approved output | read-only pipeline list |
| Jobs | filter history, status/timeline, failure class | cursor-paged jobs and detail |
| Input/result | inspect permitted payload and processed output | restricted input/result routes, retention/redaction |
| Publications | event identity, topic/partition/offset/ACK, retry | publication query and authorized replay |
| System | runtime/dependency health and version | safe runtime status; link to infra dashboards |

Read-only first; controls require explicit confirmation, role and idempotent semantics, show audit result not optimistic completion. Never expose secrets or direct DB/broker access. Clearly distinguish accepted, processing, pending and completed; handle inaccessible, expired, empty, loading and failed states. Poll first, SSE later if justified; reconnect fetches authoritative snapshot. Grafana for infrastructure metrics, portal for application operations; avoid duplicating monitoring platform. UI tests use synthetic events and real API contract; no mock-only production acceptance.
