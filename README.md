# EventWorks

**REST in → business processing → Kafka out.**

EventWorks is a domain-agnostic Go backend designed to let external applications submit structured JSON, execute approved business logic and publish reliable business events to an externally managed Kafka cluster. The application is designed to own execution, persistence, retry policy and delivery evidence, so callers do not need Kafka credentials or knowledge of its transport details.

**Current status: Foundation default ON; PR02–PR06 durable business pipeline, operations APIs, and observability implemented behind explicit opt-in (`EVENTWORKS_BUSINESS_ENABLED=true`, default `false`).** Running the binary with default settings starts only the health/readiness HTTP server (`/api/v1/*`, `/metrics`, and `/debug/pprof/*` return `404`). Under explicit configuration (`EVENTWORKS_BUSINESS_ENABLED=true` + `EVENTWORKS_CONFIG_FILE`), authenticated REST admission, PostgreSQL durable execution/outbox, Kafka publication relay, scoped operations query/retry APIs, Prometheus metrics, OpenTelemetry tracing, and a separate protected diagnostic listener are available. Production deployment/SLOs (PR07) and web UI (PR08) remain planned/deferred. See [implementation status](docs/implementation-status.md) and [verification evidence](docs/verification.md). No production-readiness claim.

## Contents

[Product and use cases](#product-and-use-cases) · [Features](#features-and-implementation-status) · [Architecture](#system-architecture) · [Data flow](#data-flow-and-reliability) · [Technology](#technology-stack) · [Quick start](#quick-start) · [Configuration](#configuration) · [API](#api-reference) · [Codebase](#codebase-navigation) · [Extensions](#extension-guide) · [Development](#development-and-collaboration) · [Testing](#testing-and-verification) · [Roadmap](#roadmap-and-release-gates) · [Documentation](#documentation-and-governance)

## Product and use cases

The target product separates input integration, business rules and event delivery. Its users include API integrators, business developers, operators, infrastructure/security administrators and external Kafka consumers.

| Example use case (target) | How EventWorks is intended to help |
|---|---|
| Business decision processing | Apply a trusted, deterministic business rule to submitted data. |
| Data transformation | Validate and transform structured fields into an approved output schema. |
| Application integration | Bridge a REST-based client to Kafka-based downstream consumers. |
| Event generation | Attach stable event identity and delivery metadata to business results. |
| External prediction results | Accept a result produced elsewhere as ordinary JSON and apply business logic; no ML platform dependency. |

The MVP is not a Kafka broker/controller, consumer runtime, ML platform, data lake, streaming engine, generic DAG orchestrator or dynamic plugin host. It selects one trusted compiled processor per named, versioned pipeline. New protocols, output destinations or external HTTP enrichment require separate scope review. See [product vision and requirements](docs/product/vision.md), [user stories](docs/product/user-stories.md) and [use cases](docs/product/use-cases.md).

## Features and implementation status

The table is a navigation summary, not release certification. Implemented means code exists; configured means artifacts exist but qualification may remain open; planned and deferred do not mean usable.

| Capability | Status | Work package |
|---|---|---|
| Go HTTP runtime, health/readiness, environment bind address, JSON logs, signal handling and HTTP shutdown | Implemented | PR01 |
| Make build/test tooling, basic GitHub Actions CI, documentation checker | Available | PR01 / DOC01 |
| Non-root Docker image definition and loopback-only Compose | Configured; runtime qualification pending | PR01 |
| Domain invariants, versioned processor registry, reference pass-through and transform | Implemented (merged PR #6) | PR02 |
| Architecture import/conformance tests (`Q-ARCH-01`–`07`) | Implemented across domain, application, processors, HTTP/auth/schema, PostgreSQL, Kafka, and telemetry | PR02–06 |
| Authenticated REST, authorization, strict JSON and Draft 2020-12 schema validation | Implemented (merged PR #7; gated activation in PR05, default OFF => `404`) | PR03–05 |
| Durable job admission, scoped idempotency, PostgreSQL, worker leases/fencing and atomic result/outbox | Implemented (merged PR #8; real PG 16.13 verified) | PR04 |
| Kafka producer (`franz-go`), immutable event, ACK receipt, publication retry/recovery and gated activation | Implemented (merged PR #9 `ad22238`; real Kafka 3.9.0 verified at `29640a4`; default OFF; latest-HEAD Kafka rerun & container rebuild pending) | PR05 |
| Scoped operations query/payload/timeline/pipeline/publication/overview/runtime APIs, audited retries, Prometheus metrics, OTel tracing, and separate protected diagnostics | Implemented (PR06 candidate; real PG 16.13 + HTTP + Prometheus/OTLP Q-06A/B verified; default OFF; latest-HEAD Kafka & container rebuild pending) | PR06 |
| Retention, capacity limits, redaction and access control | Core admission capacity/redaction/authz implemented (PR03–05); Z-1 dev/staging no-purge + backup/restore runbook (PR07-A); production retention approval remains a release blocker | PR03–07 |
| VM/Kubernetes deployment, migration CLI, offline conformance, and stdlib load harness | PR07-A configured & offline-verified (`eventworks migrate`, `compose*.yaml`, `deploy/kubernetes/`, `tools/loadgen`, runbooks); PR07-B live container/K8s/external-infra/load qualification pending authorized infrastructure | PR07 |
| Browser operations UI | Deferred | PR08 |

The complete requirement catalog (R-01–R-12) lives in the [vision](docs/product/vision.md); detailed status/evidence lives in [implementation status](docs/implementation-status.md). Foundation basic CI has passed, but real container/shutdown qualification is still outstanding.

## System architecture

### 1. System context and container view (target)

EventWorks uses a **modular monolith with hexagonal architecture (ports and adapters)**, selected in [ADR-009](docs/adr/0009-modular-hexagonal-architecture.md). Start with one Go module, one executable, one process and one deployment/replica. Independently develop and test modules, then build and release together.

```mermaid
flowchart LR
  C[REST clients] -->|JSON| H
  U[Operator / future UI] -->|Authorized HTTP| H
  subgraph EW[EventWorks - single deployable]
    H[HTTP inbound adapter] --> A[Application use cases]
    A --> W[Execution worker]
    W --> P[Processor port / registry]
    P --> PA[Processor A]
    P --> PB[Processor B]
    W --> T[Atomic result + outbox]
    A --> S[PostgreSQL adapter]
    T --> S
    R[Outbox relay] --> S
    R --> K[Kafka adapter]
  end
  S --> D[(Application PostgreSQL)]
  K --> B[External Kafka]
  B --> X[External consumers]
```

The worker and relay are in-process responsibilities, not separate microservices. PostgreSQL holds application-owned durable state; Kafka is provisioned and managed externally. No extra internal message broker is required. A future runtime split requires a separate reviewed decision and measured justification, mixed-version compatibility and recovery evidence. See [HLD](docs/architecture.md), [deployment design](docs/design/deployment.md) and [security](docs/architecture/security.md).

### 2. Source-code dependency view (target)

Arrows below mean **imports/dependencies**, not runtime data flow. The application defines narrow consumer-owned ports. Concrete implementations depend on the contracts, never the reverse. Bootstrap is the composition root.

```mermaid
flowchart TD
  B[Bootstrap] --> H[HTTP adapter]
  B --> P1[Processor A]
  B --> P2[Processor B]
  B --> PG[PostgreSQL adapter]
  B --> K[Kafka adapter]
  B --> A
  H --> A[Application / ports]
  P1 --> A
  P2 --> A
  PG --> A
  K --> A
  A --> D[Pure domain / invariants]
```

Concrete processors do not import siblings, adapters or bootstrap; inbound and outbound adapters do not directly import one another. No transport/SQL/Kafka SDK in the core. The full import policy and package ownership are in [LLD / component design](docs/architecture/component-design.md) and [module specification](docs/design/modules.md).

## Data flow and reliability

### 3. Durable job lifecycle (target, not executable today)

```mermaid
sequenceDiagram
  participant C as REST client
  participant A as Admission
  participant D as PostgreSQL
  participant W as Worker / processor
  participant R as Outbox relay
  participant K as External Kafka
  C->>A: Authenticated JSON + idempotency key
  A->>D: Validate scope, persist job and pinned revision
  D-->>A: Confirmed commit
  A-->>C: 202 + job ID
  W->>D: Claim with lease and fence
  D-->>W: Immutable job snapshot
  Note over W: Execute approved processor
  W->>D: Atomic fenced result + outbox
  R->>D: Claim immutable outbox record
  D-->>R: Event ID, bytes, topic and key
  R->>K: Publish
  K-->>R: Broker ACK
  R->>D: Fenced receipt + COMPLETED
```

Target guarantees and boundaries:

- HTTP 202 means **confirmed durable admission**, not completed processing or delivered event. Scoped idempotency prevents duplicate job admission; conflicting input is rejected.
- Workers use bounded claims, leases and fencing. Accepted jobs retain the exact processor/pipeline revision. Processing and publication retry are separate.
- Result and outbox commit atomically; retries reuse the same event identity and immutable publication bytes. Kafka ACK is recorded before completion and does not prove consumer processing.
- Delivery is at-least-once in design, within bounded retry/recovery policy; a crash between broker ACK and SQL receipt can cause duplicates. Consumers deduplicate by event ID. No exactly-once or unconditional eventual-delivery promise; exhausted/permanent failures remain visible.
- Proposed business activation stays disabled until the integrated durability and publication gates are met. Do not expose a stub accepting jobs.

See [job persistence](docs/contracts/job-persistence.md), [execution/recovery](docs/design/execution.md), [event contract](docs/contracts/event.md) and [Kafka integration](docs/design/kafka-integration.md).

## Technology stack

| Area | Current / intended technology |
|---|---|
| Runtime | Go, exact version in [.go-version](.go-version); stdlib HTTP and slog |
| Build | GNU Make, Go toolchain, CGO-disabled application binary |
| Interface | REST JSON; [active OpenAPI](api/openapi.yaml) 3.1 (`v0.3.0`: Foundation health default; 13 gated `/api/v1/*` method+path routes across 12 paths) |
| Auth & Schema | `golang-jwt/jwt/v5` (JWT/JWKS) and `santhosh-tekuri/jsonschema/v6` (local Draft 2020-12) |
| Persistence | PostgreSQL 16+ with `jackc/pgx/v5` (`pgxpool`) and reviewed versioned SQL migrations (`migrations/0001–0005`) |
| Publication | External Kafka (producer-only) with `twmb/franz-go` (`pkg/kgo`, `pkg/sasl/{plain,scram}`) |
| Deployment | Docker/Compose definition exists; VM/Kubernetes app-only deployment planned (PR07) |
| Telemetry | JSON logs (`slog`), Prometheus (`client_golang v1.25.0`), OpenTelemetry (`otel v1.48.0` OTLP/HTTP), separate protected diagnostics listener (`internal/adapter/outbound/telemetry`) |
| UI | Deferred, separate design approval (PR08) |
| Engineering | GitHub PRs, Actions, doccheck, specification-driven work packages |

The current [go.mod](go.mod) and source are authoritative for installed dependencies. Do not introduce enterprise-specific SDKs or infrastructure provisioning.

## Quick start

These commands target the current health-only Foundation, on a Unix-like shell (Linux/macOS/WSL). No PostgreSQL, Kafka or credentials are required. Do not expose this unauthenticated service to external networks.

**Prerequisites:** Git, Go matching `.go-version` (currently 1.27.5), GNU Make and curl. Race tests additionally need CGO and a compatible C compiler. Docker Engine and Compose v2 are optional.

### Clone, check and run

```bash
git clone https://github.com/PenHsuanWang/event-works.git
cd event-works
git switch master
cat .go-version
go version
make check
make run
```

Keep the server running in the first terminal. In a second terminal:

```bash
curl -i http://127.0.0.1:8080/healthz
curl -i http://127.0.0.1:8080/readyz
```

Expected HTTP 200 responses: `{"status":"ok"}` and `{"status":"ready"}`. Stop the server with Ctrl-C. Readiness is only HTTP runtime readiness.

Alternatively build and run the binary:

```bash
make build
./bin/eventworks
```

### Run with Docker Compose (optional)

Stop any local server using port 8080 first.

```bash
docker compose config --quiet
docker compose up -d --build
docker compose ps
docker compose logs eventworks
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
docker compose down
```

Compose starts only EventWorks, not PostgreSQL or Kafka. The container is configured non-root, read-only, with dropped capabilities and loopback host publication. See [runtime operations](docs/operations/runtime.md). These commands describe the configured execution path; consult the evidence ledger for actual qualification.

### Troubleshooting

| Symptom | Check |
|---|---|
| Go version mismatch / build failure | Match `.go-version`, `go.mod` and CI; use the exact toolchain. |
| Address already in use | Stop the existing local server/container or select an unused local port. |
| Connection refused | Check the process/Compose status, bind address and logs; ensure the correct host port. |
| Job endpoint returns 404 | Expected: no business endpoints in Foundation. |
| Race test cannot start | Check CGO and C compiler; record unavailable checks, never report them as passed. |

## Configuration

| Implemented variable | Default (local) | Meaning |
|---|---|---|
| `EVENTWORKS_HTTP_ADDR` | `127.0.0.1:8080` | TCP listen address, host:port; port 1–65535. |
| `EVENTWORKS_BUSINESS_ENABLED` | `false` | Must be explicitly `true` to enable business routes, workers, and Kafka relay. |
| `EVENTWORKS_CONFIG_FILE` | *(required when business enabled)* | Path to strict UTF-8 JSON business config file (<= 1 MiB); see [business-config.example.json](docs/design/draft/business-config.example.json). |
| `EVENTWORKS_DATABASE_DSN` | *(from config file)* | Optional explicit override for PostgreSQL DSN (secret; `sslmode=verify-full` required in governed profiles). |
| `EVENTWORKS_KAFKA_BOOTSTRAP_SERVERS` | *(from config file)* | Optional explicit comma-separated Kafka bootstrap broker override. |
| `EVENTWORKS_KAFKA_CLIENT_ID` | *(from config file)* | Optional explicit Kafka client ID override. |
| `EVENTWORKS_KAFKA_SASL_USERNAME` / `EVENTWORKS_KAFKA_SASL_PASSWORD` | *(from config file)* | Optional explicit Kafka SASL credential overrides (secrets). |
| `EVENTWORKS_CURSOR_SIGNING_SECRET` | *(from config file)* | Optional explicit `>= 32B` HMAC-SHA256 cursor signing secret override (secret). |
| `EVENTWORKS_DIAGNOSTICS_AUTH_TOKEN` | *(from config file)* | Optional explicit `>= 32B` diagnostic listener Bearer token override (secret). |
| `EVENTWORKS_OTLP_ENDPOINT` | *(from config file)* | Optional explicit OTLP/HTTP trace exporter endpoint override. |

```bash
EVENTWORKS_HTTP_ADDR=127.0.0.1:9090 make run
# In another terminal:
curl -fsS http://127.0.0.1:9090/healthz
```

[.env.example](.env.example) is a reference only; the Go process reads exported environment variables and does not auto-load a dotenv file. Compose explicitly sets the container bind to `:8080` and publishes `127.0.0.1:8080:8080`; the local override above does not change that mapping. Invalid configuration or a bind error stops startup. Never commit credentials, real payloads or employer-owned data. See [configuration design](docs/design/configuration.md) and validated synthetic [business-config.example.json](docs/design/draft/business-config.example.json) (YAML [profile.example.yaml](docs/design/draft/profile.example.yaml) remains review-only draft).

## API reference

The current transport contract is [api/openapi.yaml](api/openapi.yaml).

| Method | Route | Current behavior |
|---|---|---|
| GET | `/healthz` | 200, JSON status ok (dependency-independent) |
| HEAD | `/healthz` | 200, no response body |
| GET | `/readyz` | 200 ready or 503 not_ready (business mode reflects PostgreSQL & shared capacity gate) |
| HEAD | `/readyz` | Same status as GET, no response body |
| POST | `/api/v1/jobs` | 404 in default Foundation mode; authenticated durable admission (202/200/409) when `EVENTWORKS_BUSINESS_ENABLED=true` |
| GET | `/api/v1/jobs`, `/api/v1/jobs/{id}`, `/input`, `/result`, `/events`, `/pipelines`, `/publications`, `/publications/{id}`, `/overview`, `/runtime/status` | 404 in default Foundation mode; authenticated scoped operations queries when `EVENTWORKS_BUSINESS_ENABLED=true` (see [api/openapi.yaml](api/openapi.yaml)) |
| POST | `/api/v1/jobs/{id}/retry`, `/api/v1/publications/{id}/retry` | 404 in default Foundation mode; authenticated audited phase-specific retries when `EVENTWORKS_BUSINESS_ENABLED=true` |

### Future business submission (illustrative contract only)

The proposed job API accepts an authorized named pipeline, JSON payload and scoped idempotency key. Clients cannot choose an arbitrary topic, processor version or destination. Example body from the [HTTP contract](docs/contracts/http-api.md):

```json
{
  "pipeline": "default-transform",
  "payload": {"entity_id": "demo-01", "value": 92.5},
  "metadata": {"correlation_id": "demo-correlation"}
}
```

Target response on a newly admitted job is 202 with job ID and status URL after confirmed commit. Planned queries cover jobs, inputs/results, events, pipelines, publications, overview and runtime status; authorized processing/publication retry are distinct controls. See the [HTTP contract](docs/contracts/http-api.md) and [draft OpenAPI](docs/design/draft/openapi-target.yaml) for the complete proposed surface; neither activates a route. Authentication and exact behavior remain subject to work-package gates.

## Codebase navigation

Current major paths (not an exhaustive tree):

```text
cmd/eventworks/main.go               Process entry, signals, exit
internal/bootstrap/                  Composition root, Foundation & gated business runtime, E2E/drain/isolation tests
internal/config/                     Typed env/strict-JSON config & HTTP/JWT/PG/Kafka/runtime validation
internal/adapter/inbound/httpapi/    Health/readiness router, admission, operations query & audited retry handlers
internal/adapter/inbound/authjwt/    JWT Bearer verifier & bounded HTTPS JWKS adapter
internal/adapter/outbound/schema/    Local-only JSON Schema Draft 2020-12 compiler & validator
internal/adapter/outbound/postgres/  PostgreSQL 16+ persistence, migrations, T1–T9 store & scoped operations projections
internal/adapter/outbound/kafka/     Producer-only franz-go Kafka outbound adapter
internal/adapter/outbound/telemetry/ Prometheus metrics, OpenTelemetry OTLP/HTTP tracer & separate protected diagnostics listener
internal/domain/                     Pure identities, errors, job/publication state machine
internal/application/                Ports, strict JSON, immutable ProcessorRegistry, execution/, publication/, operations/
internal/processor/passthrough/      Reference pass-through processor and tests
internal/processor/transform/        Reference transform processor and tests
internal/archtest/                   Executable ADR-009 dependency conformance tests
migrations/                          Embedded versioned PostgreSQL SQL migrations (0001–0005)
schemas/                             Approved synthetic reference JSON Schemas (Draft 2020-12)
api/openapi.yaml                     Active HTTP contract v0.3.0 (Foundation health + 13 gated PR05–PR06 method+path routes across 12 /api/v1/* paths)
tools/doccheck/                      Documentation checker/tests
docs/                                Canonical engineering knowledge
.github/workflows/                   Basic CI and manual qualification
Makefile, Dockerfile, compose.yaml   Build / runtime configuration
```

Target additions (not present yet; create only when needed):

```text
deploy/kubernetes/                   App-only deployment (PR07)
web/                                 Deferred operations UI (PR08)
```

Go unit tests live beside their packages. Use the [component map and import policy](docs/architecture/component-design.md) for responsibilities, [code navigation](docs/agent/code-navigation.md) and [component index](docs/agent/component-index.json) for actual paths/symbols vs planned targets. Avoid empty scaffolding or speculative shared utilities.

## Extension guide

These are **target engineering procedures**, not an available plugin API.

### Add a business processor

1. Identify the requirement, pipeline and input/output semantics; review the relevant work package and [processor contract](docs/contracts/processor-pipeline.md).
2. Implement an independent cohesive package under `internal/processor/` using the application-owned port. Keep business rules deterministic, concurrency-safe, cancellation-aware and side-effect-free; preserve JSON numeric semantics and data ownership.
3. Add colocated tests for success, invalid inputs, version behavior, cancellation and data ownership. Do not import sibling concrete processors or infrastructure.
4. Define approved processor ID/version, schema and pipeline configuration; bootstrap explicitly registers and freezes the registry.
5. Verify relevant Q-ARCH and contract gates. Existing processors and unrelated HTTP/SQL/Kafka logic should not change unless a shared contract change is separately reviewed.
6. Rebuild and deploy the single executable. Pinned old jobs must never silently switch to a new processor version.

Illustrative interface (not yet a Go symbol):

```go
type Processor interface {
    Process(ctx context.Context, in ProcessInput) (ProcessResult, error)
}
```

### Add or replace an integration adapter

An inbound adapter maps protocol requests and verified identity into application commands; it does not call SQL, Kafka or concrete processors. An outbound adapter implements a narrow consumer-owned port and keeps driver types/errors inside its own package. Use constructor injection and bootstrap wiring, isolated contract tests and real dependency qualification as appropriate. New protocols or destinations require explicit scope approval; REST ingress and external Kafka egress remain the product boundary.

See [module extension rules](docs/design/modules.md), [dependency policy](docs/architecture/component-design.md) and [ADR-009](docs/adr/0009-modular-hexagonal-architecture.md).

## Development and collaboration

Human developers start here and at [CONTRIBUTING](CONTRIBUTING.md). Coding agents start at [AGENTS.md](AGENTS.md) and the [task router](docs/agent/task-router.md). Both use the same canonical design and contracts.

### Engineering principles

- Keep one Go module and modular monolith; domain independent of infrastructure; ports owned by consumers; explicit composition root. No direct cross-implementation imports.
- Favor small cohesive packages, typed errors, context cancellation, deterministic tests, bounded resources and least privilege. Reuse existing abstractions before creating new ones.
- Preserve durable admission, atomic result/outbox, stable event identity and separate retries. No fake success, silent data loss, invented test evidence or unapproved architectural scope.
- Use synthetic fixtures, never publish secrets, internal enterprise details or real customer/manufacturing data. Preserve local/ignored files; no destructive cleanup.
- Coordinate shared ports, schemas, migrations, registry/config and go.mod through a designated integration owner. Independent module development is not independent deployment.

Canonical rules: [constitution](docs/constitution.md), [ADRs](docs/adr/README.md), [engineering workflow](docs/engineering/development.md).

### Specification-driven change loop

Requirements (R/US/UC) → HLD/LLD/ADR and semantic contracts → approved work package with testable acceptance → scoped code and tests → verification evidence → PR and review → update canonical documentation.

Before changing code, identify the base SHA, requirement/contract IDs, scope, non-goals, owned paths, acceptance checks and unresolved decisions. Review actual code, not only design sketches. Parallel workstreams can own inbound, individual processor packages, persistence or publication separately; agree on shared contract versions and review touchpoints before implementation. Do not infer that merging a design accepts all candidate defaults.

### Git workflow

From a clean worktree (inspect and preserve any local changes before switching branches):

```bash
git status --short --branch
git switch master
git pull --ff-only origin master
git rev-parse HEAD
git switch -c feature/ew-pr02-domain
# Example branch only; use the approved work package.
# Implement, add tests, update affected documents.
make check
make race
go run ./tools/doccheck
git diff --check
git status --short
```

Review the actual diff, stage only intended files, commit using a descriptive Conventional Commit-style message and push the feature branch. Open a PR targeting master with scope, requirement IDs, exact test evidence, known limitations and rollback notes. Use the [delivery report](docs/engineering/templates/delivery-report.md). Squash merge is recommended after review/owner authorization; do not merge or tag without authorization.

### Repository governance

As verified on 2026-12-14, the active default-branch ruleset requires PRs and linear history, blocks non-fast-forward updates and deletion, has no bypass actors and requires zero approving reviews. CI status checks and conversation resolution are **not mandatory GitHub gates** by owner choice. GitHub lists merge/squash/rebase, but linear history excludes ordinary merge commits; prefer squash. CI still runs on PRs and master pushes. A failed/blocked check can be merged only under the engineering policy of explicit owner exception with reason, evidence and follow-up; it is never a PASS. GitHub does not technically enforce this manual policy. See [GitHub setup](docs/github-setup.md) for the verified settings and [CONTRIBUTING](CONTRIBUTING.md) for collaboration details.

## Testing and verification

| Command | Purpose |
|---|---|
| `make fmt` / `make fmt-check` | Format / check cmd and internal Go files |
| `make vet` | Go static checks |
| `make test` | All Go tests, uncached |
| `make race` | All Go race tests; CGO/compiler required |
| `make build` | Build bin/eventworks |
| `make check` | fmt-check, vet, test and build |
| `make tidy` | Module maintenance; review resulting dependency changes |
| `go run ./tools/doccheck` | Structural documentation checks, not semantic validation |
| `go test ./internal/...` | Focused package test scope |

If editing checker code, separately check its formatting with `gofmt -l tools/doccheck` (Makefile formatting scope excludes it). CI [go-check](.github/workflows/ci.yml) checks exact toolchain/module hygiene and runs make check; repository knowledge tests run through go test. [Manual Qualification](.github/workflows/qualification.yml) runs race/container smoke; no mandatory CI status gate is configured. Real live drain, container evidence and later DB/Kafka/fault/load tests are separate qualification gates. Mocks do not demonstrate real integration. See [QA design and Q-ARCH IDs](docs/design/qualification.md), [verification map](docs/agent/verification-map.md), [evidence ledger](docs/verification.md). Record actual commit, environment, commands, results and skips.

## Roadmap and release gates

| Stage | Work packages | Scope |
|---|---|---|
| M0 Foundation | PR01, DOC01, DESIGN01, DOC02, DOC03 | Runtime foundation and engineering knowledge; qualification still pending |
| M1 Core / admission | PR02–04 | Domain, reference processors, REST contract and durable persistence |
| M2 Delivery | PR05 | Real Kafka delivery, receipt, recovery and integrated activation |
| M3 Operations | PR06–07 | Observability, ops API, VM/K8s and production qualification |
| Optional UI | PR08 | Deferred browser operations portal |

Next implementation after EW-PR06 review/merge is [EW-PR07](docs/engineering/work-packages/ew-pr07.md) (VM/Kubernetes deployment, physical retention, and production qualification), subject to closing outstanding container and real Kafka qualification gates. No production release until actual governed integration, container qualification, and agreed security, recovery and performance gates; no invented capacity or SLO claims. The [roadmap](docs/roadmap.md) is authoritative for sequencing and [decision register](docs/design/decisions.md) for open decisions.

## Documentation and governance

| I want to understand... | Start here |
|---|---|
| Product requirements / actors / scenarios | [Vision](docs/product/vision.md), [stories](docs/product/user-stories.md), [use cases](docs/product/use-cases.md) |
| Architecture and dependencies | [HLD](docs/architecture.md), [LLD](docs/architecture/component-design.md), [detailed design](docs/design/README.md) |
| API, processor, persistence and event semantics | [HTTP](docs/contracts/http-api.md), [processor](docs/contracts/processor-pipeline.md), [job](docs/contracts/job-persistence.md), [event](docs/contracts/event.md) |
| Architecture decisions and rules | [Constitution](docs/constitution.md), [ADR register](docs/adr/README.md) |
| Security, recovery and deployment | [Security](docs/architecture/security.md), [reliability](docs/architecture/reliability.md), [operations](docs/operations/runtime.md), [deployment](docs/design/deployment.md) |
| How to contribute and review | [CONTRIBUTING](CONTRIBUTING.md), [engineering workflow](docs/engineering/development.md), [roadmap](docs/roadmap.md) |
| Actual behavior and test evidence | [Implementation status](docs/implementation-status.md), [verification](docs/verification.md), [active OpenAPI](api/openapi.yaml) |
| Agent collaboration | [AGENTS](AGENTS.md), [agent compatibility](docs/agent/compatibility.md) |
| All documents | [Documentation index](docs/README.md) |

README is a human-oriented summary; update affected summaries and diagrams when the canonical product/architecture/status changes. Do not duplicate the entire design. Constitution and accepted ADRs govern intended behavior; active contracts, code/tests and scoped evidence describe actual behavior. Resolve drift explicitly.

**License and security:** the repository is public, but no license has been selected; public visibility is not an open-source license grant. Do not commit employer IP, credentials or real data. Do not enable paid resources, change visibility or deploy to production without authorization. No production-readiness claim.
