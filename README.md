# EventWorks

A domain-agnostic Go backend for **REST in → process → Kafka out**. This kickoff is a runnable HTTP foundation only. It does not accept jobs or send Kafka events yet.

## Quick start
Install Go 1.27.5 and GNU Make (or use equivalent commands on Windows). Run:

```sh
make check
make run
# in another terminal:
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
```

Expected health: `{"status":"ok"}`; readiness: `{"status":"ready"}`. Readiness means the HTTP foundation can serve requests, not that Kafka or PostgreSQL are configured. `POST /api/v1/jobs` returns 404 by design. Default bind is loopback; `EVENTWORKS_HTTP_ADDR` overrides it. Stop with Ctrl-C. Optional: `make race` (requires C compiler/CGO), `docker compose up --build` and `docker compose down`. Container uses non-root user, binds inside container to :8080 and publishes only loopback. Do not expose this unauthenticated foundation to external networks.

## Design
- [Architecture](docs/architecture.md)
- [Roadmap](docs/roadmap.md)
- [GitHub setup guide](docs/github-setup.md)
- [Kickoff review/agent prompt](docs/ew-pr01.md)
- [ADR-001](docs/adr/0001-foundation.md)
- [Verification](docs/verification.md)

Go module path is `github.com/PenHsuanWang/event-works`; keep it aligned with the existing repository. No license has been selected; do not treat this as open source until the owner selects a license and verifies employer/IP obligations. The existing remote is public and empty at preparation time. This package has not been pushed; review for secrets and employer-owned IP before publishing.
