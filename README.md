# EventWorks

A domain-agnostic Go backend for **REST in → process → Kafka out**. The current foundation serves HTTP health endpoints only; jobs, database, processors and Kafka delivery are planned. See [implementation status](docs/implementation-status.md) for evidence, [product vision](docs/product/vision.md) for target scope and [documentation index](docs/README.md) for all design and engineering documents.

## Quick start
Install the version in `.go-version` (currently Go 1.27.5) and GNU Make; run `make check`, `make race` (C compiler/CGO required), then `make run`. In another terminal:

```sh
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
```

Expect `{"status":"ok"}` and `{"status":"ready"}`. Readiness means foundation HTTP runtime only. `POST /api/v1/jobs` returns 404 by design. Default bind is loopback; `EVENTWORKS_HTTP_ADDR` overrides it. Stop with Ctrl-C. Optional container smoke: `docker compose up --build` then `docker compose down`. Container config is non-root and publishes on loopback. Do not expose this unauthenticated foundation externally.

## Develop
Read [AGENTS.md](AGENTS.md) for shared coding-agent rules, [CONTRIBUTING.md](CONTRIBUTING.md) for contribution policy and [roadmap](docs/roadmap.md) for work packages. Run `go run ./tools/doccheck` to validate documentation index and entry files after applying EW-DOC01. See [agent compatibility](docs/agent/compatibility.md) for other tools. Repository is public; no license has been selected. Do not commit employer IP, secrets or real data. No production-readiness claim.
