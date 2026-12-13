# ADR-001 — Generic Go backend foundation
Status: proposed for kickoff owner review, Go and generic REST/Kafka boundary already selected.

Context: independent backend with no ML or factory-specific dependency, external Kafka, future operations UI.

Decision: single Go module, standard net/http, compiled-in processors, ports/adapters, explicit bootstrap, modular monolith. Pin 1.27.5 initially. PostgreSQL/pgx, franz-go, schema validation and OTel/Prometheus introduced in dedicated PRs. Existing repository is public with master as its default branch; preserve both settings. Only foundation health endpoints implemented now.

Consequences: minimal dependencies, local verification without network; no real event processing until later PRs. Database reliability and authentication required before accepting production jobs. No license choice implied. Patch updates require review and synchronized version files/Dockerfile.

References: https://go.dev/doc/modules/layout ; https://go.dev/doc/devel/release ; https://docs.github.com/en/actions/tutorials/build-and-test-code/go
