# EW-PR03 — REST API & Contract

Status: implemented candidate on `feature/ew-pr03-rest-api` based on verified merged EW-PR02 master `23311be5ecabea284d3250af2af3ac7fc9015e90` (PR #6 merged, PR CI `49165979449` & master CI `49166156340` passed). Owner approved Decisions D, E, F, and G plus `golang-jwt/jwt/v5@v5.4.0` and `santhosh-tekuri/jsonschema/v6@v6.0.3` and recorded a non-production Q-F01 development exception. Live business routes remain off (`POST /api/v1/jobs` returns 404); ready for independent code review. No PR/merge/tag implied by this packet.

## Preconditions
PR02 accepted; D-02/03/04 reviewed. Verify current git status and base; preserve local/ignored files. Read root AGENTS and task router; record blockers before changing code.

## Requirement and context
R-01/R-03/R-11; C-03/04/06; ADR-007. Read [HTTP](../../contracts/http-api.md), [security](../../architecture/security.md), [draft API](../../design/draft/openapi-target.yaml), [configuration](../../design/configuration.md). only the relevant sections; consult actual component index/symbols. [QA plan](../../design/qualification.md).

## Implementation scope
Implement typed DTO, strict bounded JSON reader and schema validator (local refs, number fidelity), verified principal adapter + authorization policy, raw body fingerprint and idempotency contract, error mapping. Define narrow admission port and query contracts; use explicit isolated fake to test handler. Review external auth library/version and security tests. Keep live business route off; active OpenAPI health only.

## Expected touchpoints
internal/adapter/inbound/httpapi, internal/application, internal/config; schema fixtures; tests colocated; no DB or Kafka SDK. Paths proposed, create only necessary packages. No unrelated refactor or broad dependency change. Keep domain independent of adapters. Use typed errors, bounded timeouts, tests first for boundaries.

## Acceptance and handoff
Q-03A/B/C; make check, race, doccheck; fuzz strict parser with bounded resources; validate draft OpenAPI/examples, negative/auth matrix and no live POST. Report actual version, commands, pass/fail/skip and evidence; update actual paths/status/contracts/index and verification ledger. Use [delivery report](../templates/delivery-report.md). Do not mark functionality complete on mocks or design files. Revert only scoped changes if needed, preserve durable records for integration tests.

## Open environment decisions
Actual auth issuer/audience/roles and library choice; no external auth claims without integration evidence.
