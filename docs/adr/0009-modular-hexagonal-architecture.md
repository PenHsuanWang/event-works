# ADR-009 — Modular monolith with hexagonal module boundaries

Date: 2026-12-14 (Taipei). Status: owner-selected architecture direction, recorded in EW-DOC02 for independent review. The owner explicitly selected modular monolith with hexagonal architecture after considering independent ingress, egress and business development. This decision does not accept other proposed ADRs or authorize production rollout.

## Context and alternatives
Ingress/egress integration and business rules evolve at different rates; several business processors may coexist. Options: undifferentiated monolith, modular monolith with ports/adapters, independently deployed runtimes, or microservices with separate data ownership.

## Decision
- One Go module, repository, executable, composition root and initial deployment; modules independently developed and tested but released together. Scale the whole process initially.
- Consumer-owned narrow ports, inward imports, business processor isolation and explicit trusted compiled registration. REST ingress and external Kafka egress remain the scope; new protocols or external side effects require separate review.
- Application owns the durable job lifecycle, PostgreSQL transaction boundary and outbox; preserve C-04/C-05. No new broker, RPC, dynamic plugin or shared mutable business state.
- Canonical [dependency policy](../architecture/component-design.md), [extension rules](../design/modules.md) and [conformance specifications](../design/qualification.md).

## Consequences and evolution
A processor change requires rebuilding/redeploying the application; package isolation is not process isolation, independent release or independent scaling. Consider extraction only after measured resource contention, availability/release isolation or deployment policy justifies it. A separate reviewed ADR plus mixed-version/claim eligibility, transaction, security and rollback qualification is required before extraction. No speculative runtime packages.

Related: C-01/02/03/04/05/08, R-02/09/12, US-03, ADR-004 (compiled registry details remain proposed), EW-PR02. No implementation status is promoted.
