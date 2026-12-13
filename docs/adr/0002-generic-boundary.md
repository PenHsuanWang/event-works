# ADR-002 — Domain-agnostic application boundary
Date: 2026-12-14. Status: selected direction (owner discussions); this record consolidates it.

Context: initial ML-specific application was generalized before implementation. Kafka is already managed externally. The core must be reusable across industries and callers.

Options: ML-specific service; simple HTTP/Kafka bridge; generic processing application; full workflow platform. Decision: generic Go processing application, REST JSON submission and Kafka event output, business logic between. Application-owned persistence and ops interface permitted; no mandatory EBM/ML/MES/EAP/E3 or internal stores. Broker/admin/consumer runtime excluded. Future external APIs may be introduced only as separately approved extension, not core requirement.

Consequences: domain models carry generic payloads; external systems integrate through contract; no arbitrary topic or external dependency in core. Product scope narrower than a DAG platform. R-01/R-02/R-05; C-01–03.
