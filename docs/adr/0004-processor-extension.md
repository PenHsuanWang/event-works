# ADR-004 — Compiled-in processor extension
Date: 2026-12-14. Status: proposed for PR02.

Context: multiple business cases need reusable runtime without general workflow platform complexity. Options: hard-coded single logic, compiled registry, runtime scripting/dynamic plugin, DAG engine. Proposal: compiled implementations with narrow consumer-owned interface, registry keyed by ID/version, one processor per approved pipeline; pass-through and deterministic transform as references. Configuration selects a registered version and approved topic, never arbitrary code or destination. Freeze immutable revision at durable admission. No external side effects in MVP.

Consequences: custom logic requires new build and version retention; predictable tests, security and recovery. Old version unavailable means visible block; no silent upgrade. Exact interface/types decided PR02, schema/versioning PR03. R-02; C-02/03.
