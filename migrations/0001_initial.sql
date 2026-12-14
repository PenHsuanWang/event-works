-- EW-PR04 Initial Durable Job Runtime & Atomic Outbox Schema (PostgreSQL 16+)
-- Application-owned schema: eventworks
-- Executed exclusively by the dedicated migration role; runtime role must not hold DDL or ownership privileges.

CREATE SCHEMA IF NOT EXISTS eventworks;

CREATE TABLE IF NOT EXISTS eventworks.schema_migrations (
    version INTEGER PRIMARY KEY CHECK (version > 0),
    name TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 128),
    checksum CHAR(64) NOT NULL CHECK (checksum ~ '^[0-9a-f]{64}$'),
    applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Immutable pipeline revision snapshots. Once persisted, a (pipeline_id, revision)
-- row is never overwritten; accepted jobs pin their exact historical revision.
CREATE TABLE IF NOT EXISTS eventworks.pipeline_revisions (
    pipeline_id TEXT NOT NULL CHECK (char_length(pipeline_id) BETWEEN 1 AND 128),
    revision TEXT NOT NULL CHECK (char_length(revision) BETWEEN 1 AND 64),
    digest CHAR(64) NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    processor_id TEXT NOT NULL CHECK (char_length(processor_id) BETWEEN 1 AND 128),
    processor_version TEXT NOT NULL CHECK (char_length(processor_version) BETWEEN 1 AND 64),
    input_schema_id TEXT NOT NULL CHECK (char_length(input_schema_id) BETWEEN 1 AND 128),
    input_schema_digest CHAR(64) NOT NULL CHECK (input_schema_digest ~ '^[0-9a-f]{64}$'),
    input_schema_bytes BYTEA NOT NULL CHECK (octet_length(input_schema_bytes) > 0),
    output_schema_id TEXT NOT NULL CHECK (char_length(output_schema_id) BETWEEN 1 AND 128),
    output_schema_digest CHAR(64) NOT NULL CHECK (output_schema_digest ~ '^[0-9a-f]{64}$'),
    output_schema_bytes BYTEA NOT NULL CHECK (octet_length(output_schema_bytes) > 0),
    additional_schemas JSONB NOT NULL DEFAULT '{}'::jsonb,
    event_type TEXT NOT NULL CHECK (char_length(event_type) BETWEEN 1 AND 128),
    event_schema_version TEXT NOT NULL CHECK (event_schema_version = '1.0'),
    event_source TEXT NOT NULL CHECK (event_source = 'event-works'),
    topic TEXT NOT NULL CHECK (char_length(topic) BETWEEN 1 AND 249),
    key_field TEXT NOT NULL CHECK (char_length(key_field) BETWEEN 1 AND 128),
    max_processing_attempts INTEGER NOT NULL CHECK (max_processing_attempts >= 1),
    processing_deadline_seconds INTEGER NOT NULL CHECK (processing_deadline_seconds >= 1),
    max_publication_attempts INTEGER NOT NULL CHECK (max_publication_attempts >= 1),
    publication_deadline_seconds INTEGER NOT NULL CHECK (publication_deadline_seconds >= 1),
    max_result_bytes BIGINT NOT NULL CHECK (max_result_bytes >= 1),
    max_event_value_bytes BIGINT NOT NULL CHECK (max_event_value_bytes >= 1),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (pipeline_id, revision)
);

-- Mutable pipeline activation pointer separated from immutable revision contents.
CREATE TABLE IF NOT EXISTS eventworks.pipeline_activations (
    pipeline_id TEXT PRIMARY KEY CHECK (char_length(pipeline_id) BETWEEN 1 AND 128),
    active_revision TEXT NOT NULL CHECK (char_length(active_revision) BETWEEN 1 AND 64),
    enabled BOOLEAN NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (pipeline_id, active_revision)
        REFERENCES eventworks.pipeline_revisions (pipeline_id, revision)
        ON DELETE RESTRICT
        ON UPDATE RESTRICT
);

-- Durable jobs with explicit (principal_issuer, principal_subject) ownership,
-- exact BYTEA payload preservation, DB-authoritative leases, and monotonic fences.
CREATE TABLE IF NOT EXISTS eventworks.jobs (
    id TEXT PRIMARY KEY CHECK (char_length(id) BETWEEN 1 AND 128),
    principal_issuer TEXT NOT NULL CHECK (char_length(principal_issuer) BETWEEN 1 AND 256),
    principal_subject TEXT NOT NULL CHECK (char_length(principal_subject) BETWEEN 1 AND 256),
    pipeline_id TEXT NOT NULL CHECK (char_length(pipeline_id) BETWEEN 1 AND 128),
    pipeline_revision TEXT NOT NULL CHECK (char_length(pipeline_revision) BETWEEN 1 AND 64),
    input_bytes BYTEA NOT NULL CHECK (octet_length(input_bytes) >= 2),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    correlation_id TEXT NOT NULL CHECK (char_length(correlation_id) BETWEEN 1 AND 128),
    status TEXT NOT NULL CHECK (
        status IN (
            'ACCEPTED',
            'PROCESSING',
            'PROCESS_RETRYING',
            'PROCESSING_FAILED',
            'PUBLISH_PENDING',
            'PUBLISH_RETRYING',
            'PUBLISH_FAILED',
            'COMPLETED'
        )
    ),
    process_attempt_total INTEGER NOT NULL DEFAULT 0 CHECK (process_attempt_total >= 0),
    process_generation INTEGER NOT NULL DEFAULT 1 CHECK (process_generation >= 1),
    process_generation_attempt INTEGER NOT NULL DEFAULT 0 CHECK (
        process_generation_attempt >= 0 AND process_generation_attempt <= process_attempt_total
    ),
    max_attempts INTEGER NOT NULL CHECK (max_attempts >= 1),
    processing_deadline TIMESTAMPTZ NOT NULL,
    next_at TIMESTAMPTZ NOT NULL,
    lease_owner TEXT,
    lease_fence BIGINT NOT NULL DEFAULT 0 CHECK (lease_fence >= 0),
    lease_until TIMESTAMPTZ,
    input_bytes_len BIGINT NOT NULL CHECK (input_bytes_len = octet_length(input_bytes)),
    reserved_bytes BIGINT NOT NULL DEFAULT 0 CHECK (reserved_bytes >= 0),
    committed_bytes BIGINT NOT NULL DEFAULT 0 CHECK (committed_bytes >= 0),
    failure_code TEXT,
    failure_retryable BOOLEAN,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (pipeline_id, pipeline_revision)
        REFERENCES eventworks.pipeline_revisions (pipeline_id, revision)
        ON DELETE RESTRICT
        ON UPDATE RESTRICT,
    CONSTRAINT jobs_lease_state_chk CHECK (
        (
            status = 'PROCESSING'
            AND lease_owner IS NOT NULL
            AND char_length(lease_owner) BETWEEN 1 AND 128
            AND lease_until IS NOT NULL
            AND lease_fence > 0
        )
        OR (
            status <> 'PROCESSING'
            AND lease_owner IS NULL
            AND lease_until IS NULL
        )
    ),
    CONSTRAINT jobs_failure_meta_chk CHECK (
        (
            status = 'PROCESSING_FAILED'
            AND failure_code IS NOT NULL
            AND char_length(failure_code) BETWEEN 1 AND 64
            AND failure_retryable IS NOT NULL
        )
        OR (status <> 'PROCESSING_FAILED')
    )
);

CREATE INDEX IF NOT EXISTS idx_jobs_claimable
    ON eventworks.jobs (next_at, created_at, id)
    WHERE status IN ('ACCEPTED', 'PROCESS_RETRYING');

CREATE INDEX IF NOT EXISTS idx_jobs_processing_lease
    ON eventworks.jobs (lease_until, id)
    WHERE status = 'PROCESSING';

CREATE INDEX IF NOT EXISTS idx_jobs_principal
    ON eventworks.jobs (principal_issuer, principal_subject, created_at DESC);

-- Scoped idempotency table storing exact 32-byte SHA-256 request body digest.
CREATE TABLE IF NOT EXISTS eventworks.idempotency_keys (
    principal_issuer TEXT NOT NULL CHECK (char_length(principal_issuer) BETWEEN 1 AND 256),
    principal_subject TEXT NOT NULL CHECK (char_length(principal_subject) BETWEEN 1 AND 256),
    pipeline_id TEXT NOT NULL CHECK (char_length(pipeline_id) BETWEEN 1 AND 128),
    idempotency_key TEXT NOT NULL CHECK (char_length(idempotency_key) BETWEEN 1 AND 128),
    body_sha256 BYTEA NOT NULL CHECK (octet_length(body_sha256) = 32),
    job_id TEXT NOT NULL UNIQUE
        REFERENCES eventworks.jobs (id)
        ON DELETE RESTRICT
        ON UPDATE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (principal_issuer, principal_subject, pipeline_id, idempotency_key)
);

-- Immutable processing results (append-only; runtime role holds SELECT/INSERT only).
CREATE TABLE IF NOT EXISTS eventworks.results (
    job_id TEXT PRIMARY KEY
        REFERENCES eventworks.jobs (id)
        ON DELETE RESTRICT
        ON UPDATE RESTRICT,
    data_bytes BYTEA NOT NULL CHECK (octet_length(data_bytes) >= 2),
    output_schema_digest CHAR(64) NOT NULL CHECK (output_schema_digest ~ '^[0-9a-f]{64}$'),
    processor_id TEXT NOT NULL CHECK (char_length(processor_id) BETWEEN 1 AND 128),
    processor_version TEXT NOT NULL CHECK (char_length(processor_version) BETWEEN 1 AND 64),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Atomic outbox / publication records (created PENDING in T4; relay & ACK deferred to PR05).
CREATE TABLE IF NOT EXISTS eventworks.publications (
    event_id TEXT PRIMARY KEY CHECK (char_length(event_id) BETWEEN 1 AND 128),
    job_id TEXT NOT NULL UNIQUE
        REFERENCES eventworks.jobs (id)
        ON DELETE RESTRICT
        ON UPDATE RESTRICT,
    topic TEXT NOT NULL CHECK (char_length(topic) BETWEEN 1 AND 249),
    partition_key BYTEA NOT NULL CHECK (octet_length(partition_key) BETWEEN 1 AND 256),
    value_bytes BYTEA NOT NULL CHECK (octet_length(value_bytes) >= 2),
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    state TEXT NOT NULL CHECK (state IN ('PENDING', 'SENDING', 'RETRYING', 'FAILED', 'ACKED')),
    attempt_total INTEGER NOT NULL DEFAULT 0 CHECK (attempt_total >= 0),
    generation INTEGER NOT NULL DEFAULT 1 CHECK (generation >= 1),
    generation_attempt INTEGER NOT NULL DEFAULT 0 CHECK (
        generation_attempt >= 0 AND generation_attempt <= attempt_total
    ),
    max_attempts INTEGER NOT NULL CHECK (max_attempts >= 1),
    deadline TIMESTAMPTZ NOT NULL,
    next_at TIMESTAMPTZ NOT NULL,
    lease_owner TEXT,
    lease_fence BIGINT NOT NULL DEFAULT 0 CHECK (lease_fence >= 0),
    lease_until TIMESTAMPTZ,
    ack_topic TEXT,
    ack_partition INTEGER,
    ack_offset BIGINT,
    ack_at TIMESTAMPTZ,
    failure_code TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT publications_lease_state_chk CHECK (
        (
            state = 'SENDING'
            AND lease_owner IS NOT NULL
            AND char_length(lease_owner) BETWEEN 1 AND 128
            AND lease_until IS NOT NULL
            AND lease_fence > 0
        )
        OR (
            state <> 'SENDING'
            AND lease_owner IS NULL
            AND lease_until IS NULL
        )
    ),
    CONSTRAINT publications_ack_receipt_chk CHECK (
        (
            state = 'ACKED'
            AND ack_topic IS NOT NULL
            AND char_length(ack_topic) BETWEEN 1 AND 249
            AND ack_partition IS NOT NULL
            AND ack_partition >= 0
            AND ack_offset IS NOT NULL
            AND ack_offset >= 0
            AND ack_at IS NOT NULL
        )
        OR (
            state <> 'ACKED'
            AND ack_topic IS NULL
            AND ack_partition IS NULL
            AND ack_offset IS NULL
            AND ack_at IS NULL
        )
    )
);

CREATE INDEX IF NOT EXISTS idx_publications_claimable
    ON eventworks.publications (next_at, created_at, event_id)
    WHERE state IN ('PENDING', 'RETRYING');

-- Append-only job timeline and audit history (runtime role holds SELECT/INSERT only).
CREATE TABLE IF NOT EXISTS eventworks.job_history (
    id BIGSERIAL PRIMARY KEY,
    job_id TEXT NOT NULL
        REFERENCES eventworks.jobs (id)
        ON DELETE RESTRICT
        ON UPDATE RESTRICT,
    event_id TEXT,
    transition TEXT NOT NULL CHECK (char_length(transition) BETWEEN 1 AND 64),
    actor_issuer TEXT,
    actor_subject TEXT,
    reason TEXT CHECK (reason IS NULL OR char_length(reason) <= 256),
    attempt INTEGER CHECK (attempt IS NULL OR attempt >= 0),
    fence BIGINT CHECK (fence IS NULL OR fence >= 0),
    at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_job_history_job_at
    ON eventworks.job_history (job_id, at, id);

-- Serialized singleton logical capacity accounting row.
-- Global lock ordering across all transactions: capacity (id=1) FIRST.
CREATE TABLE IF NOT EXISTS eventworks.capacity (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    active_jobs BIGINT NOT NULL DEFAULT 0 CHECK (active_jobs >= 0),
    actual_logical_bytes BIGINT NOT NULL DEFAULT 0 CHECK (actual_logical_bytes >= 0),
    reserved_logical_bytes BIGINT NOT NULL DEFAULT 0 CHECK (reserved_logical_bytes >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO eventworks.capacity (id, active_jobs, actual_logical_bytes, reserved_logical_bytes)
VALUES (1, 0, 0, 0)
ON CONFLICT (id) DO NOTHING;
