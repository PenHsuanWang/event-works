-- EW-PR05 Final Closure (Decision R / F09): Authoritative Configuration-Set Fencing
-- Preserves migrations 0001, 0002, and 0003 byte-for-byte.
-- Adds singleton eventworks.config_activation_state to serialize competing
-- configuration-set publications (including empty initial state), enforce
-- monotonic configuration generations, detect same-generation digest conflicts,
-- and fence stale running instances from admitting new work.
-- Never modifies existing activations, revisions, jobs, results, publications, or capacity.

CREATE TABLE IF NOT EXISTS eventworks.config_activation_state (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    generation BIGINT NOT NULL DEFAULT 0 CHECK (generation >= 0),
    config_digest CHAR(64) NOT NULL DEFAULT repeat('0', 64) CHECK (config_digest ~ '^[0-9a-f]{64}$'),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

INSERT INTO eventworks.config_activation_state (id, generation, config_digest)
VALUES (1, 0, repeat('0', 64))
ON CONFLICT (id) DO NOTHING;
