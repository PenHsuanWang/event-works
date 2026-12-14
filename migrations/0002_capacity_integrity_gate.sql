-- EW-PR04 Final Closure (F09): Shared Durable Capacity Integrity Gate
-- Extends eventworks.capacity with a database-owned fail-closed integrity gate
-- visible across all application instances and preserved across process restarts.
-- Preserves 0001_initial.sql verbatim so applied migration checksums remain valid.

ALTER TABLE eventworks.capacity
    ADD COLUMN IF NOT EXISTS integrity_blocked BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS integrity_blocked_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS integrity_checked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp();

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'capacity_integrity_state_chk'
          AND conrelid = 'eventworks.capacity'::regclass
    ) THEN
        ALTER TABLE eventworks.capacity
            ADD CONSTRAINT capacity_integrity_state_chk CHECK (
                (integrity_blocked = TRUE AND integrity_blocked_at IS NOT NULL)
                OR (integrity_blocked = FALSE AND integrity_blocked_at IS NULL)
            );
    END IF;
END
$$;
