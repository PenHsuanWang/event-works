-- EW-PR05 Publication Runtime Migration (PostgreSQL 16+)
-- Preserves migrations 0001_initial.sql and 0002_capacity_integrity_gate.sql verbatim.
-- Adds publication failure_retryable classification, expired SENDING recovery index,
-- and failure-state metadata consistency check on eventworks.publications.

ALTER TABLE eventworks.publications
    ADD COLUMN IF NOT EXISTS failure_retryable BOOLEAN;

-- Backfill any pre-existing FAILED rows conservatively as retryable=true before adding CHECK.
UPDATE eventworks.publications
   SET failure_code = COALESCE(failure_code, 'PUBLICATION_FAILED'),
       failure_retryable = COALESCE(failure_retryable, TRUE)
 WHERE state = 'FAILED'
   AND (failure_code IS NULL OR failure_retryable IS NULL);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'publications_failure_meta_chk'
          AND conrelid = 'eventworks.publications'::regclass
    ) THEN
        ALTER TABLE eventworks.publications
            ADD CONSTRAINT publications_failure_meta_chk CHECK (
                (
                    state = 'FAILED'
                    AND failure_code IS NOT NULL
                    AND char_length(failure_code) BETWEEN 1 AND 64
                    AND failure_retryable IS NOT NULL
                )
                OR (state <> 'FAILED')
            );
    END IF;
END
$$;

CREATE INDEX IF NOT EXISTS idx_publications_sending_lease
    ON eventworks.publications (lease_until, event_id)
    WHERE state = 'SENDING';
