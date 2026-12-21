-- EW-PR06 Operations Query, Retention Metadata, Trace Linkage, and Audit Support (PostgreSQL 16+)
-- Preserves migrations 0001-0004 byte-for-byte.
-- Executed exclusively by the dedicated migration role; runtime role holds least-privilege
-- column-scoped grants and must NEVER insert or update privileged purge tombstones.

-- 1. Authoritative retention purge tombstones on eventworks.jobs (PR06 read-only contract;
--    physical purge execution remains PR07; runtime role has SELECT only on these columns).
ALTER TABLE eventworks.jobs
    ADD COLUMN IF NOT EXISTS input_purged_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS result_purged_at TIMESTAMPTZ;

-- 2. Immutable W3C traceparent captured at T1 admission (read-only after T1; no runtime UPDATE grant).
ALTER TABLE eventworks.jobs
    ADD COLUMN IF NOT EXISTS traceparent TEXT;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'jobs_traceparent_chk'
          AND conrelid = 'eventworks.jobs'::regclass
    ) THEN
        ALTER TABLE eventworks.jobs
            ADD CONSTRAINT jobs_traceparent_chk CHECK (
                traceparent IS NULL
                OR traceparent ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$'
            );
    END IF;
END
$$;

-- 3. Atomic retry audit identity and generation metadata on append-only eventworks.job_history.
ALTER TABLE eventworks.job_history
    ADD COLUMN IF NOT EXISTS audit_id TEXT,
    ADD COLUMN IF NOT EXISTS generation INTEGER;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'job_history_audit_id_chk'
          AND conrelid = 'eventworks.job_history'::regclass
    ) THEN
        ALTER TABLE eventworks.job_history
            ADD CONSTRAINT job_history_audit_id_chk CHECK (
                audit_id IS NULL
                OR audit_id ~ '^aud_[0-9a-f]{32}$'
            );
    END IF;
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'job_history_generation_chk'
          AND conrelid = 'eventworks.job_history'::regclass
    ) THEN
        ALTER TABLE eventworks.job_history
            ADD CONSTRAINT job_history_generation_chk CHECK (
                generation IS NULL OR generation >= 1
            );
    END IF;
END
$$;

CREATE UNIQUE INDEX IF NOT EXISTS uq_job_history_audit_id
    ON eventworks.job_history (audit_id)
    WHERE audit_id IS NOT NULL;

-- 4. Targeted keyset pagination, scoped list, timeline, and bounded overview indexes.
CREATE INDEX IF NOT EXISTS idx_jobs_created_id_desc
    ON eventworks.jobs (created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_jobs_principal_created_id_desc
    ON eventworks.jobs (principal_issuer, principal_subject, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_jobs_pipeline_created_id_desc
    ON eventworks.jobs (pipeline_id, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_publications_created_event_desc
    ON eventworks.publications (created_at DESC, event_id DESC);

CREATE INDEX IF NOT EXISTS idx_job_history_job_id_seq
    ON eventworks.job_history (job_id, id ASC);

CREATE INDEX IF NOT EXISTS idx_job_history_at_transition
    ON eventworks.job_history (at DESC, transition);

-- 5. Narrow partial indexes for bounded active processing/publication backlog queries (F01).
--    Exclude accumulated historical terminal rows (COMPLETED / PROCESSING_FAILED / PUBLISH_FAILED / ACKED)
--    so periodic GetBacklogSnapshot probes and GetOverviewSnapshot never full-scan retained history.
CREATE INDEX IF NOT EXISTS idx_jobs_active_processing_backlog
    ON eventworks.jobs (created_at ASC, pipeline_id)
    WHERE status IN ('ACCEPTED', 'PROCESSING', 'PROCESS_RETRYING');

CREATE INDEX IF NOT EXISTS idx_publications_active_backlog
    ON eventworks.publications (created_at ASC, job_id)
    WHERE state IN ('PENDING', 'RETRYING', 'SENDING');
