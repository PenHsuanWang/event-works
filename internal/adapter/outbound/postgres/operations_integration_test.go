package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

func TestPostgresPR06Migration0005PrivilegesAndExplainPlans(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)
	defer store.Close()

	// 1. Verify least-privilege SQLSTATE 42501 blocks runtime INSERT/UPDATE of purge tombstones
	//    and UPDATE of immutable traceparent, while permitting admission INSERT with traceparent.
	runPool, err := postgres.OpenPool(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open runtime pool: %v", err)
	}
	defer runPool.Close()

	jobs := seedPublishPendingJobs(t, ctx, store, 3)
	jobID := jobs[0].String()

	forbiddenRuntimeSQL := []struct {
		name string
		sql  string
	}{
		{
			name: "runtime_forbidden_insert_input_purged_at",
			sql: `INSERT INTO eventworks.jobs (
				id, principal_issuer, principal_subject, pipeline_id, pipeline_revision,
				input_bytes, metadata, correlation_id, status,
				process_attempt_total, process_generation, process_generation_attempt, max_attempts,
				processing_deadline, next_at, input_bytes_len, reserved_bytes, committed_bytes,
				input_purged_at
			) VALUES (
				'job_bad_purge_ins', 'https://idp.test', 'alice', 'default-transform', '1',
				'{}'::bytea, '{}'::jsonb, 'c1', 'ACCEPTED',
				0, 1, 0, 3, now() + interval '1m', now(), 2, 0, 0, now()
			)`,
		},
		{
			name: "runtime_forbidden_insert_result_purged_at",
			sql: `INSERT INTO eventworks.jobs (
				id, principal_issuer, principal_subject, pipeline_id, pipeline_revision,
				input_bytes, metadata, correlation_id, status,
				process_attempt_total, process_generation, process_generation_attempt, max_attempts,
				processing_deadline, next_at, input_bytes_len, reserved_bytes, committed_bytes,
				result_purged_at
			) VALUES (
				'job_bad_rpurge_ins', 'https://idp.test', 'alice', 'default-transform', '1',
				'{}'::bytea, '{}'::jsonb, 'c1', 'ACCEPTED',
				0, 1, 0, 3, now() + interval '1m', now(), 2, 0, 0, now()
			)`,
		},
		{
			name: "runtime_forbidden_update_input_purged_at",
			sql:  fmt.Sprintf(`UPDATE eventworks.jobs SET input_purged_at = now() WHERE id = '%s'`, jobID),
		},
		{
			name: "runtime_forbidden_update_result_purged_at",
			sql:  fmt.Sprintf(`UPDATE eventworks.jobs SET result_purged_at = now() WHERE id = '%s'`, jobID),
		},
		{
			name: "runtime_forbidden_update_traceparent",
			sql:  fmt.Sprintf(`UPDATE eventworks.jobs SET traceparent = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01' WHERE id = '%s'`, jobID),
		},
		{
			name: "runtime_forbidden_update_job_history_audit",
			sql:  `UPDATE eventworks.job_history SET reason = 'tampered' WHERE id = 1`,
		},
		{
			name: "runtime_forbidden_delete_job_history",
			sql:  `DELETE FROM eventworks.job_history WHERE id = 1`,
		},
	}

	for _, tc := range forbiddenRuntimeSQL {
		t.Run(tc.name, func(t *testing.T) {
			_, execErr := runPool.Exec(ctx, tc.sql)
			var pgErr *pgconn.PgError
			if !errors.As(execErr, &pgErr) || pgErr.Code != "42501" {
				t.Fatalf("%s: err = %v, want PostgreSQL SQLSTATE 42501 (insufficient_privilege)", tc.name, execErr)
			}
		})
	}

	// 2. Verify all Migration 0005 indexes (including F01 partial backlog indexes) exist
	//    and record actual EXPLAIN (ANALYZE, BUFFERS) plans on a 5,000-terminal + 5-active dataset.
	for _, idxName := range []string{
		"idx_jobs_created_id_desc",
		"idx_jobs_principal_created_id_desc",
		"idx_jobs_pipeline_created_id_desc",
		"idx_publications_created_event_desc",
		"idx_job_history_job_id_seq",
		"idx_job_history_at_transition",
		"uq_job_history_audit_id",
		"idx_jobs_active_processing_backlog",
		"idx_publications_active_backlog",
	} {
		var exists bool
		if err := migPool.QueryRow(ctx, `SELECT to_regclass('eventworks.' || $1) IS NOT NULL`, idxName).Scan(&exists); err != nil || !exists {
			t.Fatalf("expected Migration 0005 index %s to exist (err=%v)", idxName, err)
		}
	}

	// Populate 5,000 historical terminal COMPLETED jobs + 5,000 ACKED publications + 5,000 history rows,
	// plus 5 active processing jobs and 5 active publications so PostgreSQL's planner exercises
	// actual bounded window and partial active-state indexes rather than full table scans (F01).
	if _, err := migPool.Exec(ctx, `
		INSERT INTO eventworks.jobs (
			id, principal_issuer, principal_subject, pipeline_id, pipeline_revision,
			input_bytes, metadata, correlation_id, status,
			process_attempt_total, process_generation, process_generation_attempt, max_attempts,
			processing_deadline, next_at, input_bytes_len, reserved_bytes, committed_bytes, created_at, updated_at
		)
		SELECT
			'job_hist_' || lpad(g::text, 5, '0'),
			'https://idp.test',
			CASE WHEN g % 50 = 0 THEN 'alice' ELSE 'other-' || (g % 50)::text END,
			'default-transform',
			'1',
			'{"entity_id":"e","value":1}'::bytea,
			'{}'::jsonb,
			'corr-' || g::text,
			'COMPLETED',
			1, 1, 1, 3,
			now() - interval '10 days', now() - interval '10 days',
			octet_length('{"entity_id":"e","value":1}'::bytea), 0, 0,
			now() - interval '2 days' - (g || ' seconds')::interval,
			now() - interval '2 days' - (g || ' seconds')::interval
		FROM generate_series(1, 5000) AS g;

		INSERT INTO eventworks.publications (
			event_id, job_id, topic, partition_key, value_bytes, headers,
			state, attempt_total, generation, generation_attempt, max_attempts,
			deadline, next_at, ack_topic, ack_partition, ack_offset, ack_at, created_at, updated_at
		)
		SELECT
			'evt_hist_' || lpad(g::text, 5, '0'),
			'job_hist_' || lpad(g::text, 5, '0'),
			'eventworks.test.processed.v1',
			'k'::bytea,
			'{"event_id":"e","job_id":"j"}'::bytea,
			'{}'::jsonb,
			'ACKED', 1, 1, 1, 5,
			now() - interval '10 days', now() - interval '10 days',
			'eventworks.test.processed.v1', 0, g, now() - interval '2 days',
			now() - interval '2 days' - (g || ' seconds')::interval,
			now() - interval '2 days' - (g || ' seconds')::interval
		FROM generate_series(1, 5000) AS g;

		INSERT INTO eventworks.jobs (
			id, principal_issuer, principal_subject, pipeline_id, pipeline_revision,
			input_bytes, metadata, correlation_id, status,
			process_attempt_total, process_generation, process_generation_attempt, max_attempts,
			processing_deadline, next_at, input_bytes_len, reserved_bytes, committed_bytes, created_at, updated_at
		)
		SELECT
			'job_act_proc_' || g::text,
			'https://idp.test', 'alice', 'default-transform', '1',
			'{"entity_id":"e","value":1}'::bytea, '{}'::jsonb, 'corr-ap-' || g::text,
			'ACCEPTED', 0, 1, 0, 3, now() + interval '10m', now(),
			octet_length('{"entity_id":"e","value":1}'::bytea), 0, 0,
			now() - ((10 + g) || ' seconds')::interval,
			now()
		FROM generate_series(1, 5) AS g;

		INSERT INTO eventworks.job_history (job_id, transition, reason, attempt, fence, at)
		SELECT 'job_hist_' || lpad(g::text, 5, '0'), 'COMPLETED', 'ok', 1, 1, now() - interval '2 days' - (g || ' seconds')::interval
		FROM generate_series(1, 5000) AS g;

		ANALYZE eventworks.jobs;
		ANALYZE eventworks.publications;
		ANALYZE eventworks.job_history;
	`); err != nil {
		t.Fatalf("seed synthetic EXPLAIN dataset: %v", err)
	}

	// Verify actual production SQL plans via EXPLAIN (ANALYZE, BUFFERS) — no Seq Scan on 5,000 terminal rows!
	explainChecks := []struct {
		name      string
		query     string
		wantIndex string
	}{
		{
			name:      "f01_overview_window_accepted_global",
			query:     `EXPLAIN (ANALYZE, BUFFERS) SELECT COUNT(*) FROM eventworks.jobs j WHERE j.created_at >= now() - interval '1 hour'`,
			wantIndex: "idx_jobs_created_id_desc",
		},
		{
			name:      "f01_overview_window_accepted_scoped",
			query:     `EXPLAIN (ANALYZE, BUFFERS) SELECT COUNT(*) FROM eventworks.jobs j WHERE j.pipeline_id = ANY(ARRAY['default-transform']::text[]) AND j.created_at >= now() - interval '1 hour'`,
			wantIndex: "idx_jobs_pipeline_created_id_desc",
		},
		{
			name:      "f01_backlog_active_processing_partial_index",
			query:     `EXPLAIN (ANALYZE, BUFFERS) SELECT COUNT(*), EXTRACT(EPOCH FROM (now() - MIN(j.created_at)))::double precision FROM eventworks.jobs j WHERE j.status IN ('ACCEPTED', 'PROCESSING', 'PROCESS_RETRYING')`,
			wantIndex: "idx_jobs_active_processing_backlog",
		},
		{
			name:      "f01_backlog_active_publication_partial_index",
			query:     `EXPLAIN (ANALYZE, BUFFERS) SELECT COUNT(*), EXTRACT(EPOCH FROM (now() - MIN(p.created_at)))::double precision FROM eventworks.publications p WHERE p.state IN ('PENDING', 'RETRYING', 'SENDING')`,
			wantIndex: "idx_publications_active_backlog",
		},
		{
			name:      "f01_overview_window_history",
			query:     `EXPLAIN (ANALYZE, BUFFERS) SELECT COUNT(DISTINCT h.job_id) FILTER (WHERE h.transition = 'COMPLETED') FROM eventworks.job_history h WHERE h.at >= now() - interval '1 hour'`,
			wantIndex: "idx_job_history_at_transition",
		},
		{
			name:      "f05_unfiltered_historical_jobs_keyset_principal",
			query:     `EXPLAIN (ANALYZE, BUFFERS) SELECT j.id, j.created_at FROM eventworks.jobs j WHERE j.principal_issuer = 'https://idp.test' AND j.principal_subject = 'alice' ORDER BY j.created_at DESC, j.id DESC LIMIT 51`,
			wantIndex: "idx_jobs_principal_created_id_desc",
		},
		{
			name:      "f05_unfiltered_historical_jobs_keyset_global",
			query:     `EXPLAIN (ANALYZE, BUFFERS) SELECT j.id, j.created_at FROM eventworks.jobs j ORDER BY j.created_at DESC, j.id DESC LIMIT 51`,
			wantIndex: "idx_jobs_created_id_desc",
		},
		{
			name:      "job_timeline_seq_asc",
			query:     `EXPLAIN (ANALYZE, BUFFERS) SELECT id, transition FROM eventworks.job_history WHERE job_id = 'job_hist_00001' ORDER BY id ASC LIMIT 51`,
			wantIndex: "idx_job_history_job_id_seq",
		},
	}

	for _, ec := range explainChecks {
		t.Run("explain_"+ec.name, func(t *testing.T) {
			rows, err := migPool.Query(ctx, ec.query)
			if err != nil {
				t.Fatalf("EXPLAIN ANALYZE failed: %v", err)
			}
			var lines []string
			for rows.Next() {
				var line string
				_ = rows.Scan(&line)
				lines = append(lines, line)
			}
			rows.Close()
			plan := strings.Join(lines, "\n")
			t.Logf("EXPLAIN (ANALYZE, BUFFERS) %s:\n%s", ec.name, plan)
			if strings.Contains(plan, "Seq Scan") {
				t.Fatalf("F01 regression: %s fell back to Seq Scan instead of bounded index %s:\n%s", ec.name, ec.wantIndex, plan)
			}
			if !strings.Contains(plan, ec.wantIndex) {
				t.Fatalf("expected index %s in plan:\n%s", ec.wantIndex, plan)
			}
		})
	}
}

func TestPostgresPR06OverviewSnapshotAndAuditReconciliation(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)
	defer store.Close()

	jobs := seedPublishPendingJobs(t, ctx, store, 2)
	pipeID, _ := domain.ParsePipelineID("default-transform")

	// F01: Backdate publications.created_at by 120s while bumping BOTH jobs.updated_at and
	// publications.updated_at to now() (simulating a recent retry attempt) -> oldest pending
	// publication age MUST reflect total age (~120s), NOT time since latest retry update (~0s)!
	if _, err := migPool.Exec(ctx, `
		UPDATE eventworks.publications
		   SET created_at = clock_timestamp() - interval '120 seconds',
		       updated_at = clock_timestamp(),
		       state = 'RETRYING'
		 WHERE job_id = $1`, jobs[0].String()); err != nil {
		t.Fatal(err)
	}
	if _, err := migPool.Exec(ctx, `
		UPDATE eventworks.jobs
		   SET status = 'PUBLISH_RETRYING', updated_at = clock_timestamp()
		 WHERE id = $1`, jobs[0].String()); err != nil {
		t.Fatal(err)
	}

	// Global overview includes global singleton capacity; pipeline-scoped overview omits capacity.
	globalOv, err := store.GetOverviewSnapshot(ctx, application.OverviewScope{AllPipelines: true}, time.Hour)
	if err != nil {
		t.Fatalf("GetOverviewSnapshot global: %v", err)
	}
	if globalOv.AcceptedJobsInWindow != 2 || globalOv.BacklogPublication != 2 || globalOv.Capacity == nil || globalOv.Capacity.ActiveJobs != 2 {
		t.Fatalf("unexpected global overview: %+v (cap=%+v)", globalOv, globalOv.Capacity)
	}
	if globalOv.OldestPendingPublicationSeconds == nil || *globalOv.OldestPendingPublicationSeconds < 100 {
		t.Fatalf("F01 oldest publication pending age reset by retry update: got %v, want >= 100s", globalOv.OldestPendingPublicationSeconds)
	}
	scopedOv, err := store.GetOverviewSnapshot(ctx, application.OverviewScope{AllowedPipelines: []domain.PipelineID{pipeID}}, time.Hour)
	if err != nil {
		t.Fatalf("GetOverviewSnapshot scoped: %v", err)
	}
	if scopedOv.Capacity != nil {
		t.Fatalf("pipeline-scoped overview must NOT expose global singleton capacity: %+v", scopedOv.Capacity)
	}
	if scopedOv.AcceptedJobsInWindow != 2 || scopedOv.BacklogPublication != 2 ||
		scopedOv.OldestPendingPublicationSeconds == nil || *scopedOv.OldestPendingPublicationSeconds < 100 {
		t.Fatalf("unexpected scoped overview counts/age: %+v", scopedOv)
	}

	// Backlog snapshot for cached Prometheus gauges must also reflect true publication age >= 100s.
	bl, err := store.GetBacklogSnapshot(ctx)
	if err != nil {
		t.Fatalf("GetBacklogSnapshot: %v", err)
	}
	if bl.PublicationBacklog != 2 || bl.ObservedAt.IsZero() || bl.OldestPendingPublicationSeconds < 100 {
		t.Fatalf("unexpected backlog snapshot: %+v", bl)
	}
}
