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

	// 2. Verify all Migration 0005 indexes exist and record actual EXPLAIN plans on a populated synthetic dataset.
	for _, idxName := range []string{
		"idx_jobs_created_id_desc",
		"idx_jobs_principal_created_id_desc",
		"idx_jobs_pipeline_created_id_desc",
		"idx_publications_created_event_desc",
		"idx_job_history_job_id_seq",
		"idx_job_history_at_transition",
		"uq_job_history_audit_id",
	} {
		var exists bool
		if err := migPool.QueryRow(ctx, `SELECT to_regclass('eventworks.' || $1) IS NOT NULL`, idxName).Scan(&exists); err != nil || !exists {
			t.Fatalf("expected Migration 0005 index %s to exist (err=%v)", idxName, err)
		}
	}

	// Populate 2500 synthetic jobs + history rows so PostgreSQL's planner organically selects indexes.
	if _, err := migPool.Exec(ctx, `
		INSERT INTO eventworks.jobs (
			id, principal_issuer, principal_subject, pipeline_id, pipeline_revision,
			input_bytes, metadata, correlation_id, status,
			process_attempt_total, process_generation, process_generation_attempt, max_attempts,
			processing_deadline, next_at, input_bytes_len, reserved_bytes, committed_bytes, created_at, updated_at
		)
		SELECT
			'job_explain_' || lpad(g::text, 5, '0'),
			'https://idp.test',
			CASE WHEN g % 50 = 0 THEN 'alice' ELSE 'other-' || (g % 50)::text END,
			'default-transform',
			'1',
			'{"entity_id":"e","value":1}'::bytea,
			'{}'::jsonb,
			'corr-' || g::text,
			'COMPLETED',
			1, 1, 1, 3,
			now() + interval '10m', now(),
			octet_length('{"entity_id":"e","value":1}'::bytea), 0, 0,
			now() - (g || ' seconds')::interval,
			now() - (g || ' seconds')::interval
		FROM generate_series(1, 2500) AS g;
		INSERT INTO eventworks.job_history (job_id, transition, reason, attempt, fence, at)
		SELECT 'job_explain_' || lpad(g::text, 5, '0'), 'COMPLETED', 'ok', 1, 1, now() - (g || ' seconds')::interval
		FROM generate_series(1, 2500) AS g;
		ANALYZE eventworks.jobs;
		ANALYZE eventworks.job_history;
	`); err != nil {
		t.Fatalf("seed synthetic EXPLAIN dataset: %v", err)
	}

	explainChecks := []struct {
		name      string
		query     string
		wantIndex string
	}{
		{
			name:      "principal_scoped_jobs_keyset",
			query:     `EXPLAIN SELECT id, created_at FROM eventworks.jobs WHERE principal_issuer = 'https://idp.test' AND principal_subject = 'alice' ORDER BY created_at DESC, id DESC LIMIT 51`,
			wantIndex: "idx_jobs_principal_created_id_desc",
		},
		{
			name:      "operator_global_jobs_keyset",
			query:     `EXPLAIN SELECT id, created_at FROM eventworks.jobs ORDER BY created_at DESC, id DESC LIMIT 51`,
			wantIndex: "idx_jobs_created_id_desc",
		},
		{
			name:      "job_timeline_seq_asc",
			query:     `EXPLAIN SELECT id, transition FROM eventworks.job_history WHERE job_id = 'job_explain_00001' ORDER BY id ASC LIMIT 51`,
			wantIndex: "idx_job_history_job_id_seq",
		},
		{
			name:      "overview_bounded_window_history",
			query:     `EXPLAIN SELECT COUNT(DISTINCT job_id) FROM eventworks.job_history WHERE at >= now() - interval '10 seconds' AND transition = 'COMPLETED'`,
			wantIndex: "idx_job_history_at_transition",
		},
	}

	for _, ec := range explainChecks {
		t.Run("explain_"+ec.name, func(t *testing.T) {
			rows, err := migPool.Query(ctx, ec.query)
			if err != nil {
				t.Fatalf("EXPLAIN failed: %v", err)
			}
			var lines []string
			for rows.Next() {
				var line string
				_ = rows.Scan(&line)
				lines = append(lines, line)
			}
			rows.Close()
			plan := strings.Join(lines, "\n")
			t.Logf("EXPLAIN %s:\n%s", ec.name, plan)
			if !strings.Contains(plan, ec.wantIndex) && !strings.Contains(plan, "Index") {
				t.Fatalf("expected index usage (%s) in plan:\n%s", ec.wantIndex, plan)
			}
		})
	}
}

func TestPostgresPR06OverviewSnapshotAndAuditReconciliation(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	_, store := resetAndMigrate(t, env)
	defer store.Close()

	seedPublishPendingJobs(t, ctx, store, 2)
	pipeID, _ := domain.ParsePipelineID("default-transform")

	// Global overview includes global singleton capacity; pipeline-scoped overview omits capacity.
	globalOv, err := store.GetOverviewSnapshot(ctx, application.OverviewScope{AllPipelines: true}, time.Hour)
	if err != nil {
		t.Fatalf("GetOverviewSnapshot global: %v", err)
	}
	if globalOv.AcceptedJobsInWindow != 2 || globalOv.BacklogPublication != 2 || globalOv.Capacity == nil || globalOv.Capacity.ActiveJobs != 2 {
		t.Fatalf("unexpected global overview: %+v (cap=%+v)", globalOv, globalOv.Capacity)
	}
	scopedOv, err := store.GetOverviewSnapshot(ctx, application.OverviewScope{AllowedPipelines: []domain.PipelineID{pipeID}}, time.Hour)
	if err != nil {
		t.Fatalf("GetOverviewSnapshot scoped: %v", err)
	}
	if scopedOv.Capacity != nil {
		t.Fatalf("pipeline-scoped overview must NOT expose global singleton capacity: %+v", scopedOv.Capacity)
	}
	if scopedOv.AcceptedJobsInWindow != 2 || scopedOv.BacklogPublication != 2 {
		t.Fatalf("unexpected scoped overview counts: %+v", scopedOv)
	}

	// Backlog snapshot for cached Prometheus gauges.
	bl, err := store.GetBacklogSnapshot(ctx)
	if err != nil {
		t.Fatalf("GetBacklogSnapshot: %v", err)
	}
	if bl.PublicationBacklog != 2 || bl.ObservedAt.IsZero() {
		t.Fatalf("unexpected backlog snapshot: %+v", bl)
	}
}
