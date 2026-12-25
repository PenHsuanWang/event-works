package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/migrations"
)

func openTestMigratorPool(t *testing.T, dsn string, lockTimeout time.Duration) *postgres.Store {
	t.Helper()
	// Placeholder helper unused; direct OpenMigratorPool below gives independent sessions.
	return nil
}

// TestPostgresPR07ApplyMigrationsAndGrants verifies F02 & F08 against a real
// isolated disposable PostgreSQL database using independent connections/pools:
//   - Fresh install, populated upgrade (v1->v5), idempotent rerun.
//   - Multi-session advisory-lock contention across TWO independent pools + real lock timeout.
//   - Inherited unsafe object privileges (via member/SET ROLE-capable role) rejected fail-closed.
//   - Existing unsafe column grants reconciled or rejected appropriately.
//   - PUBLIC privilege exposure rejected fail-closed WITHOUT silently revoking PUBLIC.
//   - Transactional grant failure rollback leaves zero partial privileges.
//   - Migration commit ambiguity (ErrAmbiguousCommit) reconciles safely on rerun.
func TestPostgresPR07ApplyMigrationsAndGrants(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()

	openMigPool := func(lockTimeout time.Duration) (*postgres.MigratorConfig, func()) {
		cfg := postgres.MigratorConfig{
			DSN:                   env.migratorDSN,
			ConnectTimeout:        5 * time.Second,
			LockTimeout:           lockTimeout,
			StatementTimeout:      30 * time.Second,
			OverallTimeout:        60 * time.Second,
			RequireTLS:            false,
			AllowInsecureTestMode: true,
		}
		return &cfg, func() {}
	}
	_ = openMigPool

	cfgA := postgres.MigratorConfig{
		DSN:                   env.migratorDSN,
		ConnectTimeout:        5 * time.Second,
		LockTimeout:           5 * time.Second,
		StatementTimeout:      30 * time.Second,
		OverallTimeout:        60 * time.Second,
		RequireTLS:            false,
		AllowInsecureTestMode: true,
	}
	poolA, err := postgres.OpenMigratorPool(ctx, cfgA)
	if err != nil {
		t.Fatalf("OpenMigratorPool A: %v", err)
	}
	defer poolA.Close()

	// Independent second pool (separate PostgreSQL backend session) for real multi-session contention.
	cfgB := cfgA
	cfgB.LockTimeout = 300 * time.Millisecond
	poolB, err := postgres.OpenMigratorPool(ctx, cfgB)
	if err != nil {
		t.Fatalf("OpenMigratorPool B: %v", err)
	}
	defer poolB.Close()

	if _, err := poolA.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`); err != nil {
		t.Fatalf("reset schema: %v", err)
	}

	opts := postgres.MigrateAndGrantOptions{
		MigrationsFS:     migrations.FS,
		ExpectedVersion:  postgres.CurrentSchemaVersion,
		RuntimeRole:      "ew_runtime",
		LockTimeout:      5 * time.Second,
		StatementTimeout: 30 * time.Second,
	}

	// 1. Fresh install with simulated ambiguous commit on migration 3 -> ErrAmbiguousCommit,
	//    followed by safe idempotent rerun reconciling via authoritative ledger & checksums.
	ambigOpts := opts
	ambigOpts.Hooks = &postgres.MigrationFaultHooks{
		AfterMigrationCommitAmbiguous: func(ver int) error {
			if ver == 3 {
				return errors.New("simulated tcp reset on commit ack")
			}
			return nil
		},
	}
	if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, ambigOpts); !errors.Is(err, application.ErrAmbiguousCommit) {
		t.Fatalf("expected ErrAmbiguousCommit on migration 3 fault hook, got %v", err)
	}
	resRerun, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts)
	if err != nil {
		t.Fatalf("rerun after ambiguous migration commit failed: %v", err)
	}
	if resRerun.CurrentVersion != postgres.CurrentSchemaVersion {
		t.Fatalf("CurrentVersion = %d, want %d", resRerun.CurrentVersion, postgres.CurrentSchemaVersion)
	}
	// Migrations 4 and 5 should have been applied on rerun (1-3 reconciled from ledger).
	if len(resRerun.AppliedVersions) != 2 || resRerun.AppliedVersions[0] != 4 || resRerun.AppliedVersions[1] != 5 {
		t.Fatalf("expected rerun to apply [4 5], got %v", resRerun.AppliedVersions)
	}

	// 2. Populated v1 -> v5 upgrade preserving existing rows.
	if _, err := poolA.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`); err != nil {
		t.Fatalf("reset schema for populated upgrade: %v", err)
	}
	m1, err := migrations.FS.ReadFile("0001_initial.sql")
	if err != nil {
		t.Fatalf("read 0001_initial.sql: %v", err)
	}
	v1FS := fstest.MapFS{"0001_initial.sql": &fstest.MapFile{Data: m1}}
	if _, err := postgres.Migrate(ctx, poolA, v1FS); err != nil {
		t.Fatalf("apply v1 only: %v", err)
	}
	if _, err := poolA.Exec(ctx, `
		INSERT INTO eventworks.pipeline_revisions (
			pipeline_id, revision, digest, processor_id, processor_version,
			input_schema_id, input_schema_digest, input_schema_bytes,
			output_schema_id, output_schema_digest, output_schema_bytes,
			event_type, event_schema_version, event_source, topic, key_field,
			max_processing_attempts, processing_deadline_seconds,
			max_publication_attempts, publication_deadline_seconds,
			max_result_bytes, max_event_value_bytes
		) VALUES (
			'p-upgrade', 'rev-1', repeat('a', 64), 'transform', '1.0.0',
			'in-v1', repeat('b', 64), '{"type":"object"}'::bytea,
			'out-v1', repeat('c', 64), '{"type":"object"}'::bytea,
			'eventworks.job.processed', '1.0', 'event-works', 'eventworks.test.v1', 'entity_id',
			3, 120, 5, 600, 131072, 262144
		)
	`); err != nil {
		t.Fatalf("seed populated v1 row: %v", err)
	}
	resUpgrade, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts)
	if err != nil {
		t.Fatalf("populated v1->v5 upgrade failed: %v", err)
	}
	if resUpgrade.CurrentVersion != postgres.CurrentSchemaVersion || len(resUpgrade.AppliedVersions) != 4 {
		t.Fatalf("unexpected populated upgrade result: %+v", resUpgrade)
	}
	var revCount int
	if err := poolA.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.pipeline_revisions WHERE pipeline_id = 'p-upgrade'`).Scan(&revCount); err != nil || revCount != 1 {
		t.Fatalf("populated upgrade lost seeded revision row: count=%d err=%v", revCount, err)
	}

	// 3. Multi-session advisory-lock contention across TWO independent pools + actual lock timeout.
	lockConn, err := poolA.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire lockConn on poolA: %v", err)
	}
	if _, err := lockConn.Exec(ctx, `SELECT pg_advisory_lock(737749201)`); err != nil {
		lockConn.Release()
		t.Fatalf("hold advisory lock on poolA: %v", err)
	}
	optsShortLock := opts
	optsShortLock.LockTimeout = 250 * time.Millisecond
	_, timeoutErr := postgres.ApplyMigrationsAndGrants(ctx, poolB, optsShortLock)
	_, _ = lockConn.Exec(ctx, `SELECT pg_advisory_unlock(737749201)`)
	lockConn.Release()
	if !errors.Is(timeoutErr, application.ErrDependencyUnavailable) {
		t.Fatalf("expected multi-session advisory lock timeout -> ErrDependencyUnavailable, got %v", timeoutErr)
	}

	// Two independent pools running ApplyMigrationsAndGrants concurrently serialize cleanly.
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts)
		errs <- err
	}()
	go func() {
		defer wg.Done()
		_, err := postgres.ApplyMigrationsAndGrants(ctx, poolB, opts)
		errs <- err
	}()
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatalf("independent dual-pool ApplyMigrationsAndGrants failed: %v", e)
		}
	}

	// 4. Transactional grant failure rolls back cleanly without partial privileges.
	if _, err := poolA.Exec(ctx, `REVOKE ALL ON SCHEMA eventworks FROM ew_runtime; REVOKE ALL ON ALL TABLES IN SCHEMA eventworks FROM ew_runtime;`); err != nil {
		t.Fatalf("revoke ew_runtime before rollback test: %v", err)
	}
	failGrantOpts := opts
	failGrantOpts.Hooks = &postgres.MigrationFaultHooks{
		BeforeGrantCommit: func(context.Context) error {
			return errors.New("injected grant tx failure")
		},
	}
	if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, failGrantOpts); err == nil {
		t.Fatalf("expected injected grant failure to fail")
	}
	var hasUsageAfterRollback bool
	if err := poolA.QueryRow(ctx, `SELECT has_schema_privilege('ew_runtime', 'eventworks', 'USAGE')`).Scan(&hasUsageAfterRollback); err != nil {
		t.Fatalf("check ew_runtime usage after rollback: %v", err)
	}
	if hasUsageAfterRollback {
		t.Fatalf("failed grant transaction left partial USAGE privilege on ew_runtime")
	}
	// Restore clean grants.
	if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts); err != nil {
		t.Fatalf("restore clean grants failed: %v", err)
	}

	// 5. Existing unsafe column grant on ew_runtime itself is cleanly reconciled by REVOKE ALL + GRANT.
	if _, err := poolA.Exec(ctx, `GRANT UPDATE (input_bytes) ON eventworks.jobs TO ew_runtime`); err != nil {
		t.Fatalf("grant unsafe column to ew_runtime: %v", err)
	}
	if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts); err != nil {
		t.Fatalf("ApplyMigrationsAndGrants should safely reconcile direct unsafe column grant on ew_runtime: %v", err)
	}
	var stillHasUnsafeCol bool
	if err := poolA.QueryRow(ctx, `SELECT has_column_privilege('ew_runtime', 'eventworks.jobs', 'input_bytes', 'UPDATE')`).Scan(&stillHasUnsafeCol); err != nil || stillHasUnsafeCol {
		t.Fatalf("unsafe UPDATE(input_bytes) survived grant reconciliation: has=%v err=%v", stillHasUnsafeCol, err)
	}

	// 6. PUBLIC privilege exposure MUST fail closed WITHOUT silently revoking PUBLIC.
	if _, err := poolA.Exec(ctx, `GRANT USAGE ON SCHEMA eventworks TO PUBLIC`); err != nil {
		t.Fatalf("grant schema usage to PUBLIC: %v", err)
	}
	defer func() {
		_, _ = poolA.Exec(context.Background(), `REVOKE USAGE ON SCHEMA eventworks FROM PUBLIC`)
	}()
	if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("expected PUBLIC schema exposure to fail with ErrInvalidConfig, got %v", err)
	}
	var publicStillHasUsage bool
	if err := poolA.QueryRow(ctx, `SELECT has_schema_privilege('public', 'eventworks', 'USAGE')`).Scan(&publicStillHasUsage); err != nil || !publicStillHasUsage {
		t.Fatalf("ApplyMigrationsAndGrants must NOT silently revoke PUBLIC permissions (stillHas=%v err=%v)", publicStillHasUsage, err)
	}
	if _, err := poolA.Exec(ctx, `REVOKE USAGE ON SCHEMA eventworks FROM PUBLIC`); err != nil {
		t.Fatalf("cleanup PUBLIC grant: %v", err)
	}

	// 7. Reject migrator user itself and nonexistent roles.
	for _, badRole := range []string{"ew_migrator", "nonexistent_ew_role"} {
		badOpts := opts
		badOpts.RuntimeRole = badRole
		if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, badOpts); !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("ApplyMigrationsAndGrants(%q): got err=%v, want ErrInvalidConfig", badRole, err)
		}
	}

	// 8. Inherited/SET ROLE-capable unsafe object privilege test (requires CREATEROLE if available on test migrator).
	var canCreateRole bool
	if err := poolA.QueryRow(ctx, `SELECT rolcreaterole OR rolsuper FROM pg_roles WHERE rolname = current_user`).Scan(&canCreateRole); err == nil && canCreateRole {
		_, _ = poolA.Exec(ctx, `DROP ROLE IF EXISTS ew_test_unsafe_parent`)
		if _, err := poolA.Exec(ctx, `CREATE ROLE ew_test_unsafe_parent NOLOGIN`); err != nil {
			t.Fatalf("create test parent role: %v", err)
		}
		defer func() {
			_, _ = poolA.Exec(context.Background(), `REVOKE ew_test_unsafe_parent FROM ew_runtime`)
			_, _ = poolA.Exec(context.Background(), `REVOKE ALL ON ALL TABLES IN SCHEMA eventworks FROM ew_test_unsafe_parent`)
			_, _ = poolA.Exec(context.Background(), `REVOKE ALL ON SCHEMA eventworks FROM ew_test_unsafe_parent`)
			_, _ = poolA.Exec(context.Background(), `DROP ROLE IF EXISTS ew_test_unsafe_parent`)
		}()
		if _, err := poolA.Exec(ctx, `GRANT USAGE ON SCHEMA eventworks TO ew_test_unsafe_parent; GRANT DELETE ON eventworks.jobs TO ew_test_unsafe_parent; GRANT ew_test_unsafe_parent TO ew_runtime`); err != nil {
			t.Fatalf("grant inherited unsafe privilege: %v", err)
		}
		if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts); !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("expected inherited unsafe DELETE privilege to fail with ErrInvalidConfig, got %v", err)
		}
	}
}
