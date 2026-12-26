package postgres_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/migrations"
)

// TestPostgresPR07ApplyMigrationsAndGrants verifies F02, F02-A, F08, and F08-A
// against a real isolated disposable PostgreSQL database using independent pools:
//   - Authoritative live database, role, port, and disposable-sentinel check on
//     BOTH migrator pools and the runtime connection BEFORE any DROP SCHEMA.
//   - Fresh install, populated upgrade (v1->v5), idempotent rerun.
//   - Multi-session advisory-lock contention across TWO independent pools + real lock timeout.
//   - Existing unsafe column grant reconciled; PUBLIC table/column exposure fails closed
//     WITHOUT silently revoking PUBLIC.
//   - Unexpected schema view/function fails closed (F02-A).
//   - Transactional grant failure rollback leaves zero partial privileges.
//   - Migration commit ambiguity (ErrAmbiguousCommit) reconciles safely on rerun.
//   - Cluster-global inherited role test runs ONLY under explicit opt-in and
//     creates/cleans up strictly a uniquely named test-owned role.
func TestPostgresPR07ApplyMigrationsAndGrants(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()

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

	cfgB := cfgA
	cfgB.LockTimeout = 300 * time.Millisecond
	poolB, err := postgres.OpenMigratorPool(ctx, cfgB)
	if err != nil {
		t.Fatalf("OpenMigratorPool B: %v", err)
	}
	defer poolB.Close()

	// F08-A: Authoritative live identity, port, role, and disposable sentinel check
	// on BOTH independent migrator pools AND the runtime connection BEFORE DROP SCHEMA.
	verifyLiveDisposableTarget(t, ctx, env, poolA, poolB)

	if _, err := poolA.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`); err != nil {
		t.Fatalf("reset schema: %v", err)
	}

	opts := postgres.MigrateAndGrantOptions{
		MigrationsFS:     migrations.FS,
		ExpectedVersion:  postgres.CurrentSchemaVersion,
		RuntimeRole:      env.runtimeRole,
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
	if _, err := poolA.Exec(ctx, fmt.Sprintf(`REVOKE ALL ON SCHEMA eventworks FROM %s; REVOKE ALL ON ALL TABLES IN SCHEMA eventworks FROM %s;`, env.runtimeRole, env.runtimeRole)); err != nil {
		t.Fatalf("revoke runtimeRole before rollback test: %v", err)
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
	if err := poolA.QueryRow(ctx, `SELECT has_schema_privilege($1, 'eventworks', 'USAGE')`, env.runtimeRole).Scan(&hasUsageAfterRollback); err != nil {
		t.Fatalf("check runtimeRole usage after rollback: %v", err)
	}
	if hasUsageAfterRollback {
		t.Fatalf("failed grant transaction left partial USAGE privilege on %s", env.runtimeRole)
	}
	if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts); err != nil {
		t.Fatalf("restore clean grants failed: %v", err)
	}

	// 5. Direct unsafe column grant on runtimeRole reconciled by REVOKE ALL + GRANT.
	if _, err := poolA.Exec(ctx, fmt.Sprintf(`GRANT UPDATE (input_bytes) ON eventworks.jobs TO %s`, env.runtimeRole)); err != nil {
		t.Fatalf("grant unsafe column to runtimeRole: %v", err)
	}
	if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts); err != nil {
		t.Fatalf("ApplyMigrationsAndGrants should safely reconcile direct unsafe column grant: %v", err)
	}
	var stillHasUnsafeCol bool
	if err := poolA.QueryRow(ctx, `SELECT has_column_privilege($1, 'eventworks.jobs', 'input_bytes', 'UPDATE')`, env.runtimeRole).Scan(&stillHasUnsafeCol); err != nil || stillHasUnsafeCol {
		t.Fatalf("unsafe UPDATE(input_bytes) survived reconciliation: has=%v err=%v", stillHasUnsafeCol, err)
	}

	// 6. PUBLIC schema AND column-level privilege exposure fail closed WITHOUT silently revoking PUBLIC (F02-A).
	if _, err := poolA.Exec(ctx, `GRANT SELECT (id) ON eventworks.jobs TO PUBLIC`); err != nil {
		t.Fatalf("grant column select to PUBLIC: %v", err)
	}
	defer func() {
		_, _ = poolA.Exec(context.Background(), `REVOKE SELECT (id) ON eventworks.jobs FROM PUBLIC`)
	}()
	if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("expected PUBLIC column exposure to fail with ErrInvalidConfig, got %v", err)
	}
	var publicStillHasCol bool
	if err := poolA.QueryRow(ctx, `SELECT has_column_privilege('public', 'eventworks.jobs', 'id', 'SELECT')`).Scan(&publicStillHasCol); err != nil || !publicStillHasCol {
		t.Fatalf("ApplyMigrationsAndGrants must NOT silently revoke PUBLIC column privileges")
	}
	if _, err := poolA.Exec(ctx, `REVOKE SELECT (id) ON eventworks.jobs FROM PUBLIC`); err != nil {
		t.Fatalf("cleanup PUBLIC column grant: %v", err)
	}

	// 7. Unexpected schema view / SECURITY DEFINER function fails closed (F02-A).
	if _, err := poolA.Exec(ctx, `CREATE VIEW eventworks.v_unexpected AS SELECT 1 AS one`); err != nil {
		t.Fatalf("create unexpected view: %v", err)
	}
	if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts); !errors.Is(err, application.ErrInvalidConfig) {
		_, _ = poolA.Exec(ctx, `DROP VIEW IF EXISTS eventworks.v_unexpected`)
		t.Fatalf("expected unexpected view in eventworks to fail with ErrInvalidConfig, got %v", err)
	}
	if _, err := poolA.Exec(ctx, `DROP VIEW eventworks.v_unexpected`); err != nil {
		t.Fatalf("drop unexpected view: %v", err)
	}

	// 8. Reject migrator user itself and nonexistent roles.
	for _, badRole := range []string{env.target.MigratorUser, "nonexistent_ew_role"} {
		badOpts := opts
		badOpts.RuntimeRole = badRole
		if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, badOpts); !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("ApplyMigrationsAndGrants(%q): got err=%v, want ErrInvalidConfig", badRole, err)
		}
	}

	// 9. Cluster-global inherited/SET ROLE privilege test (F08-A):
	//    NEVER drops fixed shared role names; runs ONLY under explicit opt-in with
	//    a unique test-owned role name and skips honestly when unauthorized.
	t.Run("inherited_unsafe_object_privilege_disposable_role", func(t *testing.T) {
		if os.Getenv(roleAdminOptInEnv) != roleAdminOptInToken {
			t.Skipf("cluster-global role creation skipped unless %s=%s is explicitly set on a disposable cluster", roleAdminOptInEnv, roleAdminOptInToken)
		}
		var canCreateRole bool
		if err := poolA.QueryRow(ctx, `SELECT rolcreaterole OR rolsuper FROM pg_roles WHERE rolname = current_user`).Scan(&canCreateRole); err != nil || !canCreateRole {
			t.Skipf("migrator role lacks CREATEROLE/SUPERUSER privilege; inherited role negative control unexecuted")
		}
		var randBytes [6]byte
		if _, err := rand.Read(randBytes[:]); err != nil {
			t.Fatalf("generate unique role name: %v", err)
		}
		uniqueRole := "ew_tmp_role_" + hex.EncodeToString(randBytes[:])
		var preExists bool
		if err := poolA.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, uniqueRole).Scan(&preExists); err != nil || preExists {
			t.Fatalf("refusing to touch pre-existing cluster role %q (exists=%v err=%v)", uniqueRole, preExists, err)
		}
		if _, err := poolA.Exec(ctx, fmt.Sprintf(`CREATE ROLE %s NOLOGIN`, uniqueRole)); err != nil {
			t.Fatalf("create test-owned role %s: %v", uniqueRole, err)
		}
		defer func() {
			_, _ = poolA.Exec(context.Background(), fmt.Sprintf(`REVOKE %s FROM %s`, uniqueRole, env.runtimeRole))
			_, _ = poolA.Exec(context.Background(), fmt.Sprintf(`REVOKE ALL ON ALL TABLES IN SCHEMA eventworks FROM %s`, uniqueRole))
			_, _ = poolA.Exec(context.Background(), fmt.Sprintf(`REVOKE ALL ON SCHEMA eventworks FROM %s`, uniqueRole))
			_, _ = poolA.Exec(context.Background(), fmt.Sprintf(`DROP ROLE %s`, uniqueRole))
		}()
		if _, err := poolA.Exec(ctx, fmt.Sprintf(`GRANT USAGE ON SCHEMA eventworks TO %[1]s; GRANT DELETE ON eventworks.jobs TO %[1]s; GRANT %[1]s TO %[2]s`, uniqueRole, env.runtimeRole)); err != nil {
			t.Fatalf("grant inherited unsafe DELETE via test-owned role: %v", err)
		}
		if _, err := postgres.ApplyMigrationsAndGrants(ctx, poolA, opts); !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("expected inherited unsafe DELETE privilege to fail with ErrInvalidConfig, got %v", err)
		}
	})
}
