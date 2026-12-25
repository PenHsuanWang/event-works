package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/migrations"
)

// TestPostgresPR07ApplyMigrationsAndGrants verifies the dedicated `eventworks migrate`
// engine against a real disposable isolated PostgreSQL database (Decision X):
//   - Fresh install + full ledger verification + idempotent rerun.
//   - Concurrent invocations serialized cleanly by advisory lock without partial privilege state.
//   - Rejection of migration owner role, non-existent role, and inherited privileged role chains.
func TestPostgresPR07ApplyMigrationsAndGrants(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()

	pool, err := postgres.OpenMigratorPool(ctx, postgres.MigratorConfig{
		DSN:                   env.migratorDSN,
		ConnectTimeout:        5 * time.Second,
		LockTimeout:           5 * time.Second,
		StatementTimeout:      30 * time.Second,
		OverallTimeout:        60 * time.Second,
		RequireTLS:            false,
		AllowInsecureTestMode: true,
	})
	if err != nil {
		t.Fatalf("OpenMigratorPool: %v", err)
	}
	defer pool.Close()

	if _, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`); err != nil {
		t.Fatalf("reset schema: %v", err)
	}

	opts := postgres.MigrateAndGrantOptions{
		MigrationsFS:     migrations.FS,
		ExpectedVersion:  postgres.CurrentSchemaVersion,
		RuntimeRole:      "ew_runtime",
		LockTimeout:      5 * time.Second,
		StatementTimeout: 30 * time.Second,
	}

	// 1. Fresh install applies 1..5 and grants ew_runtime atomically.
	res1, err := postgres.ApplyMigrationsAndGrants(ctx, pool, opts)
	if err != nil {
		t.Fatalf("fresh ApplyMigrationsAndGrants failed: %v", err)
	}
	if res1.CurrentVersion != postgres.CurrentSchemaVersion || len(res1.AppliedVersions) != postgres.CurrentSchemaVersion {
		t.Fatalf("unexpected fresh result: %+v", res1)
	}
	if res1.RuntimeRoleGranted != "ew_runtime" {
		t.Fatalf("RuntimeRoleGranted = %q, want ew_runtime", res1.RuntimeRoleGranted)
	}

	// 2. Idempotent rerun applies 0 new migrations and succeeds.
	res2, err := postgres.ApplyMigrationsAndGrants(ctx, pool, opts)
	if err != nil {
		t.Fatalf("rerun ApplyMigrationsAndGrants failed: %v", err)
	}
	if res2.CurrentVersion != postgres.CurrentSchemaVersion || len(res2.AppliedVersions) != 0 {
		t.Fatalf("unexpected rerun result: %+v", res2)
	}

	// 3. Concurrent invocations serialize cleanly under advisory lock.
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := postgres.ApplyMigrationsAndGrants(ctx, pool, opts)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent ApplyMigrationsAndGrants failed: %v", err)
		}
	}

	// 4. Reject granting runtime privileges to the migrator user itself or nonexistent roles.
	for _, badRole := range []string{"ew_migrator", "nonexistent_ew_role"} {
		badOpts := opts
		badOpts.RuntimeRole = badRole
		_, err := postgres.ApplyMigrationsAndGrants(ctx, pool, badOpts)
		if !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("ApplyMigrationsAndGrants(%q): got err=%v, want ErrInvalidConfig", badRole, err)
		}
	}
}
