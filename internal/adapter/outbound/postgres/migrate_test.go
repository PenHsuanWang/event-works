package postgres

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
)

func TestMigratorConfigValidationAndGrantRoleGuards(t *testing.T) {
	valid := MigratorConfig{
		DSN:              "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-full",
		ConnectTimeout:   5 * time.Second,
		LockTimeout:      5 * time.Second,
		StatementTimeout: 30 * time.Second,
		OverallTimeout:   60 * time.Second,
		RequireTLS:       true,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid MigratorConfig failed: %v", err)
	}

	// Reject verify-ca, missing sslmode, insecure without opt-in, invalid timeouts.
	badCases := []struct {
		name   string
		mutate func(*MigratorConfig)
	}{
		{"empty_dsn", func(c *MigratorConfig) { c.DSN = "" }},
		{"missing_sslmode", func(c *MigratorConfig) { c.DSN = "postgres://ew_migrator:pw@db.internal:5432/eventworks" }},
		{"verify_ca_not_verify_full", func(c *MigratorConfig) {
			c.DSN = "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-ca"
		}},
		{"duplicate_sslmode", func(c *MigratorConfig) {
			c.DSN = "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-full&sslmode=disable"
		}},
		{"insecure_without_explicit_opt_in", func(c *MigratorConfig) {
			c.DSN = "postgres://ew_migrator:pw@127.0.0.1:5432/eventworks?sslmode=disable"
			c.RequireTLS = false
		}},
		{"both_tls_and_insecure", func(c *MigratorConfig) { c.AllowInsecureTestMode = true }},
		{"lock_exceeds_statement", func(c *MigratorConfig) { c.LockTimeout = 35 * time.Second }},
		{"statement_exceeds_overall", func(c *MigratorConfig) { c.StatementTimeout = 65 * time.Second }},
		{"connect_plus_lock_exceeds_overall", func(c *MigratorConfig) {
			c.ConnectTimeout = 40 * time.Second
			c.LockTimeout = 25 * time.Second
		}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			err := cfg.Validate()
			if !errors.Is(err, application.ErrInvalidConfig) {
				t.Fatalf("%s: got err=%v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}

	// Verify GrantRuntimeRoleSQL rejects forbidden roles and never revokes PUBLIC silently.
	for _, badRole := range []string{"", "public", "PUBLIC", "postgres", "pg_read_all_data", "pg_monitor", "current_user", "session_user", "ew-runtime", "ew;DROP"} {
		if _, err := GrantRuntimeRoleSQL(badRole); !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("GrantRuntimeRoleSQL(%q): got err=%v, want ErrInvalidConfig", badRole, err)
		}
	}
	sqlText, err := GrantRuntimeRoleSQL("ew_runtime")
	if err != nil || sqlText == "" {
		t.Fatalf("GrantRuntimeRoleSQL(ew_runtime) failed: %v", err)
	}
	if strings.Contains(strings.ToUpper(sqlText), "FROM PUBLIC") {
		t.Fatalf("GrantRuntimeRoleSQL must not silently revoke PUBLIC privileges")
	}

	// Verify ApplyMigrationsAndGrants rejects nil pool / forbidden role before DB I/O.
	if _, err := ApplyMigrationsAndGrants(context.Background(), nil, MigrateAndGrantOptions{}); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("nil pool should fail with ErrInvalidConfig, got %v", err)
	}
	memFS := fstest.MapFS{
		"0001_init.sql": &fstest.MapFile{Data: []byte("SELECT 1;")},
	}
	if _, err := loadMigrations(memFS); err != nil {
		t.Fatalf("loadMigrations valid fs failed: %v", err)
	}
}

func TestApprovedRuntimePrivilegeMatrixConsistency(t *testing.T) {
	matrix := ApprovedRuntimePrivilegeMatrix()
	if len(matrix) != 10 {
		t.Fatalf("expected 10 schema-v5 tables in privilege matrix, got %d", len(matrix))
	}
	byTable := make(map[string]RuntimePrivilegeSpec, len(matrix))
	for _, s := range matrix {
		byTable[s.Table] = s
		// Disjoint allowed vs denied columns.
		for _, c := range s.AllowedInsertCols {
			if slices.Contains(s.DeniedInsertCols, c) {
				t.Fatalf("table %s insert column %q in both allowed and denied", s.Table, c)
			}
		}
		for _, c := range s.AllowedUpdateCols {
			if slices.Contains(s.DeniedUpdateCols, c) {
				t.Fatalf("table %s update column %q in both allowed and denied", s.Table, c)
			}
		}
	}

	// Verify immutable & tombstone protection in matrix.
	jobs := byTable["jobs"]
	for _, mustDenyUpd := range []string{"id", "principal_issuer", "principal_subject", "input_bytes", "traceparent", "input_purged_at", "result_purged_at"} {
		if !slices.Contains(jobs.DeniedUpdateCols, mustDenyUpd) {
			t.Fatalf("jobs matrix missing denied UPDATE column %q", mustDenyUpd)
		}
	}
	for _, mustDenyIns := range []string{"input_purged_at", "result_purged_at"} {
		if !slices.Contains(jobs.DeniedInsertCols, mustDenyIns) {
			t.Fatalf("jobs matrix missing denied INSERT column %q", mustDenyIns)
		}
	}
	pubs := byTable["publications"]
	for _, mustDenyUpd := range []string{"event_id", "job_id", "topic", "partition_key", "value_bytes", "headers", "created_at"} {
		if !slices.Contains(pubs.DeniedUpdateCols, mustDenyUpd) {
			t.Fatalf("publications matrix missing denied UPDATE column %q", mustDenyUpd)
		}
	}
	cas := byTable["config_activation_state"]
	if cas.AllowTableInsert || cas.AllowTableUpdate || !slices.Contains(cas.DeniedUpdateCols, "id") {
		t.Fatalf("config_activation_state matrix must forbid INSERT and UPDATE(id)")
	}
}

func TestClassifyMigrationCommitErrorPreservesAmbiguity(t *testing.T) {
	err := classifyMigrationCommitError("commit migration 5", errors.New("connection reset by peer"))
	if !errors.Is(err, application.ErrAmbiguousCommit) {
		t.Fatalf("expected ErrAmbiguousCommit for transport error, got %v", err)
	}
}
