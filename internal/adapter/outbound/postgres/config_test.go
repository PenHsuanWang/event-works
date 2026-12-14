package postgres_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/application"
)

func validPostgresConfig() postgres.Config {
	return postgres.Config{
		DSN:              "postgres://ew_runtime:secret@db.internal:5432/eventworks?sslmode=verify-full",
		MaxConns:         10,
		MinConns:         0,
		ConnectTimeout:   5 * time.Second,
		OperationTimeout: 2 * time.Second,
		LockTimeout:      1 * time.Second,
		StatementTimeout: 2 * time.Second,
		MaxConnLifetime:  30 * time.Minute,
		MaxConnIdleTime:  5 * time.Minute,
		RequireTLS:       true,
	}
}

func TestPostgresConfigValidation(t *testing.T) {
	cfg := validPostgresConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*postgres.Config)
	}{
		{"empty_dsn", func(c *postgres.Config) { c.DSN = "" }},
		{"non_pg_scheme", func(c *postgres.Config) { c.DSN = "mysql://u:p@localhost/db" }},
		{"tls_required_with_disable", func(c *postgres.Config) { c.DSN = "postgres://u:p@localhost/db?sslmode=disable" }},
		{"f04_tls_required_rejects_require", func(c *postgres.Config) { c.DSN = "postgres://u:p@db.internal:5432/db?sslmode=require" }},
		{"f04_tls_required_rejects_verify_ca", func(c *postgres.Config) { c.DSN = "postgres://u:p@db.internal:5432/db?sslmode=verify-ca" }},
		{"f04_tls_required_rejects_prefer", func(c *postgres.Config) { c.DSN = "postgres://u:p@db.internal:5432/db?sslmode=prefer" }},
		{"f04_tls_required_rejects_duplicate_sslmode", func(c *postgres.Config) {
			c.DSN = "postgres://u:p@db.internal:5432/db?sslmode=verify-full&sslmode=disable"
		}},
		{"f04_tls_required_rejects_missing_sslmode", func(c *postgres.Config) { c.DSN = "postgres://u:p@db.internal:5432/db" }},
		{"both_tls_and_insecure", func(c *postgres.Config) { c.RequireTLS = true; c.AllowInsecureTestMode = true }},
		{"insecure_without_flag", func(c *postgres.Config) { c.RequireTLS = false; c.AllowInsecureTestMode = false }},
		{"zero_max_conns", func(c *postgres.Config) { c.MaxConns = 0 }},
		{"lock_gt_op_timeout", func(c *postgres.Config) { c.LockTimeout = 3 * time.Second }},
		{"stmt_gt_op_timeout", func(c *postgres.Config) { c.StatementTimeout = 3 * time.Second }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := validPostgresConfig()
			tc.mutate(&bad)
			if err := bad.Validate(); !errors.Is(err, application.ErrInvalidConfig) {
				t.Fatalf("%s: err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}
}

func TestGrantRuntimeRoleSQLLeastPrivilege(t *testing.T) {
	sql, err := postgres.GrantRuntimeRoleSQL("ew_runtime")
	if err != nil {
		t.Fatalf("GrantRuntimeRoleSQL failed: %v", err)
	}
	// Least-privilege assertions (F05-A): no DDL, no DELETE, no TRUNCATE, no UPDATE on
	// publications or immutable tables, and no broad table-level UPDATE on jobs.
	forbidden := []string{
		"DELETE",
		"TRUNCATE",
		"GRANT CREATE",
		"UPDATE ON eventworks.publications",
		"UPDATE ON eventworks.jobs",
		"UPDATE ON eventworks.results",
		"UPDATE ON eventworks.job_history",
		"UPDATE ON eventworks.idempotency_keys",
		"UPDATE ON eventworks.pipeline_revisions",
	}
	for _, f := range forbidden {
		if strings.Contains(sql, f) {
			t.Fatalf("GrantRuntimeRoleSQL unexpectedly granted %q:\n%s", f, sql)
		}
	}

	// Unsafe identifiers rejected.
	for _, bad := range []string{"", "ew_runtime; DROP SCHEMA eventworks", "EW_UPPER", "1bad", "a-b"} {
		if _, err := postgres.GrantRuntimeRoleSQL(bad); !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("unsafe role %q err = %v, want ErrInvalidConfig", bad, err)
		}
	}
}
