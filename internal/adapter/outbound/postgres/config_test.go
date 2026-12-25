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
	// Least-privilege assertions (F05-A + PR05 Decision O): no DDL, no DELETE, no TRUNCATE,
	// no broad table-level UPDATE on jobs or publications, and no UPDATE on immutable tables.
	forbidden := []string{
		"DELETE",
		"TRUNCATE",
		"GRANT CREATE",
		"INSERT ON eventworks.jobs",
		"UPDATE ON eventworks.publications",
		"UPDATE ON eventworks.jobs",
		"UPDATE ON eventworks.results",
		"UPDATE ON eventworks.job_history",
		"UPDATE ON eventworks.idempotency_keys",
		"UPDATE ON eventworks.pipeline_revisions",
		"input_purged_at",
		"result_purged_at",
	}
	for _, f := range forbidden {
		if strings.Contains(sql, f) {
			t.Fatalf("GrantRuntimeRoleSQL unexpectedly granted %q:\n%s", f, sql)
		}
	}
	// Verify column-scoped publications UPDATE contains ONLY approved mutable lifecycle columns
	// and excludes all immutable event identity/payload columns.
	const pubGrantStart = "GRANT UPDATE ("
	const pubGrantEnd = ") ON eventworks.publications TO ew_runtime;"
	endIdx := strings.Index(sql, pubGrantEnd)
	if endIdx < 0 {
		t.Fatalf("GrantRuntimeRoleSQL missing column-scoped publications UPDATE grant:\n%s", sql)
	}
	startIdx := strings.LastIndex(sql[:endIdx], pubGrantStart)
	if startIdx < 0 {
		t.Fatalf("GrantRuntimeRoleSQL malformed publications UPDATE grant:\n%s", sql)
	}
	pubColsRaw := sql[startIdx+len(pubGrantStart) : endIdx]
	pubCols := make(map[string]bool)
	for _, part := range strings.Split(pubColsRaw, ",") {
		col := strings.TrimSpace(part)
		if col != "" {
			pubCols[col] = true
		}
	}
	for _, immut := range []string{"event_id", "job_id", "topic", "partition_key", "value_bytes", "headers", "created_at"} {
		if pubCols[immut] {
			t.Fatalf("GrantRuntimeRoleSQL unexpectedly granted UPDATE on immutable publications column %q:\n%s", immut, sql)
		}
	}
	for _, mutable := range []string{"state", "attempt_total", "generation", "generation_attempt", "deadline", "next_at", "lease_owner", "lease_fence", "lease_until", "ack_topic", "ack_partition", "ack_offset", "ack_at", "failure_code", "failure_retryable", "updated_at"} {
		if !pubCols[mutable] {
			t.Fatalf("GrantRuntimeRoleSQL missing required mutable publications column %q:\n%s", mutable, sql)
		}
	}

	// Unsafe identifiers rejected.
	for _, bad := range []string{"", "ew_runtime; DROP SCHEMA eventworks", "EW_UPPER", "1bad", "a-b"} {
		if _, err := postgres.GrantRuntimeRoleSQL(bad); !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("unsafe role %q err = %v, want ErrInvalidConfig", bad, err)
		}
	}
}
