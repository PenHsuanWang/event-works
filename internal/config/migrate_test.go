package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadMigrateValidDefaultsAndOverrides(t *testing.T) {
	env := map[string]string{
		"EVENTWORKS_MIGRATOR_DSN":              "postgres://ew_migrator:secret-pw-123@db.internal:5432/eventworks?sslmode=verify-full",
		"EVENTWORKS_RUNTIME_ROLE":              "ew_runtime",
		"EVENTWORKS_MIGRATE_CONNECT_TIMEOUT":   "4s",
		"EVENTWORKS_MIGRATE_LOCK_TIMEOUT":      "6s",
		"EVENTWORKS_MIGRATE_STATEMENT_TIMEOUT": "25s",
		"EVENTWORKS_MIGRATE_TIMEOUT":           "45s",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	cfg, err := LoadMigrate(lookup)
	if err != nil {
		t.Fatalf("LoadMigrate failed: %v", err)
	}
	if !cfg.RequireTLS || cfg.AllowInsecureTestMode {
		t.Fatalf("unexpected TLS defaults: %+v", cfg)
	}
	if cfg.RuntimeRole != "ew_runtime" {
		t.Fatalf("RuntimeRole = %q, want ew_runtime", cfg.RuntimeRole)
	}
	if cfg.ConnectTimeout != 4*time.Second || cfg.LockTimeout != 6*time.Second || cfg.StatementTimeout != 25*time.Second || cfg.OverallTimeout != 45*time.Second {
		t.Fatalf("unexpected timeouts: %+v", cfg)
	}
	if strings.Contains(cfg.String(), "secret-pw-123") || !strings.Contains(cfg.String(), "<redacted>") {
		t.Fatalf("MigrateConfig.String() leaked DSN or missed redaction: %s", cfg.String())
	}

	// Default timeout check.
	minimal, err := LoadMigrate(func(k string) (string, bool) {
		if k == "EVENTWORKS_MIGRATOR_DSN" {
			return "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-full", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("minimal LoadMigrate failed: %v", err)
	}
	if minimal.ConnectTimeout != 5*time.Second || minimal.LockTimeout != 5*time.Second || minimal.StatementTimeout != 30*time.Second || minimal.OverallTimeout != 60*time.Second {
		t.Fatalf("unexpected default timeouts: %+v", minimal)
	}
}

func TestLoadMigrateRejectsRuntimeFallbackTLSAndTimeoutViolations(t *testing.T) {
	validDSN := "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-full"

	cases := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "no_fallback_to_runtime_database_dsn",
			env: map[string]string{
				"EVENTWORKS_DATABASE_DSN": validDSN,
			},
		},
		{
			name: "missing_sslmode_rejected_by_default",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN": "postgres://ew_migrator:pw@db.internal:5432/eventworks",
			},
		},
		{
			name: "sslmode_require_rejected",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN": "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=require",
			},
		},
		{
			name: "sslmode_verify_ca_rejected",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN": "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-ca",
			},
		},
		{
			name: "require_tls_false_without_isolated_test_opt_in_rejected",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN":        "postgres://ew_migrator:pw@127.0.0.1:5432/eventworks?sslmode=disable",
				"EVENTWORKS_MIGRATE_REQUIRE_TLS": "false",
			},
		},
		{
			name: "require_tls_true_with_insecure_opt_in_rejected",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN":                     validDSN,
				"EVENTWORKS_MIGRATE_REQUIRE_TLS":              "true",
				"EVENTWORKS_MIGRATE_ALLOW_INSECURE_TEST_MODE": "true",
			},
		},
		{
			name: "empty_explicit_timeout_rejected",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN":    validDSN,
				"EVENTWORKS_MIGRATE_TIMEOUT": "",
			},
		},
		{
			name: "lock_timeout_exceeds_statement_timeout",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN":              validDSN,
				"EVENTWORKS_MIGRATE_LOCK_TIMEOUT":      "20s",
				"EVENTWORKS_MIGRATE_STATEMENT_TIMEOUT": "10s",
			},
		},
		{
			name: "statement_timeout_exceeds_overall_timeout",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN":              validDSN,
				"EVENTWORKS_MIGRATE_STATEMENT_TIMEOUT": "40s",
				"EVENTWORKS_MIGRATE_TIMEOUT":           "30s",
			},
		},
		{
			name: "connect_plus_lock_exceeds_overall_timeout",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN":            validDSN,
				"EVENTWORKS_MIGRATE_CONNECT_TIMEOUT": "8s",
				"EVENTWORKS_MIGRATE_LOCK_TIMEOUT":    "8s",
				"EVENTWORKS_MIGRATE_TIMEOUT":         "15s",
			},
		},
		{
			name: "forbidden_public_runtime_role",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN": validDSN,
				"EVENTWORKS_RUNTIME_ROLE": "public",
			},
		},
		{
			name: "forbidden_postgres_runtime_role",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN": validDSN,
				"EVENTWORKS_RUNTIME_ROLE": "postgres",
			},
		},
		{
			name: "forbidden_pg_prefixed_runtime_role",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN": validDSN,
				"EVENTWORKS_RUNTIME_ROLE": "pg_read_all_data",
			},
		},
		{
			name: "unsafe_sql_injection_runtime_role",
			env: map[string]string{
				"EVENTWORKS_MIGRATOR_DSN": validDSN,
				"EVENTWORKS_RUNTIME_ROLE": "ew_runtime; DROP SCHEMA eventworks",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadMigrate(func(k string) (string, bool) {
				v, ok := tc.env[k]
				return v, ok
			})
			if err == nil {
				t.Fatalf("expected LoadMigrate error for %s, got nil", tc.name)
			}
		})
	}

	// Explicit isolated-test opt-in succeeds cleanly.
	iso, err := LoadMigrate(func(k string) (string, bool) {
		switch k {
		case "EVENTWORKS_MIGRATOR_DSN":
			return "postgres://ew_migrator:pw@127.0.0.1:5432/eventworks_test?sslmode=disable", true
		case "EVENTWORKS_MIGRATE_REQUIRE_TLS":
			return "false", true
		case "EVENTWORKS_MIGRATE_ALLOW_INSECURE_TEST_MODE":
			return "true", true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatalf("explicit isolated test opt-in should succeed: %v", err)
	}
	if iso.RequireTLS || !iso.AllowInsecureTestMode {
		t.Fatalf("unexpected isolated test flags: %+v", iso)
	}
}
