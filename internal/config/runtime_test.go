package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/config"
)

func TestDurableRuntimeConfigValidationAndRedaction(t *testing.T) {
	cfg := config.DefaultDurableRuntimeConfig()
	cfg.Postgres.DSN = "postgres://ew_runtime:super-secret-pass@db.example.internal:5432/eventworks?sslmode=verify-full"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid default DurableRuntimeConfig rejected: %v", err)
	}
	if strings.Contains(cfg.Postgres.String(), "super-secret-pass") {
		t.Fatalf("PostgresConfig.String leaked DSN secret: %s", cfg.Postgres.String())
	}

	// Reject insecure DSN when RequireTLS is true.
	badTLS := cfg
	badTLS.Postgres.DSN = "postgres://ew_runtime:pass@127.0.0.1:5432/eventworks?sslmode=disable"
	if err := badTLS.Validate(); err == nil {
		t.Fatal("expected RequireTLS=true to reject sslmode=disable")
	}

	// Reject RequireTLS=false without explicit AllowInsecureTestMode.
	noFlag := badTLS
	noFlag.Postgres.RequireTLS = false
	if err := noFlag.Validate(); err == nil {
		t.Fatal("expected RequireTLS=false without AllowInsecureTestMode to be rejected")
	}

	// Allow explicit isolated test mode.
	testMode := noFlag
	testMode.Postgres.AllowInsecureTestMode = true
	if err := testMode.Validate(); err != nil {
		t.Fatalf("explicit AllowInsecureTestMode should be valid: %v", err)
	}

	// Cross-field failures.
	cases := []struct {
		name   string
		mutate func(*config.DurableRuntimeConfig)
	}{
		{"claim_batch_gt_slots", func(c *config.DurableRuntimeConfig) { c.ClaimBatchSize = c.WorkerSlots + 1 }},
		{"renewal_lte_op_timeout", func(c *config.DurableRuntimeConfig) { c.RenewalInterval = c.Postgres.OperationTimeout }},
		{"lease_lt_3x_renewal", func(c *config.DurableRuntimeConfig) { c.LeaseDuration = 2 * c.RenewalInterval }},
		{"deadline_lt_attempt", func(c *config.DurableRuntimeConfig) { c.ProcessingDeadline = c.AttemptTimeout - time.Second }},
		{"retry_max_lt_base", func(c *config.DurableRuntimeConfig) { c.RetryMaxDelay = c.RetryBaseDelay / 2 }},
		{"event_lt_result", func(c *config.DurableRuntimeConfig) { c.MaxEventValueBytes = c.MaxResultBytes - 1 }},
		{"logical_lt_reservation", func(c *config.DurableRuntimeConfig) { c.MaxLogicalBytes = c.MaxResultBytes }},
		{"lock_gt_op_timeout", func(c *config.DurableRuntimeConfig) {
			c.Postgres.LockTimeout = c.Postgres.OperationTimeout + time.Second
		}},
		{"min_conns_gt_max", func(c *config.DurableRuntimeConfig) { c.Postgres.MinConns = c.Postgres.MaxConns + 1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := cfg
			tc.mutate(&bad)
			if err := bad.Validate(); err == nil {
				t.Fatalf("%s: expected validation error", tc.name)
			}
		})
	}
}
