package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateTargetSafety(t *testing.T) {
	base := DefaultConfig()
	if _, err := ValidateTargetSafety(base); err != nil {
		t.Fatalf("loopback default should pass: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*Config)
		ok     bool
	}{
		{
			name:   "ipv6_loopback_allowed",
			mutate: func(c *Config) { c.TargetURL = "http://[::1]:8080" },
			ok:     true,
		},
		{
			name: "placeholder_example_invalid_rejected",
			mutate: func(c *Config) {
				c.TargetURL = "https://api.eventworks.example.invalid"
				c.AllowAuthorizedTarget = true
				c.ConfirmTargetHost = "api.eventworks.example.invalid"
			},
			ok: false,
		},
		{
			name: "production_named_host_always_rejected",
			mutate: func(c *Config) {
				c.TargetURL = "https://api.prod.internal:8443"
				c.AllowAuthorizedTarget = true
				c.ConfirmTargetHost = "api.prod.internal"
			},
			ok: false,
		},
		{
			name:   "external_host_without_authorization_rejected",
			mutate: func(c *Config) { c.TargetURL = "https://staging-ew.internal:8443" },
			ok:     false,
		},
		{
			name: "external_host_with_mismatched_confirmation_rejected",
			mutate: func(c *Config) {
				c.TargetURL = "https://staging-ew.internal:8443"
				c.AllowAuthorizedTarget = true
				c.ConfirmTargetHost = "other.internal"
			},
			ok: false,
		},
		{
			name: "external_http_without_insecure_opt_in_rejected",
			mutate: func(c *Config) {
				c.TargetURL = "http://staging-ew.internal:8080"
				c.AllowAuthorizedTarget = true
				c.ConfirmTargetHost = "staging-ew.internal"
			},
			ok: false,
		},
		{
			name: "authorized_external_https_confirmed_allowed",
			mutate: func(c *Config) {
				c.TargetURL = "https://staging-ew.internal:8443"
				c.AllowAuthorizedTarget = true
				c.ConfirmTargetHost = "staging-ew.internal"
			},
			ok: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mutate(&cfg)
			_, err := ValidateTargetSafety(cfg)
			if tc.ok && err != nil {
				t.Fatalf("expected valid target, got error: %v", err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("expected target safety rejection for %s", tc.name)
			}
		})
	}
}

func TestStorageBudgetEstimationFailsClosedUnderZ1NoPurge(t *testing.T) {
	// 100 KiB payload at 100 req/s for 60s = 6,000 jobs -> > 1.8 GiB logical bytes,
	// which MUST fail closed against the 256 MiB dev logical storage budget.
	oversized := DefaultConfig()
	oversized.PayloadBytes = 102400
	oversized.RateRPS = 100
	oversized.Warmup = 0
	oversized.Duration = 60 * time.Second
	oversized.LogicalStorageBudget = 268435456

	_, est, err := ValidateConfig(oversized)
	if err == nil {
		t.Fatalf("expected Z-1 storage budget check to fail closed; estimate=%+v", est)
	}
	if est.WithinBudget {
		t.Fatalf("expected WithinBudget=false, got %+v", est)
	}
	if est.ProjectedPeakLogicalBytes <= oversized.LogicalStorageBudget {
		t.Fatalf("expected projected peak > budget, got %+v", est)
	}

	// Small 1 KiB stage fits comfortably inside 256 MiB budget.
	small := DefaultConfig()
	small.PayloadBytes = 1024
	small.RateRPS = 10
	small.Warmup = 0
	small.Duration = 10 * time.Second
	_, smallEst, err := ValidateConfig(small)
	if err != nil {
		t.Fatalf("expected small stage to fit budget: %v", err)
	}
	if !smallEst.WithinBudget || smallEst.EstimatedPhysicalWALBytes < smallEst.ProjectedCommittedBytes*3 {
		t.Fatalf("unexpected small stage estimate: %+v", smallEst)
	}
}

func TestSyntheticPayloadsMatchCandidateSizesAndValidJSON(t *testing.T) {
	for _, size := range []int{1024, 10240, 102400} {
		raw, key, err := BuildSyntheticRequestBody("transform-demo", "transform", "run1", 42, size)
		if err != nil {
			t.Fatalf("size %d failed: %v", size, err)
		}
		if !strings.HasPrefix(key, "ewlg-run1-") {
			t.Fatalf("unexpected idempotency key: %q", key)
		}
		if !json.Valid(raw) {
			t.Fatalf("generated body for size %d is not valid JSON", size)
		}
		var env struct {
			PipelineID    string          `json:"pipeline_id"`
			CorrelationID string          `json:"correlation_id"`
			Payload       json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("unmarshal envelope: %v", err)
		}
		if len(env.Payload) < size || len(env.Payload) > size+64 {
			t.Fatalf("payload len = %d, want close to %d", len(env.Payload), size)
		}
	}
}

func TestUnknownAdmissionOutcomeReconcilesViaExactIdempotencyReplay(t *testing.T) {
	var (
		mu       sync.Mutex
		seenKeys = make(map[string]string) // idemKey -> jobID
		reqCount atomic.Int64
	)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/v1/jobs" {
			n := reqCount.Add(1)
			idem := r.Header.Get("Idempotency-Key")
			_, _ = io.ReadAll(r.Body)

			mu.Lock()
			existing, ok := seenKeys[idem]
			if !ok {
				existing = "job-" + idem
				seenKeys[idem] = existing
			}
			mu.Unlock()

			// Simulate lost HTTP response after durable job creation on first request!
			if n == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error_code":"AMBIGUOUS_COMMIT"}`))
				return
			}
			if ok {
				// Replay returns 200 with the original durably created job_id.
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"job_id":"` + existing + `","status":"ACCEPTED"}`))
				return
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"job_id":"` + existing + `","status":"ACCEPTED"}`))
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/jobs/") {
			id := strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/")
			now := time.Now().UTC()
			created := now.Add(-25 * time.Millisecond).Format(time.RFC3339Nano)
			updated := now.Format(time.RFC3339Nano)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"job_id":"` + id + `","status":"COMPLETED","created_at":"` + created + `","updated_at":"` + updated + `"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()

	cfg := DefaultConfig()
	cfg.TargetURL = ts.URL
	cfg.PayloadBytes = 1024
	cfg.RateRPS = 20
	cfg.Concurrency = 1
	cfg.Warmup = 0
	cfg.Duration = 250 * time.Millisecond
	cfg.ReconcileTimeout = 5 * time.Second

	rep, err := Run(context.Background(), cfg, "SECRET_TOKEN_MUST_NOT_APPEAR", ts.Client())
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if rep.UnknownInitialOutcomes < 1 {
		t.Fatalf("expected at least 1 unknown initial outcome, got %+v", rep)
	}
	if rep.AcceptedReconciled < 1 {
		t.Fatalf("expected unknown outcome to reconcile via exact idempotency replay, got %+v", rep)
	}
	if rep.UnresolvedUnknownOutcomes != 0 {
		t.Fatalf("expected 0 unresolved unknown outcomes, got %+v", rep)
	}
	if rep.ReconciledCompletedJobs != rep.TrackedAcceptedJobs || rep.TrackedAcceptedJobs == 0 {
		t.Fatalf("expected every accepted job accounted as COMPLETED: tracked=%d completed=%d", rep.TrackedAcceptedJobs, rep.ReconciledCompletedJobs)
	}
	if rep.DurableE2EProxyLatency.Count != rep.ReconciledCompletedJobs {
		t.Fatalf("expected durable E2E proxy latency recorded for all completed jobs: %+v", rep.DurableE2EProxyLatency)
	}

	// Ensure report serialization never leaks bearer token.
	rawRep, _ := json.Marshal(rep)
	if strings.Contains(string(rawRep), "SECRET_TOKEN_MUST_NOT_APPEAR") {
		t.Fatalf("loadgen report leaked bearer token!")
	}
}

func TestStopConditionDistinguishesQuotaRejectionFromUnexpected5xxAndIntegrityGate(t *testing.T) {
	// 1. Quota 429 rejections must NOT trigger unexpected 5xx abort condition.
	tsQuota := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error_code":"CAPACITY_EXCEEDED"}`))
	}))
	defer tsQuota.Close()

	cfg := DefaultConfig()
	cfg.TargetURL = tsQuota.URL
	cfg.RateRPS = 50
	cfg.Concurrency = 2
	cfg.Warmup = 0
	cfg.Duration = 200 * time.Millisecond
	cfg.MinSamplesForAbort = 5
	cfg.SkipCompletionTracking = true

	repQuota, err := Run(context.Background(), cfg, "", tsQuota.Client())
	if err != nil {
		t.Fatalf("quota Run failed: %v", err)
	}
	if repQuota.QuotaRejected == 0 || repQuota.StopConditionTriggered {
		t.Fatalf("quota rejections must not trip unexpected 5xx abort: %+v", repQuota)
	}

	// 2. Integrity gate error MUST immediately trip stop condition.
	tsGate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error_code":"CAPACITY_INTEGRITY_BLOCKED"}`))
	}))
	defer tsGate.Close()

	cfgGate := cfg
	cfgGate.TargetURL = tsGate.URL
	repGate, err := Run(context.Background(), cfgGate, "", tsGate.Client())
	if err != nil {
		t.Fatalf("gate Run failed: %v", err)
	}
	if !repGate.IntegrityGateTripped || !repGate.StopConditionTriggered {
		t.Fatalf("integrity gate must trigger immediate abort: %+v", repGate)
	}
}
