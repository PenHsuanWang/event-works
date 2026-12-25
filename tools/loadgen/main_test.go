package main

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/httpapi"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/passthrough"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
)

// stubVerifier & stubAdmission prove F01 against the REAL httpapi.NewAdmissionHandler,
// REAL httpapi.ParseAdmissionEnvelope, REAL schema.NewValidator, and REAL processors.
type stubVerifier struct {
	principal application.Principal
}

func (v stubVerifier) Verify(_ context.Context, token string) (application.Principal, error) {
	if token != "valid-synthetic-token" {
		return application.Principal{}, application.ErrUnauthenticated
	}
	return v.principal, nil
}

type realSchemaAdmission struct {
	validator application.SchemaValidator
	schemaID  string
	mu        sync.Mutex
	seq       int
	byKey     map[application.IdempotencyKey]application.JobSnapshot
	bodies    map[application.IdempotencyKey]application.RequestFingerprint
}

func (a *realSchemaAdmission) Admit(ctx context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	key := cmd.Scope().Key()
	if snap, ok := a.byKey[key]; ok {
		if a.bodies[key] != cmd.Fingerprint() {
			return application.AdmissionOutcome{}, application.ErrIdempotencyConflict
		}
		return application.AdmissionOutcome{Status: application.AdmissionStatusReplayed, Job: snap}, nil
	}
	if err := a.validator.ValidatePayload(ctx, a.schemaID, cmd.Payload()); err != nil {
		return application.AdmissionOutcome{}, err
	}
	a.seq++
	jobID, err := domain.ParseJobID("job-f01-" + strings.Repeat("0", 4) + string(rune('0'+a.seq)))
	if err != nil {
		return application.AdmissionOutcome{}, err
	}
	rev, _ := domain.ParsePipelineRevision("rev-1")
	now := time.Now().UTC()
	snap := application.JobSnapshot{
		JobID:         jobID,
		Status:        domain.JobStateAccepted,
		Pipeline:      cmd.Pipeline(),
		Revision:      rev,
		CorrelationID: cmd.CorrelationID(),
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	a.byKey[key] = snap
	a.bodies[key] = cmd.Fingerprint()
	return application.AdmissionOutcome{Status: application.AdmissionStatusCreated, Job: snap}, nil
}

// TestF01LoadgenMatchesRealAdmissionParserHandlerSchemaAndProcessors directly proves
// loadgen envelopes pass REAL httpapi.ParseAdmissionEnvelope, REAL httpapi.NewAdmissionHandler,
// REAL Draft 2020-12 input/output schemas, and BOTH transform and passthrough processors.
func TestF01LoadgenMatchesRealAdmissionParserHandlerSchemaAndProcessors(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	inSchemaBytes, err := os.ReadFile(filepath.Join(repoRoot, "schemas", "input-v1.schema.json"))
	if err != nil {
		t.Fatalf("read input-v1.schema.json: %v", err)
	}
	outSchemaBytes, err := os.ReadFile(filepath.Join(repoRoot, "schemas", "output-v1.schema.json"))
	if err != nil {
		t.Fatalf("read output-v1.schema.json: %v", err)
	}

	validator, err := schema.NewValidator(map[string][]byte{
		"input-v1.schema.json":  inSchemaBytes,
		"output-v1.schema.json": outSchemaBytes,
	})
	if err != nil {
		t.Fatalf("schema.NewValidator: %v", err)
	}

	pID, _ := domain.ParsePipelineID("transform-demo")
	principal, err := application.NewPrincipal("https://idp.test", "loadgen-sub", []string{"submitter"}, nil)
	if err != nil {
		t.Fatalf("NewPrincipal: %v", err)
	}
	authz, err := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
		"submitter": {
			Capabilities:     []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob},
			AllowedPipelines: []domain.PipelineID{pID},
		},
	}, nil)
	if err != nil {
		t.Fatalf("NewPolicyAuthorizer: %v", err)
	}

	adm := &realSchemaAdmission{
		validator: validator,
		schemaID:  "input-v1.schema.json",
		byKey:     make(map[application.IdempotencyKey]application.JobSnapshot),
		bodies:    make(map[application.IdempotencyKey]application.RequestFingerprint),
	}
	handler, err := httpapi.NewAdmissionHandler(httpapi.AdmissionHandlerConfig{
		Verifier:   stubVerifier{principal: principal},
		Authorizer: authz,
		Admission:  adm,
		Limits:     httpapi.DefaultAdmissionLimits(),
	})
	if err != nil {
		t.Fatalf("NewAdmissionHandler: %v", err)
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/jobs" && r.Method == http.MethodPost {
			handler.ServeHTTP(w, r)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()

	txProc := transform.New()
	ptProc := passthrough.New()

	for _, profile := range []string{"transform", "passthrough"} {
		for idx, size := range []int{1024, 10240, 102400} {
			body, idemKey, err := BuildSyntheticRequestBody("transform-demo", profile, "f01-run", int64(idx+1), size)
			if err != nil {
				t.Fatalf("BuildSyntheticRequestBody(%s, %d): %v", profile, size, err)
			}

			// 1. Direct real ParseAdmissionEnvelope check.
			env, err := httpapi.ParseAdmissionEnvelope(context.Background(), body, 32, 131072)
			if err != nil {
				t.Fatalf("real ParseAdmissionEnvelope rejected loadgen body (%s, %d): %v", profile, size, err)
			}
			if env.Pipeline.String() != "transform-demo" {
				t.Fatalf("pipeline = %q, want transform-demo", env.Pipeline)
			}
			if len(env.Payload) != size {
				t.Fatalf("exact payload size = %d, want %d", len(env.Payload), size)
			}
			if env.CorrelationID.IsZero() {
				t.Fatalf("expected valid metadata.correlation_id")
			}

			// 2. Direct real schema + real processor execution check.
			if err := validator.ValidatePayload(context.Background(), "input-v1.schema.json", env.Payload); err != nil {
				t.Fatalf("input-v1.schema.json rejected (%s, %d): %v", profile, size, err)
			}
			jobID, _ := domain.ParseJobID("job-f01-proc-1")
			rev, _ := domain.ParsePipelineRevision("rev-1")
			procKey := transform.Key()
			if profile == "passthrough" {
				procKey = passthrough.Key()
			}
			pipeRef, err := domain.NewPipelineRef(env.Pipeline, rev, procKey)
			if err != nil {
				t.Fatalf("NewPipelineRef: %v", err)
			}
			procInput, err := application.NewProcessInput(jobID, pipeRef, env.Payload, env.Metadata)
			if err != nil {
				t.Fatalf("NewProcessInput: %v", err)
			}
			if profile == "transform" {
				res, err := txProc.Process(context.Background(), procInput)
				if err != nil {
					t.Fatalf("transform processor failed (%d): %v", size, err)
				}
				if err := validator.ValidatePayload(context.Background(), "output-v1.schema.json", res.Data()); err != nil {
					t.Fatalf("output-v1.schema.json rejected transform output (%d): %v", size, err)
				}
			} else {
				res, err := ptProc.Process(context.Background(), procInput)
				if err != nil {
					t.Fatalf("passthrough processor failed (%d): %v", size, err)
				}
				if !bytes.Equal(res.Data(), env.Payload) {
					t.Fatalf("passthrough altered payload bytes")
				}
			}

			// 3. Direct real httpapi.NewAdmissionHandler HTTP 202 + exact replay HTTP 200 check.
			// Use unique idempotency key per profile+size.
			realKey := idemKey + "-" + profile
			status1, loc1, raw1, err := sendAdmissionOnce(context.Background(), ts.Client(), ts.URL+"/api/v1/jobs", "valid-synthetic-token", realKey, body)
			if err != nil || status1 != http.StatusAccepted {
				t.Fatalf("real handler initial POST (%s, %d): status=%d err=%v body=%s", profile, size, status1, err, string(raw1))
			}
			if _, err := validateAdmissionSuccessResponse(status1, loc1, raw1, "transform-demo"); err != nil {
				t.Fatalf("real handler 202 failed loadgen DTO validation: %v", err)
			}
			status2, loc2, raw2, err := sendAdmissionOnce(context.Background(), ts.Client(), ts.URL+"/api/v1/jobs", "valid-synthetic-token", realKey, body)
			if err != nil || status2 != http.StatusOK {
				t.Fatalf("real handler exact replay (%s, %d): status=%d err=%v", profile, size, status2, err)
			}
			if _, err := validateAdmissionSuccessResponse(status2, loc2, raw2, "transform-demo"); err != nil {
				t.Fatalf("real handler 200 replay failed loadgen DTO validation: %v", err)
			}
		}
	}
}

func TestF04TargetBoundaryAndUniqueRunID(t *testing.T) {
	base := DefaultConfig()
	if _, err := ValidateTargetSafety(base); err != nil {
		t.Fatalf("loopback default should pass: %v", err)
	}

	// Independent unique RunID generation.
	id1, err := GenerateUniqueRunID()
	if err != nil {
		t.Fatalf("GenerateUniqueRunID 1: %v", err)
	}
	id2, err := GenerateUniqueRunID()
	if err != nil {
		t.Fatalf("GenerateUniqueRunID 2: %v", err)
	}
	if id1 == id2 {
		t.Fatalf("independent runs must generate unique RunIDs, both got %q", id1)
	}

	cases := []struct {
		name   string
		mutate func(*Config)
		ok     bool
	}{
		{"ipv6_loopback", func(c *Config) { c.TargetURL = "http://[::1]:8080" }, true},
		{"userinfo_credentials_rejected", func(c *Config) { c.TargetURL = "http://user:pass@127.0.0.1:8080" }, false},
		{"query_string_rejected", func(c *Config) { c.TargetURL = "http://127.0.0.1:8080?foo=bar" }, false},
		{"fragment_rejected", func(c *Config) { c.TargetURL = "http://127.0.0.1:8080#frag" }, false},
		{"path_prefix_rejected", func(c *Config) { c.TargetURL = "http://127.0.0.1:8080/api" }, false},
		{"placeholder_example_invalid_rejected", func(c *Config) {
			c.TargetURL = "https://api.eventworks.example.invalid"
			c.AllowAuthorizedTarget = true
			c.ConfirmTargetHost = "api.eventworks.example.invalid"
		}, false},
		{"production_host_rejected", func(c *Config) {
			c.TargetURL = "https://api.prod.internal:8443"
			c.AllowAuthorizedTarget = true
			c.ConfirmTargetHost = "api.prod.internal"
		}, false},
		{"unconfirmed_external_rejected", func(c *Config) { c.TargetURL = "https://staging-ew.internal:8443" }, false},
		{"mismatched_confirm_host_rejected", func(c *Config) {
			c.TargetURL = "https://staging-ew.internal:8443"
			c.AllowAuthorizedTarget = true
			c.ConfirmTargetHost = "wrong.internal"
		}, false},
		{"external_http_without_insecure_flag_rejected", func(c *Config) {
			c.TargetURL = "http://staging-ew.internal:8080"
			c.AllowAuthorizedTarget = true
			c.ConfirmTargetHost = "staging-ew.internal"
		}, false},
		{"authorized_external_https_confirmed", func(c *Config) {
			c.TargetURL = "https://staging-ew.internal:8443"
			c.AllowAuthorizedTarget = true
			c.ConfirmTargetHost = "staging-ew.internal"
		}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base
			tc.mutate(&cfg)
			_, err := ValidateTargetSafety(cfg)
			if tc.ok && err != nil {
				t.Fatalf("expected valid target, got: %v", err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("expected target rejection for %s", tc.name)
			}
		})
	}
}

func TestF04RedirectMalformedDTOUnknownPreservationAndWarmupStop(t *testing.T) {
	t.Run("redirect_rejected_never_followed", func(t *testing.T) {
		var escaped atomic.Bool
		evilTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			escaped.Store(true)
			w.WriteHeader(http.StatusAccepted)
		}))
		defer evilTarget.Close()

		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, evilTarget.URL+"/api/v1/jobs", http.StatusTemporaryRedirect)
		}))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 200 * time.Millisecond
		cfg.SkipCompletionTracking = true

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if escaped.Load() {
			t.Fatalf("HTTP client followed redirect to external target!")
		}
		if rep.MeasuredCohort.RedirectRejected == 0 || !rep.StopConditions.AutomaticTriggered || rep.QualificationStatus != "QUALIFICATION_FAIL" {
			t.Fatalf("redirect must trigger stop condition & QUALIFICATION_FAIL: %+v", rep)
		}
	})

	t.Run("malformed_202_body_never_counted_as_acceptance", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"job_id":"..","status":"BOGUS","status_url":"/wrong"}`))
		}))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond
		cfg.SkipCompletionTracking = true

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.MeasuredCohort.AcceptedNew != 0 || rep.MeasuredCohort.MalformedSuccessResponses == 0 || rep.QualificationStatus != "QUALIFICATION_FAIL" {
			t.Fatalf("malformed 202 must fail qualification and never count as accepted: %+v", rep)
		}
	})

	t.Run("unknown_outcome_preserved_when_replay_returns_non_success", func(t *testing.T) {
		var attempts atomic.Int64
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := attempts.Add(1)
			if n == 1 {
				// Canonical ambiguous commit / dependency unavailable response.
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"code":"DEPENDENCY_UNAVAILABLE","message":"unresolved","correlation_id":"c1"}`))
				return
			}
			// Subsequent 400/503 does NOT prove initial request did not commit!
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"code":"DEPENDENCY_UNAVAILABLE","message":"still down","correlation_id":"c2"}`))
		}))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 10
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond
		cfg.SkipCompletionTracking = true

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.MeasuredCohort.UnknownInitialOutcomes == 0 || rep.MeasuredCohort.UnresolvedUnknownOutcomes == 0 {
			t.Fatalf("unknown outcome must stay unresolved when replay fails: %+v", rep.MeasuredCohort)
		}
		if rep.QualificationStatus != "QUALIFICATION_FAIL" {
			t.Fatalf("unresolved unknown outcomes must yield QUALIFICATION_FAIL, got %s", rep.QualificationStatus)
		}
	})

	t.Run("warmup_CAPACITY_UNAVAILABLE_triggers_stop_and_preserves_accepted_jobs", func(t *testing.T) {
		var count atomic.Int64
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/api/v1/jobs" {
				n := count.Add(1)
				if n == 1 {
					w.Header().Set("Location", "/api/v1/jobs/job-w1")
					w.WriteHeader(http.StatusAccepted)
					_, _ = w.Write([]byte(`{"job_id":"job-w1","status":"ACCEPTED","status_url":"/api/v1/jobs/job-w1","pipeline":"transform-demo"}`))
					return
				}
				// Canonical production capacity-integrity gate response code!
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"code":"CAPACITY_UNAVAILABLE","message":"paused","correlation_id":"c-gate"}`))
				return
			}
			if r.Method == http.MethodGet && r.URL.Path == "/api/v1/jobs/job-w1" {
				now := time.Now().UTC().Format(time.RFC3339Nano)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"job_id":"job-w1","status":"COMPLETED","status_url":"/api/v1/jobs/job-w1","created_at":"` + now + `","updated_at":"` + now + `"}`))
				return
			}
			if r.Method == http.MethodGet && r.URL.Path == "/api/v1/jobs/job-w1/events" {
				now := time.Now().UTC().Format(time.RFC3339Nano)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"items":[{"seq_id":1,"transition":"COMPLETED","at":"` + now + `"}],"next_cursor":null}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 40
		cfg.Concurrency = 1
		cfg.Warmup = 500 * time.Millisecond
		cfg.Duration = 500 * time.Millisecond
		cfg.ReconcileTimeout = 5 * time.Second

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if !rep.IntegrityGateTripped || !rep.StopConditions.AutomaticTriggered || rep.StopConditions.AutomaticPhase != "warmup" {
			t.Fatalf("CAPACITY_UNAVAILABLE during warmup must abort immediately in warmup phase: %+v", rep.StopConditions)
		}
		if rep.HarnessStatus != "STOPPED_EARLY" || rep.QualificationStatus != "QUALIFICATION_FAIL" {
			t.Fatalf("expected STOPPED_EARLY + QUALIFICATION_FAIL, got harness=%s qual=%s", rep.HarnessStatus, rep.QualificationStatus)
		}
		if rep.WarmupCohort.TrackedAcceptedJobs != 1 || rep.WarmupCohort.ConfirmedCompleted != 1 {
			t.Fatalf("warmup accepted job must still be reconciled after early stop: %+v", rep.WarmupCohort)
		}
	})

	t.Run("historical_replay_excluded_from_new_accepted_throughput_and_zero_admissions_fail", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "/api/v1/jobs/job-old")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"job_id":"job-old","status":"COMPLETED","status_url":"/api/v1/jobs/job-old","pipeline":"transform-demo"}`))
		}))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond
		cfg.SkipCompletionTracking = true

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.MeasuredCohort.HistoricalReplay == 0 || rep.MeasuredCohort.AcceptedNew != 0 || rep.AcceptedThroughputRPS != 0 {
			t.Fatalf("historical 200 replays must never count as new accepted throughput: %+v", rep)
		}
		if rep.QualificationStatus != "QUALIFICATION_FAIL" {
			t.Fatalf("zero new admissions & unexpected historical replay must fail qualification: %+v", rep)
		}
	})
}

func TestF05AuthoritativeT7TimelineMeasurementWindowAndStorageEstimator(t *testing.T) {
	// 1. Verify authoritative COMPLETED history timestamp vs distinct updated_at
	//    AND strict in-window delivered throughput separation.
	var seq atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/v1/jobs" {
			id := "job-m-" + strings.TrimPrefix(r.Header.Get("Idempotency-Key"), "ewlg-")
			w.Header().Set("Location", "/api/v1/jobs/"+id)
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"job_id":"` + id + `","status":"ACCEPTED","status_url":"/api/v1/jobs/` + id + `","pipeline":"transform-demo"}`))
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/events") {
			// Authoritative T7 COMPLETED history timestamp is 15ms after created_at (inside window),
			// intentionally distinct from job.updated_at (500ms later!).
			n := seq.Add(1)
			t7Time := time.Now().UTC().Add(-40 * time.Millisecond)
			if n%2 == 0 {
				// Simulate a post-window drain completion (outside measurement window).
				t7Time = time.Now().UTC().Add(10 * time.Second)
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"items":[{"seq_id":1,"transition":"ACCEPTED","at":"` + t7Time.Add(-15*time.Millisecond).Format(time.RFC3339Nano) + `"},{"seq_id":2,"transition":"COMPLETED","at":"` + t7Time.Format(time.RFC3339Nano) + `"}],"next_cursor":null}`))
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/jobs/") {
			id := strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/")
			created := time.Now().UTC().Add(-55 * time.Millisecond)
			updated := created.Add(500 * time.Millisecond) // Intentionally distinct from T7!
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"job_id":"` + id + `","status":"COMPLETED","status_url":"/api/v1/jobs/` + id + `","created_at":"` + created.Format(time.RFC3339Nano) + `","updated_at":"` + updated.Format(time.RFC3339Nano) + `"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()

	cfg := DefaultConfig()
	cfg.TargetURL = ts.URL
	cfg.RateRPS = 20
	cfg.Concurrency = 2
	cfg.Warmup = 0
	cfg.Duration = 200 * time.Millisecond
	cfg.ReconcileTimeout = 5 * time.Second

	rep, err := Run(context.Background(), cfg, "SECRET_TOKEN_F05_NEVER_LOG", ts.Client())
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if rep.QualificationStatus != "QUALIFICATION_PASS" {
		t.Fatalf("expected QUALIFICATION_PASS, got %s (%v)", rep.QualificationStatus, rep.QualificationFailures)
	}
	if rep.DurableT7E2ELatency.Count == 0 || rep.DurableT7E2ELatency.TimestampBasis != "authoritative_t7_completed_history_at" {
		t.Fatalf("expected authoritative T7 timeline latencies, got %+v", rep.DurableT7E2ELatency)
	}
	if rep.JobUpdatedAtProxyLatency.Count != 0 {
		t.Fatalf("proxy updated_at latency must stay 0 when authoritative timeline succeeds: %+v", rep.JobUpdatedAtProxyLatency)
	}
	if rep.MeasuredCohort.PostWindowDrainCompleted == 0 {
		t.Fatalf("expected post-window completions separated from in-window delivered throughput: %+v", rep.MeasuredCohort)
	}
	rawJSON, _ := json.Marshal(rep)
	if strings.Contains(string(rawJSON), "SECRET_TOKEN_F05_NEVER_LOG") {
		t.Fatalf("report leaked bearer token!")
	}

	// 2. Verify storage estimator accounts for durable MaxActiveJobs reservations,
	//    physical storage budget, 2-hour soak duration bounds, and int64 overflow.
	cfgRes := DefaultConfig()
	cfgRes.PayloadBytes = 1024
	cfgRes.RateRPS = 10
	cfgRes.Concurrency = 2
	cfgRes.MaxActiveJobs = 100
	cfgRes.Warmup = 0
	cfgRes.Duration = 20 * time.Second // 200 jobs -> DurableReservationJobs should be 100 (NOT 2!)
	est, err := EstimateStorageBudget(cfgRes)
	if err != nil {
		t.Fatalf("EstimateStorageBudget: %v", err)
	}
	if est.DurableReservationJobs != 100 {
		t.Fatalf("DurableReservationJobs = %d, want 100 (must account for MaxActiveJobs, not just HTTP concurrency)", est.DurableReservationJobs)
	}

	// Physical storage budget exceeded fails closed even when logical budget fits.
	cfgPhys := cfgRes
	cfgPhys.PhysicalStorageBudget = 1024 // Tiny physical ceiling
	_, physEst, err := ValidateConfig(cfgPhys)
	if err == nil || physEst.WithinPhysicalBudget || physEst.WithinBudget {
		t.Fatalf("expected physical storage budget violation to fail closed: est=%+v err=%v", physEst, err)
	}

	// Approved 2-hour soak + 5m warm-up passes duration validation when storage budget is provisioned.
	cfgSoak := DefaultConfig()
	cfgSoak.Warmup = 5 * time.Minute
	cfgSoak.Duration = 2 * time.Hour
	cfgSoak.RateRPS = 10
	cfgSoak.PayloadBytes = 1024
	cfgSoak.LogicalStorageBudget = 2 << 30  // 2 GiB isolated test quota
	cfgSoak.PhysicalStorageBudget = 8 << 30 // 8 GiB physical headroom
	if _, _, err := ValidateConfig(cfgSoak); err != nil {
		t.Fatalf("2-hour soak with adequate storage budget should validate cleanly: %v", err)
	}

	// Overflow guard on CurrentRetainedBytes near math.MaxInt64.
	cfgOverflow := DefaultConfig()
	cfgOverflow.CurrentRetainedBytes = math.MaxInt64 - 10
	if _, err := EstimateStorageBudget(cfgOverflow); err == nil {
		t.Fatalf("expected int64 overflow in EstimateStorageBudget to return error")
	}
}
