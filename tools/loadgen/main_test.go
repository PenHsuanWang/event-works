package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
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
	if _, isLB, err := ValidateTargetSafety(base); err != nil || !isLB {
		t.Fatalf("loopback default should pass with isLoopback=true: isLB=%v err=%v", isLB, err)
	}

	// F04-A: Dial-time loopback IP verification rejects non-loopback literal IPs.
	if _, err := verifyLoopbackDialAddress(context.Background(), nil, "127.0.0.1:8080"); err != nil {
		t.Fatalf("127.0.0.1:8080 should pass loopback dial verification: %v", err)
	}
	if _, err := verifyLoopbackDialAddress(context.Background(), nil, "[::1]:8080"); err != nil {
		t.Fatalf("[::1]:8080 should pass loopback dial verification: %v", err)
	}
	if _, err := verifyLoopbackDialAddress(context.Background(), nil, "198.51.100.10:8080"); err == nil {
		t.Fatalf("non-loopback IP 198.51.100.10 must be rejected by loopback dial guard")
	}

	// F04-A: Domain JobID contract parity (allows '+' per domain.ParseJobID, rejects '.'/'..').
	for _, validID := range []string{"job-1", "job+v1:abc_0.9"} {
		if _, err := domain.ParseJobID(validID); err != nil {
			t.Fatalf("domain.ParseJobID(%q) unexpected err: %v", validID, err)
		}
		if !isCanonicalJobID(validID) {
			t.Fatalf("isCanonicalJobID(%q) should accept valid domain JobID", validID)
		}
	}
	for _, invalidID := range []string{"", ".", "..", "job/escape", "job space"} {
		if isCanonicalJobID(invalidID) {
			t.Fatalf("isCanonicalJobID(%q) must reject invalid/non-canonical JobID", invalidID)
		}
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
			_, _, err := ValidateTargetSafety(cfg)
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
		if rep.QualificationStatus != QualFail {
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
		if rep.MeasuredCohort.HistoricalReplay == 0 || rep.MeasuredCohort.AcceptedNew != 0 || rep.HTTPInWindowAcceptedThroughputRPS != 0 || rep.HTTPTotalMeasuredAcceptedThroughputRPS != 0 {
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
	if rep.QualificationStatus != QualPass {
		t.Fatalf("expected QUALIFICATION_PASS, got %s (%v)", rep.QualificationStatus, rep.QualificationReasons)
	}
	if rep.DurableT7E2ELatency.Count == 0 || rep.DurableT7E2ELatency.TimestampBasis != "authoritative_history_accepted_to_completed_at" {
		t.Fatalf("expected authoritative ACCEPTED->COMPLETED timeline latencies, got %+v", rep.DurableT7E2ELatency)
	}
	if rep.FallbackProxyE2ELatency.Count != 0 {
		t.Fatalf("fallback proxy latency must stay 0 when authoritative timeline succeeds: %+v", rep.FallbackProxyE2ELatency)
	}
	if rep.MeasuredCohort.ConfirmedCompletedPostWindow == 0 {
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
	_, _, physEst, err := ValidateConfig(cfgPhys)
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
	if _, _, _, err := ValidateConfig(cfgSoak); err != nil {
		t.Fatalf("2-hour soak with adequate storage budget should validate cleanly: %v", err)
	}

	// Overflow guard on CurrentRetainedBytes near math.MaxInt64.
	cfgOverflow := DefaultConfig()
	cfgOverflow.CurrentRetainedBytes = math.MaxInt64 - 10
	if _, err := EstimateStorageBudget(cfgOverflow); err == nil {
		t.Fatalf("expected int64 overflow in EstimateStorageBudget to return error")
	}
}

// TestF04AAndF05AQualificationStatesSubsecondPrecisionAndBoundaries exercises all
// residual F04-A and F05-A regressions.
func TestF04AAndF05AQualificationStatesSubsecondPrecisionAndBoundaries(t *testing.T) {
	newOKAdmissionServer := func(jobStatus string, serveTimeline bool, acceptedAt, completedAt time.Time) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/api/v1/jobs" {
				id := "job-q-" + strings.TrimPrefix(r.Header.Get("Idempotency-Key"), "ewlg-")
				w.Header().Set("Location", "/api/v1/jobs/"+id)
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"job_id":"` + id + `","status":"ACCEPTED","status_url":"/api/v1/jobs/` + id + `","pipeline":"transform-demo"}`))
				return
			}
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/events") {
				if !serveTimeline {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"items":[{"seq_id":1,"transition":"ACCEPTED","at":"` + acceptedAt.Format(time.RFC3339Nano) + `"},{"seq_id":2,"transition":"COMPLETED","at":"` + completedAt.Format(time.RFC3339Nano) + `"}],"next_cursor":null}`))
				return
			}
			if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/jobs/") {
				id := strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/")
				if jobStatus == "ERROR_500" {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				// Intentionally second-truncated RFC3339 created_at/updated_at matching production dto.go!
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"job_id":"` + id + `","status":"` + jobStatus + `","status_url":"/api/v1/jobs/` + id + `","created_at":"` + acceptedAt.Truncate(time.Second).Format(time.RFC3339) + `","updated_at":"` + completedAt.Truncate(time.Second).Format(time.RFC3339) + `"}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
	}

	t.Run("skipped_completion_tracking_in_e2e_positive_is_incomplete_nonzero_exit", func(t *testing.T) {
		now := time.Now().UTC()
		ts := newOKAdmissionServer("COMPLETED", true, now, now.Add(10*time.Millisecond))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.WorkloadMode = ModeE2EPositive
		cfg.SkipCompletionTracking = true
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.QualificationStatus != QualIncomplete || cliExitCode(rep.QualificationStatus) == 0 {
			t.Fatalf("skipped completion tracking in e2e_positive MUST be QUALIFICATION_INCOMPLETE with non-zero exit: status=%s exit=%d", rep.QualificationStatus, cliExitCode(rep.QualificationStatus))
		}
	})

	t.Run("explicit_admission_only_mode_never_claims_qualification_pass", func(t *testing.T) {
		now := time.Now().UTC()
		ts := newOKAdmissionServer("COMPLETED", true, now, now.Add(10*time.Millisecond))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.WorkloadMode = ModeAdmissionOnly
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.QualificationStatus != QualAdmission {
			t.Fatalf("admission_only mode must report ADMISSION_ONLY (not QUALIFICATION_PASS), got %s", rep.QualificationStatus)
		}
	})

	t.Run("still_active_jobs_report_incomplete_and_zero_completions_fail", func(t *testing.T) {
		now := time.Now().UTC()
		ts := newOKAdmissionServer("PROCESSING", true, now, now)
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.MeasuredCohort.StillActive == 0 || rep.QualificationStatus != QualFail {
			t.Fatalf("zero confirmed completions with still-active jobs must fail e2e_positive: status=%s cohort=%+v", rep.QualificationStatus, rep.MeasuredCohort)
		}
	})

	t.Run("terminal_failed_jobs_fail_e2e_positive", func(t *testing.T) {
		now := time.Now().UTC()
		ts := newOKAdmissionServer("PROCESSING_FAILED", true, now, now)
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.MeasuredCohort.TerminalFailed == 0 || rep.QualificationStatus != QualFail {
			t.Fatalf("terminal failed jobs must yield QUALIFICATION_FAIL: %+v", rep)
		}
	})

	t.Run("incomplete_accounting_query_errors_prevent_pass", func(t *testing.T) {
		now := time.Now().UTC()
		ts := newOKAdmissionServer("ERROR_500", false, now, now)
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.MeasuredCohort.Unaccounted == 0 || rep.QualificationStatus == QualPass {
			t.Fatalf("unaccounted jobs must never yield QUALIFICATION_PASS: status=%s cohort=%+v", rep.QualificationStatus, rep.MeasuredCohort)
		}
	})

	t.Run("caller_canceled_stage_reports_canceled_incomplete_and_preserves_accepted_jobs", func(t *testing.T) {
		now := time.Now().UTC()
		ts := newOKAdmissionServer("COMPLETED", true, now, now.Add(15*time.Millisecond))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 30
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 2 * time.Second

		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()

		rep, err := Run(ctx, cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.HarnessStatus != "CANCELED" || rep.MeasurementWindowComplete || rep.QualificationStatus != QualIncomplete {
			t.Fatalf("caller cancellation must yield CANCELED + QUALIFICATION_INCOMPLETE: harness=%s complete=%v qual=%s",
				rep.HarnessStatus, rep.MeasurementWindowComplete, rep.QualificationStatus)
		}
		if rep.MeasuredCohort.TrackedAcceptedJobs == 0 || rep.MeasuredCohort.ConfirmedCompleted != rep.MeasuredCohort.TrackedAcceptedJobs {
			t.Fatalf("canceled stage must still reconcile all accepted jobs: %+v", rep.MeasuredCohort)
		}
	})

	t.Run("f05a_subsecond_timeline_precision_vs_second_truncated_fallback_exclusion", func(t *testing.T) {
		// 1. Subsecond timeline precision: ACCEPTED at .850s -> COMPLETED at .975s = exact 125ms,
		//    even though second-truncated created_at & updated_at are BOTH .000s (0ms diff!).
		baseSec := time.Now().UTC().Truncate(time.Second)
		accSub := baseSec.Add(850 * time.Millisecond)
		compSub := baseSec.Add(975 * time.Millisecond)
		tsSub := newOKAdmissionServer("COMPLETED", true, accSub, compSub)
		defer tsSub.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = tsSub.URL
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond

		repSub, err := Run(context.Background(), cfg, "", tsSub.Client())
		if err != nil {
			t.Fatalf("Run subsecond failed: %v", err)
		}
		if repSub.DurableT7E2ELatency.Count == 0 || repSub.DurableT7E2ELatency.P50Ms < 124.0 || repSub.DurableT7E2ELatency.P50Ms > 126.0 {
			t.Fatalf("expected exact ~125ms subsecond ACCEPTED->COMPLETED latency, got %+v", repSub.DurableT7E2ELatency)
		}
		if repSub.FallbackProxyE2ELatency.Count != 0 {
			t.Fatalf("fallback latency should be empty when authoritative timeline succeeded: %+v", repSub.FallbackProxyE2ELatency)
		}

		// 2. When /events is forbidden (fallback only), NEVER fold fallback completions into
		//    authoritative InWindowDeliveredThroughputRPS or DurableT7E2ELatency, AND
		//    e2e_positive MUST remain QUALIFICATION_INCOMPLETE (never QUALIFICATION_PASS; F04-B)!
		tsFallback := newOKAdmissionServer("COMPLETED", false, time.Now().UTC(), time.Now().UTC())
		defer tsFallback.Close()
		cfgFB := cfg
		cfgFB.TargetURL = tsFallback.URL

		repFB, err := Run(context.Background(), cfgFB, "", tsFallback.Client())
		if err != nil {
			t.Fatalf("Run fallback failed: %v", err)
		}
		if repFB.DurableT7E2ELatency.Count != 0 || repFB.InWindowDeliveredThroughputRPS != 0 {
			t.Fatalf("fallback timestamps must NEVER pollute authoritative T7 latency or InWindowDeliveredThroughputRPS: %+v", repFB)
		}
		if repFB.FallbackProxyE2ELatency.Count == 0 {
			t.Fatalf("expected fallback proxy latency recorded separately: %+v", repFB.FallbackProxyE2ELatency)
		}
		if repFB.AdmissionEvidenceStatus != EvidencePass || repFB.DurableAccountingStatus != EvidencePass {
			t.Fatalf("expected AdmissionEvidenceStatus=PASS and DurableAccountingStatus=PASS, got adm=%s dur=%s",
				repFB.AdmissionEvidenceStatus, repFB.DurableAccountingStatus)
		}
		if repFB.AuthoritativePerfEvidenceStatus != EvidenceIncomplete || repFB.QualificationStatus != QualIncomplete || cliExitCode(repFB.QualificationStatus) != 3 {
			t.Fatalf("missing authoritative timeline evidence MUST yield AuthoritativePerfEvidenceStatus=INCOMPLETE and QUALIFICATION_INCOMPLETE (exit 3), got perf=%s qual=%s exit=%d reasons=%v",
				repFB.AuthoritativePerfEvidenceStatus, repFB.QualificationStatus, cliExitCode(repFB.QualificationStatus), repFB.QualificationReasons)
		}
	})
}

// TestF04BEvidenceSeparationThroughputTimeBasisAndAmbiguous5xxReconciliation verifies:
//   - Separated admission, durable accounting, authoritative perf, and overall statuses;
//   - Explicit HTTP client observation-time labeling for accepted throughput;
//   - Non-503 HTTP 5xx (500, 502, 504) treated as uncertain admission outcomes with
//     exact-byte Idempotency-Key reconciliation and unresolved outcome preservation.
func TestF04BEvidenceSeparationThroughputTimeBasisAndAmbiguous5xxReconciliation(t *testing.T) {
	t.Run("ambiguous_502_504_500_reconcile_with_exact_bytes_and_complete_end_to_end", func(t *testing.T) {
		var (
			mu         sync.Mutex
			seenKeys   = make(map[string][]byte)
			ambigCodes = []int{http.StatusBadGateway, http.StatusGatewayTimeout, http.StatusInternalServerError}
			reqIdx     int
		)
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/api/v1/jobs" {
				body, _ := io.ReadAll(r.Body)
				idemKey := r.Header.Get("Idempotency-Key")
				mu.Lock()
				prev, existed := seenKeys[idemKey]
				if !existed {
					// Simulate durable admission commit followed by proxy/server 502/504/500 on response path!
					seenKeys[idemKey] = bytes.Clone(body)
					code := ambigCodes[reqIdx%len(ambigCodes)]
					reqIdx++
					mu.Unlock()
					w.WriteHeader(code)
					_, _ = w.Write([]byte(`{"code":"GATEWAY_ERROR","message":"response lost after commit"}`))
					return
				}
				mu.Unlock()
				// Verify exact byte-for-byte replay of original body!
				if !bytes.Equal(prev, body) {
					t.Errorf("reconciliation replay mutated request body for key %s", idemKey)
					w.WriteHeader(http.StatusConflict)
					return
				}
				id := "job-rec-" + strings.TrimPrefix(idemKey, "ewlg-")
				w.Header().Set("Location", "/api/v1/jobs/"+id)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"job_id":"` + id + `","status":"ACCEPTED","status_url":"/api/v1/jobs/` + id + `","pipeline":"transform-demo"}`))
				return
			}
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/events") {
				now := time.Now().UTC()
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"items":[{"seq_id":1,"transition":"ACCEPTED","at":"` + now.Add(-12*time.Millisecond).Format(time.RFC3339Nano) + `"},{"seq_id":2,"transition":"COMPLETED","at":"` + now.Format(time.RFC3339Nano) + `"}],"next_cursor":null}`))
				return
			}
			if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/jobs/") {
				id := strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/")
				now := time.Now().UTC().Truncate(time.Second).Format(time.RFC3339)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"job_id":"` + id + `","status":"COMPLETED","status_url":"/api/v1/jobs/` + id + `","created_at":"` + now + `","updated_at":"` + now + `"}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 30
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 200 * time.Millisecond
		cfg.ReconcileTimeout = 5 * time.Second

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.MeasuredCohort.Ambiguous5xxInitial < 3 || rep.MeasuredCohort.UnknownInitialOutcomes < 3 {
			t.Fatalf("expected 502/504/500 to be tracked as ambiguous uncertain outcomes: %+v", rep.MeasuredCohort)
		}
		if rep.MeasuredCohort.ReconciledAccepted != rep.MeasuredCohort.Ambiguous5xxInitial || rep.MeasuredCohort.UnresolvedUnknownOutcomes != 0 {
			t.Fatalf("expected all 502/504/500 outcomes reconciled via exact-byte replay: %+v", rep.MeasuredCohort)
		}
		if rep.MeasuredCohort.ConfirmedCompleted != rep.MeasuredCohort.ReconciledAccepted {
			t.Fatalf("all reconciled jobs must be tracked to durable COMPLETED: %+v", rep.MeasuredCohort)
		}
		if rep.AcceptedThroughputTimeBasis != "client_http_response_observation_time" || rep.DeliveredThroughputTimeBasis != "authoritative_history_completed_at" {
			t.Fatalf("unexpected throughput time bases: accepted=%q delivered=%q", rep.AcceptedThroughputTimeBasis, rep.DeliveredThroughputTimeBasis)
		}
		if rep.HTTPInWindowAcceptedThroughputRPS <= 0 || rep.AdmissionEvidenceStatus != EvidencePass ||
			rep.DurableAccountingStatus != EvidencePass || rep.AuthoritativePerfEvidenceStatus != EvidencePass ||
			rep.QualificationStatus != QualPass {
			t.Fatalf("expected full PASS after clean reconciliation + authoritative timeline: %+v", rep)
		}
	})

	t.Run("unresolved_502_504_never_silently_dropped_and_fails_qualification", func(t *testing.T) {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusGatewayTimeout)
			_, _ = w.Write([]byte(`{"code":"GATEWAY_TIMEOUT","message":"upstream timed out"}`))
		}))
		defer ts.Close()

		cfg := DefaultConfig()
		cfg.TargetURL = ts.URL
		cfg.RateRPS = 20
		cfg.Concurrency = 1
		cfg.Warmup = 0
		cfg.Duration = 150 * time.Millisecond

		rep, err := Run(context.Background(), cfg, "", ts.Client())
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if rep.MeasuredCohort.Ambiguous5xxInitial == 0 || rep.MeasuredCohort.UnknownInitialOutcomes == 0 || rep.MeasuredCohort.UnresolvedUnknownOutcomes == 0 {
			t.Fatalf("persistent 504 must be preserved as unresolved unknown outcome: %+v", rep.MeasuredCohort)
		}
		if rep.AdmissionEvidenceStatus != EvidenceFail || rep.QualificationStatus != QualFail || cliExitCode(rep.QualificationStatus) != 2 {
			t.Fatalf("unresolved 504 must yield AdmissionEvidenceStatus=FAIL and QUALIFICATION_FAIL (exit 2): adm=%s qual=%s",
				rep.AdmissionEvidenceStatus, rep.QualificationStatus)
		}
	})
}
