package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/httpapi"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

type stubVerifier struct {
	principals map[string]application.Principal
}

func (s *stubVerifier) Verify(_ context.Context, credential string) (application.Principal, error) {
	if p, ok := s.principals[credential]; ok {
		return p, nil
	}
	return application.Principal{}, application.ErrUnauthenticated
}

type stubAdmissionPort struct {
	called atomic.Int32
	fn     func(ctx context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error)
}

func (s *stubAdmissionPort) Admit(ctx context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
	s.called.Add(1)
	if s.fn != nil {
		return s.fn(ctx, cmd)
	}
	return application.AdmissionOutcome{}, errors.New("unexpected Admit call")
}

// failOnReadBody fails the test immediately if the handler attempts to read the
// body before authentication completes.
type failOnReadBody struct {
	t *testing.T
}

func (f *failOnReadBody) Read(_ []byte) (int, error) {
	f.t.Error("request body was read before authentication succeeded")
	return 0, io.EOF
}

func (f *failOnReadBody) Close() error { return nil }

type errReader struct{}

func (errReader) Read(_ []byte) (int, error) { return 0, errors.New("simulated read error") }
func (errReader) Close() error               { return nil }

func newTestAdmissionHarness(t *testing.T, limits httpapi.AdmissionLimits, admitFn func(context.Context, application.AdmissionCommand) (application.AdmissionOutcome, error)) (http.Handler, *stubAdmissionPort) {
	t.Helper()
	pipeTransform, _ := domain.ParsePipelineID("default-transform")
	pipeOther, _ := domain.ParsePipelineID("other-pipeline")

	alice, _ := application.NewPrincipal("https://idp.example", "alice", []string{"submitter-transform"}, nil)
	readerOnly, _ := application.NewPrincipal("https://idp.example", "bob-reader", []string{"reader-only"}, nil)
	nobody, _ := application.NewPrincipal("https://idp.example", "nobody", nil, nil)

	verifier := &stubVerifier{
		principals: map[string]application.Principal{
			"tok-alice":  alice,
			"tok-reader": readerOnly,
			"tok-nobody": nobody,
		},
	}
	authz, err := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
		"submitter-transform": {
			Capabilities:     []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob},
			AllowedPipelines: []domain.PipelineID{pipeTransform},
		},
		"reader-only": {
			Capabilities: []application.Capability{application.CapReadOwnJob},
		},
		"submitter-other": {
			Capabilities:     []application.Capability{application.CapSubmitPipeline},
			AllowedPipelines: []domain.PipelineID{pipeOther},
		},
	}, nil)
	if err != nil {
		t.Fatalf("NewPolicyAuthorizer: %v", err)
	}

	port := &stubAdmissionPort{fn: admitFn}
	h, err := httpapi.NewAdmissionHandler(httpapi.AdmissionHandlerConfig{
		Verifier:              verifier,
		Authorizer:            authz,
		Admission:             port,
		Limits:                limits,
		GenerateCorrelationID: func() application.CorrelationID { return "corr-generated" },
	})
	if err != nil {
		t.Fatalf("NewAdmissionHandler: %v", err)
	}
	return h, port
}

func TestAuthBeforeLargeBodyReadAndHeaders(t *testing.T) {
	h, port := newTestAdmissionHarness(t, httpapi.DefaultAdmissionLimits(), nil)

	// Missing Authorization header must return 401 + WWW-Authenticate without reading body.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", &failOnReadBody{t: t})
	req.ContentLength = 10 << 20
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "idem-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing auth status = %d, want 401", rec.Code)
	}
	if rec.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("missing WWW-Authenticate: Bearer header")
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("missing Cache-Control: no-store")
	}
	if port.called.Load() != 0 {
		t.Fatal("admission port invoked on unauthenticated request")
	}

	// Invalid token must also return 401 without reading body.
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", &failOnReadBody{t: t})
	req2.Header.Set("Authorization", "Bearer bad-token")
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Idempotency-Key", "idem-1")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("invalid token status = %d, want 401", rec2.Code)
	}

	// Repeated Authorization header rejected with 401.
	req3 := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", &failOnReadBody{t: t})
	req3.Header.Add("Authorization", "Bearer tok-alice")
	req3.Header.Add("Authorization", "Bearer tok-alice")
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusUnauthorized {
		t.Fatalf("repeated auth header status = %d, want 401", rec3.Code)
	}
}

func TestTransportAndEnvelopeValidationBoundaries(t *testing.T) {
	limits := httpapi.AdmissionLimits{
		MaxBodyBytes:       256,
		MaxPayloadBytes:    128,
		MaxJSONDepth:       6,
		MaxAuthHeaderBytes: 256,
	}
	h, port := newTestAdmissionHarness(t, limits, func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
		return application.AdmissionOutcome{
			Status: application.AdmissionStatusCreated,
			Job: application.JobSnapshot{
				JobID:     "job-01",
				Status:    domain.JobStateAccepted,
				StatusURL: "/api/v1/jobs/job-01",
				Pipeline:  cmd.Pipeline(),
			},
		}, nil
	})

	doReq := func(body io.Reader, contentLength int64, contentType, encoding, idemKey string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", body)
		if contentLength >= 0 {
			req.ContentLength = contentLength
		} else {
			req.ContentLength = -1 // simulate chunked/unknown length
		}
		req.Header.Set("Authorization", "Bearer tok-alice")
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if encoding != "" {
			req.Header.Set("Content-Encoding", encoding)
		}
		if idemKey != "" {
			req.Header.Set("Idempotency-Key", idemKey)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	validBody := `{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":9007199254740993},"metadata":{"correlation_id":"corr-1"}}`

	// Valid UTF-8 charset accepted.
	if rec := doReq(strings.NewReader(validBody), int64(len(validBody)), "application/json; charset=UTF-8", "", "idem-ok"); rec.Code != http.StatusAccepted {
		t.Fatalf("valid charset=UTF-8 status = %d (%s), want 202", rec.Code, rec.Body.String())
	}

	// Exact depth limit (6 containers) accepted.
	exactDepth6 := `{"pipeline":"default-transform","payload":{"a":{"b":{"c":{"d":{"e":1}}}}}}`
	if rec := doReq(strings.NewReader(exactDepth6), int64(len(exactDepth6)), "application/json", "", "idem-depth-6"); rec.Code != http.StatusAccepted {
		t.Fatalf("exact depth 6 status = %d (%s), want 202", rec.Code, rec.Body.String())
	}

	// Exact body limit (256 bytes) accepted, 257 bytes rejected (both declared and chunked/undeclared).
	padLen := 256 - len(validBody)
	exactBody := validBody + strings.Repeat(" ", padLen)
	if len(exactBody) != 256 {
		t.Fatalf("test setup error: len=%d", len(exactBody))
	}
	if rec := doReq(strings.NewReader(exactBody), 256, "application/json", "", "idem-exact"); rec.Code != http.StatusAccepted {
		t.Fatalf("exact body limit status = %d (%s), want 202", rec.Code, rec.Body.String())
	}
	overBody := exactBody + " "
	if rec := doReq(strings.NewReader(overBody), 257, "application/json", "", "idem-over-decl"); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("declared oversized body status = %d, want 413", rec.Code)
	}
	if rec := doReq(strings.NewReader(overBody), -1, "application/json", "", "idem-over-chunked"); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked oversized body status = %d, want 413", rec.Code)
	}

	// Independent payload limit (128 bytes vs 129 bytes) inside 256-byte body.
	bigPayload := `{"a":"` + strings.Repeat("x", 125) + `"}` // len > 128
	bigPayloadReq := `{"pipeline":"default-transform","payload":` + bigPayload + `}`
	if rec := doReq(strings.NewReader(bigPayloadReq), int64(len(bigPayloadReq)), "application/json", "", "idem-big-payload"); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized payload status = %d (%s), want 413", rec.Code, rec.Body.String())
	}

	// Unsupported Content-Type, charset, Content-Encoding -> 415.
	if rec := doReq(strings.NewReader(validBody), -1, "text/plain", "", "idem-1"); rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("text/plain status = %d, want 415", rec.Code)
	}
	if rec := doReq(strings.NewReader(validBody), -1, "application/json; charset=iso-8859-1", "", "idem-1"); rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("latin1 charset status = %d, want 415", rec.Code)
	}
	if rec := doReq(strings.NewReader(validBody), -1, "application/json", "gzip", "idem-1"); rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("gzip encoding status = %d, want 415", rec.Code)
	}

	// Body read error -> 400.
	if rec := doReq(errReader{}, -1, "application/json", "", "idem-1"); rec.Code != http.StatusBadRequest {
		t.Fatalf("body read error status = %d, want 400", rec.Code)
	}

	// Envelope & JSON negative matrix (400 INVALID_JSON / INVALID_ENVELOPE).
	badEnvelopes := []struct {
		name     string
		body     string
		wantCode string
	}{
		{"empty_body", "", "INVALID_JSON"},
		{"invalid_utf8", "{\"pipeline\":\"default-transform\",\"payload\":{\"a\":\"\xff\"}}", "INVALID_JSON"},
		{"trailing_token", validBody + "{}", "INVALID_JSON"},
		{"vertical_tab", "\v" + validBody, "INVALID_JSON"},
		{"duplicate_root_key", `{"pipeline":"default-transform","pipeline":"default-transform","payload":{}}`, "INVALID_JSON"},
		{"duplicate_nested_escaped_key", `{"pipeline":"default-transform","payload":{"a":1,"\u0061":2}}`, "INVALID_JSON"},
		{"root_array", `[]`, "INVALID_JSON"},
		{"depth_7_exceeds_6", `{"pipeline":"default-transform","payload":{"a":{"b":{"c":{"d":{"e":{"f":1}}}}}}}`, "INVALID_JSON"},
		{"case_insensitive_Pipeline_rejected", `{"Pipeline":"default-transform","payload":{}}`, "INVALID_ENVELOPE"},
		{"unknown_root_topic_override", `{"pipeline":"default-transform","payload":{},"topic":"evil.topic"}`, "INVALID_ENVELOPE"},
		{"unknown_root_processor_override", `{"pipeline":"default-transform","payload":{},"processor":"other"}`, "INVALID_ENVELOPE"},
		{"unknown_metadata_key", `{"pipeline":"default-transform","payload":{},"metadata":{"owner":"forged"}}`, "INVALID_ENVELOPE"},
		{"null_pipeline", `{"pipeline":null,"payload":{}}`, "INVALID_ENVELOPE"},
		{"null_payload", `{"pipeline":"default-transform","payload":null}`, "INVALID_ENVELOPE"},
		{"array_payload", `{"pipeline":"default-transform","payload":[1,2]}`, "INVALID_ENVELOPE"},
		{"null_metadata", `{"pipeline":"default-transform","payload":{},"metadata":null}`, "INVALID_ENVELOPE"},
		{"missing_payload", `{"pipeline":"default-transform"}`, "INVALID_ENVELOPE"},
	}

	callsBefore := port.called.Load()
	for _, tc := range badEnvelopes {
		t.Run(tc.name, func(t *testing.T) {
			rec := doReq(strings.NewReader(tc.body), int64(len(tc.body)), "application/json", "", "idem-bad")
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status = %d (%s), want 400", tc.name, rec.Code, rec.Body.String())
			}
			var er httpapi.ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &er); err != nil {
				t.Fatalf("%s: invalid error JSON: %v", tc.name, err)
			}
			if er.Code != tc.wantCode {
				t.Fatalf("%s: code = %q, want %q", tc.name, er.Code, tc.wantCode)
			}
		})
	}
	if port.called.Load() != callsBefore {
		t.Fatal("invalid envelopes must never invoke admission port")
	}
}

func TestAdmissionOutcomeAndErrorMappingMatrix(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	validBody := `{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":92.5},"metadata":{"correlation_id":"corr-client"}}`

	cases := []struct {
		name           string
		token          string
		admitFn        func(context.Context, application.AdmissionCommand) (application.AdmissionOutcome, error)
		wantStatus     int
		wantCode       string
		wantLocation   string
		wantRetryAfter string
	}{
		{
			name:  "created_202",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:         "job-new-1",
						Status:        domain.JobStateAccepted,
						StatusURL:     "/api/v1/jobs/job-new-1",
						Pipeline:      cmd.Pipeline(),
						Revision:      "1",
						CorrelationID: cmd.CorrelationID(),
						CreatedAt:     now,
						UpdatedAt:     now,
					},
				}, nil
			},
			wantStatus:   http.StatusAccepted,
			wantLocation: "/api/v1/jobs/job-new-1",
		},
		{
			name:  "replayed_200_including_retired_pipeline_with_read_entitlement",
			token: "tok-reader",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusReplayed,
					Job: application.JobSnapshot{
						JobID:         "job-old-1",
						Status:        domain.JobStateCompleted,
						StatusURL:     "/api/v1/jobs/job-old-1",
						Pipeline:      cmd.Pipeline(),
						Revision:      "1",
						CorrelationID: cmd.CorrelationID(),
						CreatedAt:     now,
						UpdatedAt:     now,
					},
				}, nil
			},
			wantStatus:   http.StatusOK,
			wantLocation: "/api/v1/jobs/job-old-1",
		},
		{
			name:       "forbidden_403_without_calling_admission",
			token:      "tok-nobody",
			wantStatus: http.StatusForbidden,
			wantCode:   "FORBIDDEN",
		},
		{
			name:  "idempotency_conflict_409",
			token: "tok-alice",
			admitFn: func(context.Context, application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{}, application.ErrIdempotencyConflict
			},
			wantStatus: http.StatusConflict,
			wantCode:   "IDEMPOTENCY_CONFLICT",
		},
		{
			name:  "schema_violation_422_sanitized",
			token: "tok-alice",
			admitFn: func(context.Context, application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{}, &application.SchemaValidationError{
					SchemaID: "input-v1",
					Pointers: []string{"/value"},
					Summary:  "payload failed schema validation",
				}
			},
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "SCHEMA_VIOLATION",
		},
		{
			name:  "capacity_exceeded_429_with_retry_after",
			token: "tok-alice",
			admitFn: func(context.Context, application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{}, &application.RetryAfterError{
					Err:        application.ErrCapacityExceeded,
					RetryAfter: 5 * time.Second,
				}
			},
			wantStatus:     http.StatusTooManyRequests,
			wantCode:       "CAPACITY_EXCEEDED",
			wantRetryAfter: "5",
		},
		{
			name:  "ambiguous_commit_503_never_202",
			token: "tok-alice",
			admitFn: func(context.Context, application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{}, application.ErrAmbiguousCommit
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "DEPENDENCY_UNAVAILABLE",
		},
		{
			name:  "dependency_unavailable_503",
			token: "tok-alice",
			admitFn: func(context.Context, application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{}, &application.RetryAfterError{
					Err:        application.ErrDependencyUnavailable,
					RetryAfter: 2 * time.Second,
				}
			},
			wantStatus:     http.StatusServiceUnavailable,
			wantCode:       "DEPENDENCY_UNAVAILABLE",
			wantRetryAfter: "2",
		},
		{
			name:  "unexpected_error_500_sanitized",
			token: "tok-alice",
			admitFn: func(context.Context, application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{}, errors.New("postgres://secret@db.internal:5432/ew")
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, port := newTestAdmissionHarness(t, httpapi.DefaultAdmissionLimits(), tc.admitFn)
			req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(validBody))
			req.Header.Set("Authorization", "Bearer "+tc.token)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "idem-map-1")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("%s: status = %d (%s), want %d", tc.name, rec.Code, rec.Body.String(), tc.wantStatus)
			}
			if tc.name == "forbidden_403_without_calling_admission" && port.called.Load() != 0 {
				t.Fatal("forbidden request invoked admission port")
			}
			if tc.wantLocation != "" && rec.Header().Get("Location") != tc.wantLocation {
				t.Fatalf("Location = %q, want %q", rec.Header().Get("Location"), tc.wantLocation)
			}
			if tc.wantRetryAfter != "" && rec.Header().Get("Retry-After") != tc.wantRetryAfter {
				t.Fatalf("Retry-After = %q, want %q", rec.Header().Get("Retry-After"), tc.wantRetryAfter)
			}
			if tc.wantCode != "" {
				var er httpapi.ErrorResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &er); err != nil {
					t.Fatalf("unmarshal error: %v", err)
				}
				if er.Code != tc.wantCode {
					t.Fatalf("error code = %q, want %q", er.Code, tc.wantCode)
				}
				if er.CorrelationID != "corr-client" {
					t.Fatalf("correlation_id = %q, want corr-client", er.CorrelationID)
				}
				if strings.Contains(rec.Body.String(), "postgres://") {
					t.Fatalf("internal error leaked connection string: %s", rec.Body.String())
				}
			}
		})
	}
}

func TestLiveFoundationRouterDoesNotExposeBusinessJobs(t *testing.T) {
	var ready atomic.Bool
	ready.Store(true)
	live := httpapi.New(&ready)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", bytes.NewReader([]byte(`{"pipeline":"default-transform","payload":{}}`)))
	rec := httptest.NewRecorder()
	live.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("live Foundation router POST /api/v1/jobs = %d, want 404", rec.Code)
	}
}

func TestHTTPResponseContractHardeningAndReplayOnlyDefense(t *testing.T) {
	validBody := `{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":92.5},"metadata":{"correlation_id":"corr-f06"}}`
	unsafeFailureCode := "ERR\nINJECTED"
	oversizedFailureCode := strings.Repeat("E", 65)

	cases := []struct {
		name           string
		token          string
		admitFn        func(context.Context, application.AdmissionCommand) (application.AdmissionOutcome, error)
		wantStatus     int
		wantCode       string
		mustNotContain string
	}{
		{
			name:  "replay_only_buggy_port_returning_created_rejected_500",
			token: "tok-reader",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				if cmd.Mode() != application.AdmissionModeReplayOnly || cmd.AllowsCreate() {
					t.Errorf("expected AdmissionModeReplayOnly, got %s", cmd.Mode())
				}
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:     "job-illegal-1",
						Status:    domain.JobStateAccepted,
						StatusURL: "/api/v1/jobs/job-illegal-1",
						Pipeline:  cmd.Pipeline(),
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "non_canonical_external_location_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:     "job-01",
						Status:    domain.JobStateAccepted,
						StatusURL: "https://evil.example/redirect",
						Pipeline:  cmd.Pipeline(),
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "f11_dot_job_id_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:     ".",
						Status:    domain.JobStateAccepted,
						StatusURL: "/api/v1/jobs/.",
						Pipeline:  cmd.Pipeline(),
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "f11_double_dot_job_id_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:     "..",
						Status:    domain.JobStateAccepted,
						StatusURL: "/api/v1/jobs/..",
						Pipeline:  cmd.Pipeline(),
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "f11_missing_snapshot_pipeline_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, _ application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:     "job-01",
						Status:    domain.JobStateAccepted,
						StatusURL: "/api/v1/jobs/job-01",
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "f11_created_outcome_non_accepted_status_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:     "job-01",
						Status:    domain.JobStateCompleted,
						StatusURL: "/api/v1/jobs/job-01",
						Pipeline:  cmd.Pipeline(),
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "f11_created_outcome_nonzero_attempts_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:              "job-01",
						Status:             domain.JobStateAccepted,
						StatusURL:          "/api/v1/jobs/job-01",
						Pipeline:           cmd.Pipeline(),
						ProcessingAttempts: 1,
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "f11_invalid_optional_revision_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:     "job-01",
						Status:    domain.JobStateAccepted,
						StatusURL: "/api/v1/jobs/job-01",
						Pipeline:  cmd.Pipeline(),
						Revision:  "bad/rev",
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "f11_invalid_optional_correlation_id_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:         "job-01",
						Status:        domain.JobStateAccepted,
						StatusURL:     "/api/v1/jobs/job-01",
						Pipeline:      cmd.Pipeline(),
						CorrelationID: "bad space",
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "f11_updated_before_created_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				t1 := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusReplayed,
					Job: application.JobSnapshot{
						JobID:     "job-01",
						Status:    domain.JobStateCompleted,
						StatusURL: "/api/v1/jobs/job-01",
						Pipeline:  cmd.Pipeline(),
						CreatedAt: t1,
						UpdatedAt: t1.Add(-time.Second),
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "pipeline_mismatch_snapshot_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, _ application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:     "job-01",
						Status:    domain.JobStateAccepted,
						StatusURL: "/api/v1/jobs/job-01",
						Pipeline:  "other-pipeline",
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "negative_attempt_count_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusCreated,
					Job: application.JobSnapshot{
						JobID:              "job-01",
						Status:             domain.JobStateAccepted,
						StatusURL:          "/api/v1/jobs/job-01",
						Pipeline:           cmd.Pipeline(),
						ProcessingAttempts: -1,
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "unsafe_failure_code_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusReplayed,
					Job: application.JobSnapshot{
						JobID:       "job-01",
						Status:      domain.JobStateProcessingFailed,
						StatusURL:   "/api/v1/jobs/job-01",
						Pipeline:    cmd.Pipeline(),
						FailureCode: &unsafeFailureCode,
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "oversized_failure_code_rejected_500",
			token: "tok-alice",
			admitFn: func(_ context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{
					Status: application.AdmissionStatusReplayed,
					Job: application.JobSnapshot{
						JobID:       "job-01",
						Status:      domain.JobStateProcessingFailed,
						StatusURL:   "/api/v1/jobs/job-01",
						Pipeline:    cmd.Pipeline(),
						FailureCode: &oversizedFailureCode,
					},
				}, nil
			},
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:  "attacker_crafted_schema_pointer_sanitized_not_reflected",
			token: "tok-alice",
			admitFn: func(_ context.Context, _ application.AdmissionCommand) (application.AdmissionOutcome, error) {
				return application.AdmissionOutcome{}, &application.SchemaValidationError{
					SchemaID: "input-v1",
					Pointers: []string{
						"/<script>SECRET_FIELD</script>",
						"/" + strings.Repeat("a", 80),
					},
					Summary: "raw secret value",
				}
			},
			wantStatus:     http.StatusUnprocessableEntity,
			wantCode:       "SCHEMA_VIOLATION",
			mustNotContain: "SECRET_FIELD",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newTestAdmissionHarness(t, httpapi.DefaultAdmissionLimits(), tc.admitFn)
			req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(validBody))
			req.Header.Set("Authorization", "Bearer "+tc.token)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "idem-f06-1")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("%s: status = %d (%s), want %d", tc.name, rec.Code, rec.Body.String(), tc.wantStatus)
			}
			var er httpapi.ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &er); err != nil {
				t.Fatalf("%s: invalid error JSON: %v", tc.name, err)
			}
			if er.Code != tc.wantCode {
				t.Fatalf("%s: code = %q, want %q", tc.name, er.Code, tc.wantCode)
			}
			if tc.mustNotContain != "" && strings.Contains(rec.Body.String(), tc.mustNotContain) {
				t.Fatalf("%s: response reflected unsafe content %q: %s", tc.name, tc.mustNotContain, rec.Body.String())
			}
		})
	}

	// F08: Verify httpapi.AdmissionLimits rejects overflow / above-ceiling limits identically to config.
	if err := (httpapi.AdmissionLimits{MaxBodyBytes: 1<<62 - 1, MaxPayloadBytes: 128, MaxJSONDepth: 32, MaxAuthHeaderBytes: 8192}).Validate(); err == nil {
		t.Fatal("excessive MaxBodyBytes unexpectedly accepted")
	}
	if err := (httpapi.AdmissionLimits{MaxBodyBytes: 1024, MaxPayloadBytes: 128, MaxJSONDepth: 129, MaxAuthHeaderBytes: 8192}).Validate(); err == nil {
		t.Fatal("excessive MaxJSONDepth unexpectedly accepted")
	}
}

func TestF02AExplicitPublicFailureCodeAllowlist(t *testing.T) {
	if got := httpapi.NormalizePublicFailureCode(nil); got != nil {
		t.Fatalf("nil failure code = %v, want nil", *got)
	}
	for _, legit := range []string{
		"PROCESSOR_TRANSIENT",
		"OUTPUT_SCHEMA_VIOLATION",
		"ATTEMPT_TIMEOUT",
		"LEASE_EXPIRED_EXHAUSTED",
		"PROCESSING_BUDGET_EXHAUSTED",
		"KAFKA_ACL_DENIED",
		"KAFKA_BROKER_UNAVAILABLE",
		"KAFKA_DELIVERY_TIMEOUT",
		"CORRUPT_PUBLICATION_ARTIFACT",
		"PUBLICATION_DEADLINE_EXHAUSTED",
		"INTERNAL_FAILURE",
	} {
		in := legit
		got := httpapi.NormalizePublicFailureCode(&in)
		if got == nil || *got != legit {
			t.Fatalf("legitimate failure code %q normalized to %v, want preserved", legit, got)
		}
	}
	for _, unknown := range []string{
		"PASSWORD_SENTINEL_123",
		"API_KEY_LEAK_XYZ",
		"DB_HOST_PROD_01",
		"TRANSIENT_ERR",
		"lowercase_err",
		"",
	} {
		in := unknown
		got := httpapi.NormalizePublicFailureCode(&in)
		if got == nil || *got != "INTERNAL_FAILURE" {
			t.Fatalf("unknown failure code %q normalized to %v, want INTERNAL_FAILURE", unknown, got)
		}
	}

	// Verify POST /api/v1/jobs replay path also normalizes uppercase secret-bearing FailureCode -> INTERNAL_FAILURE!
	secretCode := "PASSWORD_SENTINEL_123"
	jobID, _ := domain.ParseJobID("job_f02a_replay")
	pipeID, _ := domain.ParsePipelineID("default-transform")
	h, _ := newTestAdmissionHarness(t, httpapi.DefaultAdmissionLimits(), func(_ context.Context, _ application.AdmissionCommand) (application.AdmissionOutcome, error) {
		return application.AdmissionOutcome{
			Status: application.AdmissionStatusReplayed,
			Job: application.JobSnapshot{
				JobID:       jobID,
				Status:      domain.JobStateProcessingFailed,
				StatusURL:   "/api/v1/jobs/job_f02a_replay",
				Pipeline:    pipeID,
				FailureCode: &secretCode,
			},
		}, nil
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(`{"pipeline":"default-transform","payload":{"entity_id":"e1","value":1}}`))
	req.Header.Set("Authorization", "Bearer tok-alice")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "idem-f02a-replay")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("replay status = %d (%s), want 200", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), secretCode) || !strings.Contains(rec.Body.String(), `"INTERNAL_FAILURE"`) {
		t.Fatalf("F02-A admission replay disclosed unknown uppercase failure code: %s", rec.Body.String())
	}
}

func FuzzParseAdmissionEnvelope(f *testing.F) {
	f.Add([]byte(`{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":9007199254740993}}`))
	f.Add([]byte(`{"pipeline":"default-transform","payload":{},"metadata":{"correlation_id":"c-1"}}`))
	f.Add([]byte("\v{\"pipeline\":\"default-transform\",\"payload\":{}}"))
	f.Add([]byte(`{"Pipeline":"default-transform","payload":{}}`))
	f.Add([]byte(`{"pipeline":"default-transform","payload":{"a":1,"\u0061":2}}`))

	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 8192 {
			return
		}
		env, err := httpapi.ParseAdmissionEnvelope(context.Background(), raw, 32, 4096)
		if err != nil {
			return
		}
		// Independent stdlib JSON syntax and UTF-8 oracle on accepted envelope and payload.
		if !json.Valid(raw) || !utf8.Valid(raw) {
			t.Fatalf("ParseAdmissionEnvelope accepted raw input rejected by json.Valid/utf8.Valid")
		}
		if !json.Valid(env.Payload) || !utf8.Valid(env.Payload) {
			t.Fatalf("ParseAdmissionEnvelope produced payload rejected by json.Valid/utf8.Valid")
		}
	})
}
