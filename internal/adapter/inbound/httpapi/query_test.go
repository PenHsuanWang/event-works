package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/httpapi"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

type stubQueryPort struct {
	fn func(ctx context.Context, principal application.Principal, jobID domain.JobID) (application.JobSnapshot, error)
}

func (s *stubQueryPort) GetJob(ctx context.Context, p application.Principal, id domain.JobID) (application.JobSnapshot, error) {
	return s.fn(ctx, p, id)
}

func TestJobQueryHandlerAuthValidationAndMinimalResponse(t *testing.T) {
	p, err := application.NewPrincipal("https://issuer.test", "alice", []string{"submitter"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	pipeID, _ := domain.ParsePipelineID("pipe-a")
	rev, _ := domain.ParsePipelineRevision("v1")
	jobID, _ := domain.ParseJobID("job_0123456789abcdef0123456789abcdef")
	now := time.Now().UTC().Truncate(time.Second)

	verifier := &stubVerifier{principals: map[string]application.Principal{
		"valid-token": p,
	}}

	qPort := &stubQueryPort{fn: func(_ context.Context, gotP application.Principal, gotID domain.JobID) (application.JobSnapshot, error) {
		if gotID != jobID {
			return application.JobSnapshot{}, application.ErrNotFound
		}
		return application.JobSnapshot{
			JobID:               jobID,
			Status:              domain.JobStateCompleted,
			Pipeline:            pipeID,
			Revision:            rev,
			CreatedAt:           now,
			UpdatedAt:           now,
			ProcessingAttempts:  1,
			PublicationAttempts: 1,
		}, nil
	}}

	qh, err := httpapi.NewJobQueryHandler(httpapi.JobQueryHandlerConfig{
		Verifier: verifier,
		Query:    qPort,
	})
	if err != nil {
		t.Fatal(err)
	}
	var ready atomic.Bool
	ready.Store(true)
	admitStub := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	router, err := httpapi.NewWithBusiness(&ready, admitStub, qh)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("missing_auth_401", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/"+jobID.String(), nil)
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("valid_get_200_minimal_no_payload", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/"+jobID.String(), nil)
		req.Header.Set("Authorization", "Bearer valid-token")
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body["job_id"] != jobID.String() || body["status"] != "COMPLETED" {
			t.Fatalf("unexpected response body: %v", body)
		}
		if _, hasPayload := body["payload"]; hasPayload {
			t.Fatalf("GET /api/v1/jobs/{id} must not expose raw payload")
		}
		if _, hasResult := body["result"]; hasResult {
			t.Fatalf("GET /api/v1/jobs/{id} must not expose raw result")
		}
	})

	t.Run("not_found_404", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/job_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", nil)
		req.Header.Set("Authorization", "Bearer valid-token")
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", rec.Code)
		}
	})

	t.Run("invalid_dot_segment_400", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/jobs/..", nil)
		req.Header.Set("Authorization", "Bearer valid-token")
		qh.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("default_foundation_router_keeps_business_routes_404", func(t *testing.T) {
		foundation := httpapi.New(&ready)
		for _, tc := range []struct {
			method string
			path   string
		}{
			{http.MethodPost, "/api/v1/jobs"},
			{http.MethodGet, "/api/v1/jobs/" + jobID.String()},
		} {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(tc.method, tc.path, nil)
			foundation.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("Foundation %s %s = %d, want 404", tc.method, tc.path, rec.Code)
			}
		}
	})
}
