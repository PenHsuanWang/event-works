package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

// JobQueryHandlerConfig holds injected dependencies for the minimal authenticated
// GET /api/v1/jobs/{id} status query handler. It never returns raw payload or
// result bytes.
type JobQueryHandlerConfig struct {
	Verifier              application.PrincipalVerifier
	Query                 application.JobQueryPort
	MaxAuthHeaderBytes    int
	GenerateCorrelationID func() application.CorrelationID
}

type jobQueryHandler struct {
	verifier   application.PrincipalVerifier
	query      application.JobQueryPort
	maxAuthHdr int
	genCorrID  func() application.CorrelationID
}

// NewJobQueryHandler validates dependencies and constructs the minimal
// GET /api/v1/jobs/{id} HTTP handler.
func NewJobQueryHandler(cfg JobQueryHandlerConfig) (http.Handler, error) {
	if cfg.Verifier == nil {
		return nil, fmt.Errorf("Verifier is required: %w", application.ErrInvalidConfig)
	}
	if cfg.Query == nil {
		return nil, fmt.Errorf("Query port is required: %w", application.ErrInvalidConfig)
	}
	maxAuth := cfg.MaxAuthHeaderBytes
	if maxAuth == 0 {
		maxAuth = DefaultAdmissionLimits().MaxAuthHeaderBytes
	}
	if maxAuth < 64 || maxAuth > maxAllowedAuthHeaderBytes {
		return nil, fmt.Errorf("MaxAuthHeaderBytes must be between 64 and %d: %w", maxAllowedAuthHeaderBytes, application.ErrInvalidConfig)
	}
	genCorr := cfg.GenerateCorrelationID
	if genCorr == nil {
		genCorr = defaultCorrelationID
	}
	return &jobQueryHandler{
		verifier:   cfg.Verifier,
		query:      cfg.Query,
		maxAuthHdr: maxAuth,
		genCorrID:  genCorr,
	}, nil
}

func (h *jobQueryHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()

	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}

	// 1. Authenticate strictly before touching JobQueryPort.
	credential, err := extractBearerCredential(r.Header, h.maxAuthHdr)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	principal, err := h.verifier.Verify(r.Context(), credential)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}

	// 2. Extract and strictly validate canonical path segment {id} (rejecting "."/".." and slashes).
	rawID := r.PathValue("id")
	if rawID == "" && strings.HasPrefix(r.URL.Path, "/api/v1/jobs/") {
		rawID = strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/")
	}
	if rawID == "" || rawID == "." || rawID == ".." || strings.Contains(rawID, "/") {
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_JOB_ID", "invalid job identifier", corrID)
		return
	}
	jobID, err := domain.ParseJobID(rawID)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_JOB_ID", "invalid job identifier", corrID)
		return
	}
	if _, err := application.CanonicalJobStatusURL(jobID); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_JOB_ID", "invalid job identifier", corrID)
		return
	}

	// 3. Query authorized job status snapshot (non-disclosing 404 for unknown/cross-principal jobs).
	snap, err := h.query.GetJob(r.Context(), principal, jobID)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	if snap.JobID != jobID {
		writeErrorJSON(w, http.StatusInternalServerError, "INTERNAL_ERROR", "mismatched job snapshot", corrID)
		return
	}
	canonicalURL, err := validateJobSnapshot(application.AdmissionStatusReplayed, snap, snap.Pipeline)
	if err != nil {
		writeErrorJSON(w, http.StatusInternalServerError, "INTERNAL_ERROR", "invalid job status snapshot", corrID)
		return
	}
	snap.StatusURL = canonicalURL

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(jobResponseFromSnapshot(snap))
}
