package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	// MaxRetryBodyBytes bounds POST /retry request bodies (Decision U).
	MaxRetryBodyBytes int64 = 4096
	// DefaultMaxPayloadResponseBytes bounds retained input/result payload responses (F05).
	DefaultMaxPayloadResponseBytes int64 = 512 << 10
)

// OperationsHandlerConfig injects dependencies for the PR06 operations HTTP handlers.
type OperationsHandlerConfig struct {
	Verifier                application.PrincipalVerifier
	Query                   application.OperationsQueryPort
	Retry                   application.RetryControlPort
	MaxAuthHeaderBytes      int
	MaxPayloadResponseBytes int64
	GenerateCorrelationID   func() application.CorrelationID
}

// OperationsHandlers exposes all PR06 authenticated operations query and retry HTTP handlers.
type OperationsHandlers struct {
	verifier        application.PrincipalVerifier
	query           application.OperationsQueryPort
	retry           application.RetryControlPort
	maxAuthHdr      int
	maxPayloadBytes int64
	genCorrID       func() application.CorrelationID
}

// NewOperationsHandlers validates dependencies and constructs PR06 HTTP handlers.
func NewOperationsHandlers(cfg OperationsHandlerConfig) (*OperationsHandlers, error) {
	if cfg.Verifier == nil || cfg.Query == nil || cfg.Retry == nil {
		return nil, fmt.Errorf("OperationsHandlers requires non-nil Verifier, Query, and Retry ports: %w", application.ErrInvalidConfig)
	}
	maxAuth := cfg.MaxAuthHeaderBytes
	if maxAuth == 0 {
		maxAuth = DefaultAdmissionLimits().MaxAuthHeaderBytes
	}
	if maxAuth < 64 || maxAuth > maxAllowedAuthHeaderBytes {
		return nil, fmt.Errorf("MaxAuthHeaderBytes must be between 64 and %d: %w", maxAllowedAuthHeaderBytes, application.ErrInvalidConfig)
	}
	maxPayload := cfg.MaxPayloadResponseBytes
	if maxPayload == 0 {
		maxPayload = DefaultMaxPayloadResponseBytes
	}
	if maxPayload < 64 || maxPayload > 4<<20 {
		return nil, fmt.Errorf("MaxPayloadResponseBytes out of bounds: %w", application.ErrInvalidConfig)
	}
	genCorr := cfg.GenerateCorrelationID
	if genCorr == nil {
		genCorr = defaultCorrelationID
	}
	return &OperationsHandlers{
		verifier:        cfg.Verifier,
		query:           cfg.Query,
		retry:           cfg.Retry,
		maxAuthHdr:      maxAuth,
		maxPayloadBytes: maxPayload,
		genCorrID:       genCorr,
	}, nil
}

// extractTraceParent validates an optional incoming W3C traceparent header strictly.
// Invalid, oversized, or all-zero values are ignored (never failing business requests).
// Arbitrary tracestate/baggage headers are ignored (Decision V).
func extractTraceParent(headers http.Header) application.TraceParent {
	vals := headers.Values("Traceparent")
	if len(vals) != 1 || len(vals[0]) != 55 {
		return ""
	}
	tp, err := application.ParseTraceParent(vals[0])
	if err != nil {
		return ""
	}
	return tp
}

func (h *OperationsHandlers) authenticate(w http.ResponseWriter, r *http.Request, corrID application.CorrelationID) (application.Principal, bool) {
	credential, err := extractBearerCredential(r.Header, h.maxAuthHdr)
	if err != nil {
		writeMappedError(w, err, corrID)
		return application.Principal{}, false
	}
	principal, err := h.verifier.Verify(r.Context(), credential)
	if err != nil {
		writeMappedError(w, err, corrID)
		return application.Principal{}, false
	}
	return principal, true
}

// =========================================================================
// Response DTOs
// =========================================================================

// JobPageResponse is the paginated response for GET /api/v1/jobs.
type JobPageResponse struct {
	Items      []JobResponse `json:"items"`
	NextCursor *string       `json:"next_cursor"`
}

// PayloadResponse preserves exact retained JSON bytes without numeric precision loss.
type PayloadResponse struct {
	JobID            string          `json:"job_id"`
	Pipeline         string          `json:"pipeline"`
	Revision         string          `json:"revision"`
	Status           string          `json:"status"`
	Data             json.RawMessage `json:"data"`
	ProcessorID      string          `json:"processor_id,omitempty"`
	ProcessorVersion string          `json:"processor_version,omitempty"`
	SchemaDigest     string          `json:"schema_digest,omitempty"`
	RecordedAt       string          `json:"recorded_at"`
}

// TimelineEntryResponse represents one authoritative append-only job_history record.
type TimelineEntryResponse struct {
	SeqID          int64   `json:"seq_id"`
	Transition     string  `json:"transition"`
	EventID        *string `json:"event_id,omitempty"`
	Actor          string  `json:"actor,omitempty"`
	ActorRedacted  bool    `json:"actor_redacted,omitempty"`
	Reason         string  `json:"reason,omitempty"`
	ReasonRedacted bool    `json:"reason_redacted,omitempty"`
	AuditID        string  `json:"audit_id,omitempty"`
	Generation     *int    `json:"generation,omitempty"`
	Attempt        *int    `json:"attempt,omitempty"`
	Fence          *int64  `json:"fence,omitempty"`
	At             string  `json:"at"`
}

// TimelinePageResponse is the paginated response for GET /api/v1/jobs/{id}/events.
type TimelinePageResponse struct {
	Items      []TimelineEntryResponse `json:"items"`
	NextCursor *string                 `json:"next_cursor"`
}

// PipelineResponse exposes safe pipeline metadata without credentials or secret config.
type PipelineResponse struct {
	Name                   string `json:"name"`
	Revision               string `json:"revision"`
	RevisionDigest         string `json:"revision_digest"`
	Enabled                bool   `json:"enabled"`
	Processor              string `json:"processor"`
	Version                string `json:"version"`
	InputSchemaID          string `json:"input_schema_id"`
	OutputSchemaID         string `json:"output_schema_id"`
	EventType              string `json:"event_type"`
	EventSchemaVersion     string `json:"event_schema_version"`
	MaxProcessingAttempts  int    `json:"max_processing_attempts"`
	MaxPublicationAttempts int    `json:"max_publication_attempts"`
	UpdatedAt              string `json:"updated_at"`
}

// PipelinePageResponse is the paginated response for GET /api/v1/pipelines.
type PipelinePageResponse struct {
	Items      []PipelineResponse `json:"items"`
	NextCursor *string            `json:"next_cursor"`
}

// PublicationResponse exposes safe publication metadata and broker ACK receipt (no raw payload/key).
type PublicationResponse struct {
	EventID             string  `json:"event_id"`
	JobID               string  `json:"job_id"`
	Pipeline            string  `json:"pipeline"`
	Status              string  `json:"status"`
	Topic               string  `json:"topic"`
	PartitionKeyPresent bool    `json:"partition_key_present"`
	Attempts            int     `json:"attempts"`
	Generation          int     `json:"generation"`
	GenerationAttempt   int     `json:"generation_attempt"`
	MaxAttempts         int     `json:"max_attempts"`
	AckTopic            *string `json:"ack_topic,omitempty"`
	Partition           *int32  `json:"partition,omitempty"`
	Offset              *int64  `json:"offset,omitempty"`
	AckAt               *string `json:"ack_at,omitempty"`
	FailureCode         *string `json:"failure_code,omitempty"`
	FailureRetryable    *bool   `json:"failure_retryable,omitempty"`
	CreatedAt           string  `json:"created_at"`
	UpdatedAt           string  `json:"updated_at"`
}

// PublicationPageResponse is the paginated response for GET /api/v1/publications.
type PublicationPageResponse struct {
	Items      []PublicationResponse `json:"items"`
	NextCursor *string               `json:"next_cursor"`
}

// RetryResponse confirms an atomic audited retry transition (HTTP 202, Decision U / F05).
// AcceptedTransition reports the historical retry transition committed under AuditID
// (PROCESS_RETRYING or PUBLISH_RETRYING), while Status reports the current observed job
// state at response or ambiguous-commit reconciliation time.
type RetryResponse struct {
	JobID              string  `json:"job_id"`
	EventID            *string `json:"event_id,omitempty"`
	Phase              string  `json:"phase"`
	AcceptedTransition string  `json:"accepted_transition"`
	Status             string  `json:"status"`
	PreviousGeneration int     `json:"previous_generation"`
	NewGeneration      int     `json:"new_generation"`
	AuditID            string  `json:"audit_id"`
	ObservedAt         string  `json:"observed_at"`
}

// OverviewCapacityResponse exposes safe singleton capacity counters to global operators only.
type OverviewCapacityResponse struct {
	ActiveJobs           int64 `json:"active_jobs"`
	MaxActiveJobs        int64 `json:"max_active_jobs"`
	ActualLogicalBytes   int64 `json:"actual_logical_bytes"`
	ReservedLogicalBytes int64 `json:"reserved_logical_bytes"`
	MaxLogicalBytes      int64 `json:"max_logical_bytes"`
	IntegrityBlocked     bool  `json:"integrity_blocked"`
}

// OverviewResponse is the single consistent snapshot response for GET /api/v1/overview.
type OverviewResponse struct {
	ObservedAt                      string                    `json:"observed_at"`
	WindowSeconds                   int64                     `json:"window_seconds"`
	GlobalScope                     bool                      `json:"global_scope"`
	ScopedPipelines                 []string                  `json:"scoped_pipelines,omitempty"`
	Accepted                        int64                     `json:"accepted"`
	Processed                       int64                     `json:"processed"`
	Completed                       int64                     `json:"completed"`
	ProcessingFailed                int64                     `json:"processing_failed"`
	PublicationFailed               int64                     `json:"publication_failed"`
	ProcessingRetries               int64                     `json:"processing_retries"`
	PublicationRetries              int64                     `json:"publication_retries"`
	BacklogProcessing               int64                     `json:"backlog_processing"`
	BacklogPublication              int64                     `json:"backlog_publication"`
	OldestPendingProcessingSeconds  *float64                  `json:"oldest_pending_processing_seconds"`
	OldestPendingPublicationSeconds *float64                  `json:"oldest_pending_publication_seconds"`
	Capacity                        *OverviewCapacityResponse `json:"capacity,omitempty"`
}

// DependencyObservationResponse exposes safe per-dependency cached health and freshness.
type DependencyObservationResponse struct {
	Name       string  `json:"name"`
	Status     string  `json:"status"`
	ObservedAt *string `json:"observed_at"`
}

// SafeRuntimeLimitsResponse exposes non-secret configured runtime bounds.
type SafeRuntimeLimitsResponse struct {
	WorkerSlots      int   `json:"worker_slots"`
	RelaySlots       int   `json:"relay_slots"`
	MaxActiveJobs    int64 `json:"max_active_jobs"`
	MaxLogicalBytes  int64 `json:"max_logical_bytes"`
	MaxBodyBytes     int64 `json:"max_body_bytes"`
	MaxPayloadBytes  int64 `json:"max_payload_bytes"`
	DefaultPageLimit int   `json:"default_page_limit"`
	MaxPageLimit     int   `json:"max_page_limit"`
}

// RuntimeStatusResponse exposes safe global runtime diagnostics for GET /api/v1/runtime/status.
type RuntimeStatusResponse struct {
	ObservedAt       string                          `json:"observed_at"`
	Version          string                          `json:"version"`
	Profile          string                          `json:"profile"`
	BusinessEnabled  bool                            `json:"business_enabled"`
	Ready            bool                            `json:"ready"`
	ConfigGeneration int64                           `json:"config_generation"`
	IntegrityBlocked bool                            `json:"integrity_blocked"`
	ActiveWorkers    int                             `json:"active_workers"`
	ActivePublishers int                             `json:"active_publishers"`
	Limits           SafeRuntimeLimitsResponse       `json:"limits"`
	Dependencies     []DependencyObservationResponse `json:"dependencies"`
}

// =========================================================================
// HTTP Handlers
// =========================================================================

// ListJobs handles GET /api/v1/jobs.
func (h *OperationsHandlers) ListJobs(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	filter, err := parseJobListQuery(r.URL.Query())
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	page, err := h.query.ListJobs(r.Context(), principal, filter)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	items := make([]JobResponse, 0, len(page.Items))
	for _, snap := range page.Items {
		items = append(items, jobResponseFromSnapshot(snap))
	}
	writeOKJSON(w, JobPageResponse{Items: items, NextCursor: page.NextCursor})
}

// GetJobInput handles GET /api/v1/jobs/{id}/input.
func (h *OperationsHandlers) GetJobInput(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	if len(r.URL.Query()) > 0 {
		writeMappedError(w, fmt.Errorf("unexpected query parameters: %w", application.ErrInvalidQuery), corrID)
		return
	}
	jobID, ok := parseCanonicalJobPathID(w, r, corrID)
	if !ok {
		return
	}
	rec, err := h.query.GetJobInput(r.Context(), principal, jobID)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	if err := writeExactPayloadJSON(r.Context(), w, PayloadResponse{
		JobID:      rec.JobID.String(),
		Pipeline:   rec.Pipeline.String(),
		Revision:   rec.Revision.String(),
		Status:     rec.Status.String(),
		Data:       rec.Data,
		RecordedAt: rec.RecordedAt.UTC().Format(time.RFC3339),
	}, h.maxPayloadBytes); err != nil {
		writeMappedError(w, err, corrID)
		return
	}
}

// GetJobResult handles GET /api/v1/jobs/{id}/result.
func (h *OperationsHandlers) GetJobResult(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	if len(r.URL.Query()) > 0 {
		writeMappedError(w, fmt.Errorf("unexpected query parameters: %w", application.ErrInvalidQuery), corrID)
		return
	}
	jobID, ok := parseCanonicalJobPathID(w, r, corrID)
	if !ok {
		return
	}
	rec, err := h.query.GetJobResult(r.Context(), principal, jobID)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	if err := writeExactPayloadJSON(r.Context(), w, PayloadResponse{
		JobID:            rec.JobID.String(),
		Pipeline:         rec.Pipeline.String(),
		Revision:         rec.Revision.String(),
		Status:           rec.Status.String(),
		Data:             rec.Data,
		ProcessorID:      rec.ProcessorID.String(),
		ProcessorVersion: rec.ProcessorVersion.String(),
		SchemaDigest:     rec.SchemaDigest,
		RecordedAt:       rec.RecordedAt.UTC().Format(time.RFC3339),
	}, h.maxPayloadBytes); err != nil {
		writeMappedError(w, err, corrID)
		return
	}
}

// ListJobEvents handles GET /api/v1/jobs/{id}/events.
func (h *OperationsHandlers) ListJobEvents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	jobID, ok := parseCanonicalJobPathID(w, r, corrID)
	if !ok {
		return
	}
	filter, err := parsePaginationOnlyQuery(r.URL.Query())
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	page, err := h.query.ListJobTimeline(r.Context(), principal, jobID, application.TimelineFilter{
		Limit:  filter.limit,
		Cursor: filter.cursor,
	})
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	items := make([]TimelineEntryResponse, 0, len(page.Items))
	for _, e := range page.Items {
		dto := TimelineEntryResponse{
			SeqID:          e.SeqID,
			Transition:     e.Transition,
			ActorRedacted:  e.ActorRedacted,
			Reason:         e.Reason,
			ReasonRedacted: e.ReasonRedacted,
			AuditID:        e.AuditID,
			Generation:     e.Generation,
			Attempt:        e.Attempt,
			Fence:          e.Fence,
			At:             e.At.UTC().Format(time.RFC3339Nano),
		}
		if e.EventID != nil {
			s := e.EventID.String()
			dto.EventID = &s
		}
		if e.ActorRedacted {
			dto.Actor = e.ActorSubject
		} else if e.ActorSubject != "" {
			dto.Actor = e.ActorSubject
		}
		items = append(items, dto)
	}
	writeOKJSON(w, TimelinePageResponse{Items: items, NextCursor: page.NextCursor})
}

// ListPipelines handles GET /api/v1/pipelines.
func (h *OperationsHandlers) ListPipelines(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	pq, err := parsePaginationOnlyQuery(r.URL.Query())
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	page, err := h.query.ListPipelines(r.Context(), principal, application.PipelineListFilter{
		Limit:  pq.limit,
		Cursor: pq.cursor,
	})
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	items := make([]PipelineResponse, 0, len(page.Items))
	for _, p := range page.Items {
		items = append(items, PipelineResponse{
			Name:                   p.PipelineID.String(),
			Revision:               p.ActiveRevision.String(),
			RevisionDigest:         p.RevisionDigest,
			Enabled:                p.Enabled,
			Processor:              p.ProcessorID.String(),
			Version:                p.ProcessorVersion.String(),
			InputSchemaID:          p.InputSchemaID,
			OutputSchemaID:         p.OutputSchemaID,
			EventType:              p.EventType,
			EventSchemaVersion:     p.EventSchemaVersion,
			MaxProcessingAttempts:  p.MaxProcessingAttempts,
			MaxPublicationAttempts: p.MaxPublicationAttempts,
			UpdatedAt:              p.UpdatedAt.UTC().Format(time.RFC3339),
		})
	}
	writeOKJSON(w, PipelinePageResponse{Items: items, NextCursor: page.NextCursor})
}

// ListPublications handles GET /api/v1/publications.
func (h *OperationsHandlers) ListPublications(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	filter, err := parsePublicationListQuery(r.URL.Query())
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	page, err := h.query.ListPublications(r.Context(), principal, filter)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	items := make([]PublicationResponse, 0, len(page.Items))
	for _, p := range page.Items {
		items = append(items, publicationResponseFromView(p))
	}
	writeOKJSON(w, PublicationPageResponse{Items: items, NextCursor: page.NextCursor})
}

// GetPublication handles GET /api/v1/publications/{id}.
func (h *OperationsHandlers) GetPublication(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	if len(r.URL.Query()) > 0 {
		writeMappedError(w, fmt.Errorf("unexpected query parameters: %w", application.ErrInvalidQuery), corrID)
		return
	}
	eventID, ok := parseCanonicalEventPathID(w, r, corrID)
	if !ok {
		return
	}
	view, err := h.query.GetPublication(r.Context(), principal, eventID)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	writeOKJSON(w, publicationResponseFromView(view))
}

// RetryProcessing handles POST /api/v1/jobs/{id}/retry.
func (h *OperationsHandlers) RetryProcessing(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	jobID, ok := parseCanonicalJobPathID(w, r, corrID)
	if !ok {
		return
	}
	if err := validateRequestHeaders(r.Header); err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	rawBody, err := readBoundedBody(r, MaxRetryBodyBytes)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	cmd, err := ParseRetryRequest(r.Context(), rawBody)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	outcome, err := h.retry.RetryProcessing(r.Context(), principal, jobID, cmd)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	writeAcceptedJSON(w, retryResponseFromOutcome(outcome))
}

// RetryPublication handles POST /api/v1/publications/{id}/retry.
func (h *OperationsHandlers) RetryPublication(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	eventID, ok := parseCanonicalEventPathID(w, r, corrID)
	if !ok {
		return
	}
	if err := validateRequestHeaders(r.Header); err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	rawBody, err := readBoundedBody(r, MaxRetryBodyBytes)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	cmd, err := ParseRetryRequest(r.Context(), rawBody)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	outcome, err := h.retry.RetryPublication(r.Context(), principal, eventID, cmd)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	writeAcceptedJSON(w, retryResponseFromOutcome(outcome))
}

// GetOverview handles GET /api/v1/overview.
func (h *OperationsHandlers) GetOverview(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	q, err := parseOverviewQuery(r.URL.Query())
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	snap, err := h.query.GetOverview(r.Context(), principal, q)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	resp := OverviewResponse{
		ObservedAt:                      snap.ObservedAt.UTC().Format(time.RFC3339),
		WindowSeconds:                   snap.WindowSeconds,
		GlobalScope:                     snap.GlobalScope,
		Accepted:                        snap.AcceptedJobsInWindow,
		Processed:                       snap.ProcessedJobsInWindow,
		Completed:                       snap.CompletedJobsInWindow,
		ProcessingFailed:                snap.ProcessingFailedJobsInWindow,
		PublicationFailed:               snap.PublicationFailedJobsInWindow,
		ProcessingRetries:               snap.ProcessingRetryTransitions,
		PublicationRetries:              snap.PublicationRetryTransitions,
		BacklogProcessing:               snap.BacklogProcessing,
		BacklogPublication:              snap.BacklogPublication,
		OldestPendingProcessingSeconds:  snap.OldestPendingProcessingSeconds,
		OldestPendingPublicationSeconds: snap.OldestPendingPublicationSeconds,
	}
	if len(snap.ScopedPipelines) > 0 {
		resp.ScopedPipelines = make([]string, len(snap.ScopedPipelines))
		for i, p := range snap.ScopedPipelines {
			resp.ScopedPipelines[i] = p.String()
		}
	}
	if snap.Capacity != nil {
		resp.Capacity = &OverviewCapacityResponse{
			ActiveJobs:           snap.Capacity.ActiveJobs,
			MaxActiveJobs:        snap.Capacity.MaxActiveJobs,
			ActualLogicalBytes:   snap.Capacity.ActualLogicalBytes,
			ReservedLogicalBytes: snap.Capacity.ReservedLogicalBytes,
			MaxLogicalBytes:      snap.Capacity.MaxLogicalBytes,
			IntegrityBlocked:     snap.Capacity.IntegrityBlocked,
		}
	}
	writeOKJSON(w, resp)
}

// GetRuntimeStatus handles GET /api/v1/runtime/status.
func (h *OperationsHandlers) GetRuntimeStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	corrID := h.genCorrID()
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeErrorJSON(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "HTTP method not allowed", corrID)
		return
	}
	principal, ok := h.authenticate(w, r, corrID)
	if !ok {
		return
	}
	if len(r.URL.Query()) > 0 {
		writeMappedError(w, fmt.Errorf("unexpected query parameters: %w", application.ErrInvalidQuery), corrID)
		return
	}
	snap, err := h.query.GetRuntimeStatus(r.Context(), principal)
	if err != nil {
		writeMappedError(w, err, corrID)
		return
	}
	deps := make([]DependencyObservationResponse, 0, len(snap.Dependencies))
	for _, d := range snap.Dependencies {
		var obs *string
		if d.ObservedAt != nil {
			s := d.ObservedAt.UTC().Format(time.RFC3339)
			obs = &s
		}
		deps = append(deps, DependencyObservationResponse{
			Name:       d.Name,
			Status:     string(d.Status),
			ObservedAt: obs,
		})
	}
	writeOKJSON(w, RuntimeStatusResponse{
		ObservedAt:       snap.ObservedAt.UTC().Format(time.RFC3339),
		Version:          snap.BuildVersion,
		Profile:          snap.Profile,
		BusinessEnabled:  snap.BusinessEnabled,
		Ready:            snap.Ready,
		ConfigGeneration: snap.ConfigGeneration,
		IntegrityBlocked: snap.IntegrityBlocked,
		ActiveWorkers:    snap.ActiveWorkers,
		ActivePublishers: snap.ActivePublishers,
		Limits: SafeRuntimeLimitsResponse{
			WorkerSlots:      snap.Limits.WorkerSlots,
			RelaySlots:       snap.Limits.RelaySlots,
			MaxActiveJobs:    snap.Limits.MaxActiveJobs,
			MaxLogicalBytes:  snap.Limits.MaxLogicalBytes,
			MaxBodyBytes:     snap.Limits.MaxBodyBytes,
			MaxPayloadBytes:  snap.Limits.MaxPayloadBytes,
			DefaultPageLimit: snap.Limits.DefaultPageLimit,
			MaxPageLimit:     snap.Limits.MaxPageLimit,
		},
		Dependencies: deps,
	})
}

// =========================================================================
// Strict Request & Query Parsing Helpers
// =========================================================================

// ParseRetryRequest strictly validates POST /retry JSON bodies (Decision U):
// rejects duplicate keys, unknown fields, null scalars, float/overflow numbers,
// control characters, and out-of-range expected_generation.
func ParseRetryRequest(ctx context.Context, rawBody []byte) (application.RetryCommand, error) {
	if err := application.ValidateJSONObjectBounded(ctx, rawBody, 2); err != nil {
		return application.RetryCommand{}, err
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &root); err != nil {
		return application.RetryCommand{}, fmt.Errorf("decode retry request: %w", application.ErrInvalidInput)
	}
	for k := range root {
		if k != "reason" && k != "expected_generation" {
			return application.RetryCommand{}, fmt.Errorf("unknown retry field %q: %w", k, application.ErrInvalidEnvelope)
		}
	}
	rawReason, hasReason := root["reason"]
	if !hasReason {
		return application.RetryCommand{}, fmt.Errorf("missing required field \"reason\": %w", application.ErrInvalidEnvelope)
	}
	reasonStr, err := decodeStrictJSONString(rawReason)
	if err != nil {
		return application.RetryCommand{}, fmt.Errorf("field \"reason\" must be a string: %w", application.ErrInvalidEnvelope)
	}
	reason, err := application.ValidateRetryReason(reasonStr)
	if err != nil {
		return application.RetryCommand{}, err
	}

	rawGen, hasGen := root["expected_generation"]
	if !hasGen {
		return application.RetryCommand{}, fmt.Errorf("missing required field \"expected_generation\": %w", application.ErrInvalidEnvelope)
	}
	genInt, err := decodeStrictPositiveInt(rawGen)
	if err != nil {
		return application.RetryCommand{}, fmt.Errorf("field \"expected_generation\": %w", application.ErrInvalidEnvelope)
	}
	cmd := application.RetryCommand{
		Reason:             reason,
		ExpectedGeneration: genInt,
	}
	if err := cmd.Validate(); err != nil {
		return application.RetryCommand{}, err
	}
	return cmd, nil
}

func decodeStrictPositiveInt(raw json.RawMessage) (int, error) {
	s := string(trimJSONSpace(raw))
	if len(s) == 0 || s == "null" || strings.ContainsAny(s, ".eE+-") {
		return 0, fmt.Errorf("must be a positive integer")
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 1 || n > math.MaxInt32 {
		return 0, fmt.Errorf("integer out of range")
	}
	return int(n), nil
}

type paginationParams struct {
	limit  int
	cursor string
}

func parsePaginationOnlyQuery(vals url.Values) (paginationParams, error) {
	if err := enforceAllowedQueryParams(vals, "limit", "cursor"); err != nil {
		return paginationParams{}, err
	}
	limit, err := parseLimitParam(vals)
	if err != nil {
		return paginationParams{}, err
	}
	cursor := vals.Get("cursor")
	if len(cursor) > application.MaxCursorBytes {
		return paginationParams{}, fmt.Errorf("cursor exceeds maximum length: %w", application.ErrInvalidCursor)
	}
	return paginationParams{limit: limit, cursor: cursor}, nil
}

func parseJobListQuery(vals url.Values) (application.JobListFilter, error) {
	if err := enforceAllowedQueryParams(vals, "limit", "cursor", "status", "pipeline", "created_from", "created_to"); err != nil {
		return application.JobListFilter{}, err
	}
	limit, err := parseLimitParam(vals)
	if err != nil {
		return application.JobListFilter{}, err
	}
	f := application.JobListFilter{
		Limit:  limit,
		Cursor: vals.Get("cursor"),
	}
	if raw := vals.Get("status"); vals.Has("status") {
		st, err := domain.ParseJobState(raw)
		if err != nil {
			return application.JobListFilter{}, fmt.Errorf("invalid status filter: %w", application.ErrInvalidQuery)
		}
		f.Status = &st
	}
	if raw := vals.Get("pipeline"); vals.Has("pipeline") {
		p, err := domain.ParsePipelineID(raw)
		if err != nil {
			return application.JobListFilter{}, fmt.Errorf("invalid pipeline filter: %w", application.ErrInvalidQuery)
		}
		f.Pipeline = &p
	}
	from, to, err := parseDateFilterParams(vals)
	if err != nil {
		return application.JobListFilter{}, err
	}
	f.CreatedFrom, f.CreatedTo = from, to
	if err := f.Validate(); err != nil {
		return application.JobListFilter{}, err
	}
	return f, nil
}

func parsePublicationListQuery(vals url.Values) (application.PublicationListFilter, error) {
	if err := enforceAllowedQueryParams(vals, "limit", "cursor", "state", "job_id", "pipeline", "created_from", "created_to"); err != nil {
		return application.PublicationListFilter{}, err
	}
	limit, err := parseLimitParam(vals)
	if err != nil {
		return application.PublicationListFilter{}, err
	}
	f := application.PublicationListFilter{
		Limit:  limit,
		Cursor: vals.Get("cursor"),
	}
	if raw := vals.Get("state"); vals.Has("state") {
		st, err := domain.ParsePublicationState(raw)
		if err != nil {
			return application.PublicationListFilter{}, fmt.Errorf("invalid state filter: %w", application.ErrInvalidQuery)
		}
		f.State = &st
	}
	if raw := vals.Get("job_id"); vals.Has("job_id") {
		jid, err := domain.ParseJobID(raw)
		if err != nil {
			return application.PublicationListFilter{}, fmt.Errorf("invalid job_id filter: %w", application.ErrInvalidQuery)
		}
		f.JobID = &jid
	}
	if raw := vals.Get("pipeline"); vals.Has("pipeline") {
		p, err := domain.ParsePipelineID(raw)
		if err != nil {
			return application.PublicationListFilter{}, fmt.Errorf("invalid pipeline filter: %w", application.ErrInvalidQuery)
		}
		f.Pipeline = &p
	}
	from, to, err := parseDateFilterParams(vals)
	if err != nil {
		return application.PublicationListFilter{}, err
	}
	f.CreatedFrom, f.CreatedTo = from, to
	if err := f.Validate(); err != nil {
		return application.PublicationListFilter{}, err
	}
	return f, nil
}

func parseOverviewQuery(vals url.Values) (application.OverviewQuery, error) {
	if err := enforceAllowedQueryParams(vals, "window"); err != nil {
		return application.OverviewQuery{}, err
	}
	q := application.OverviewQuery{}
	if vals.Has("window") {
		raw := vals.Get("window")
		d, err := time.ParseDuration(raw)
		if err != nil {
			return application.OverviewQuery{}, fmt.Errorf("invalid overview window: %w", application.ErrInvalidQuery)
		}
		q.Window = d
	}
	if err := q.Validate(); err != nil {
		return application.OverviewQuery{}, err
	}
	return q, nil
}

func enforceAllowedQueryParams(vals url.Values, allowed ...string) error {
	set := make(map[string]struct{}, len(allowed))
	for _, a := range allowed {
		set[a] = struct{}{}
	}
	for k, v := range vals {
		if _, ok := set[k]; !ok {
			return fmt.Errorf("unknown query parameter %q: %w", k, application.ErrInvalidQuery)
		}
		if len(v) != 1 {
			return fmt.Errorf("duplicate query parameter %q: %w", k, application.ErrInvalidQuery)
		}
	}
	return nil
}

func parseLimitParam(vals url.Values) (int, error) {
	if !vals.Has("limit") {
		return application.DefaultPageLimit, nil
	}
	raw := vals.Get("limit")
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > application.MaxPageLimit {
		return 0, fmt.Errorf("limit must be integer 1..%d: %w", application.MaxPageLimit, application.ErrInvalidQuery)
	}
	return n, nil
}

func parseDateFilterParams(vals url.Values) (*time.Time, *time.Time, error) {
	var from, to *time.Time
	if vals.Has("created_from") {
		t, err := time.Parse(time.RFC3339Nano, vals.Get("created_from"))
		if err != nil {
			return nil, nil, fmt.Errorf("invalid created_from timestamp: %w", application.ErrInvalidQuery)
		}
		utc := t.UTC()
		from = &utc
	}
	if vals.Has("created_to") {
		t, err := time.Parse(time.RFC3339Nano, vals.Get("created_to"))
		if err != nil {
			return nil, nil, fmt.Errorf("invalid created_to timestamp: %w", application.ErrInvalidQuery)
		}
		utc := t.UTC()
		to = &utc
	}
	return from, to, nil
}

func parseCanonicalJobPathID(w http.ResponseWriter, r *http.Request, corrID application.CorrelationID) (domain.JobID, bool) {
	rawID := r.PathValue("id")
	if rawID == "" || rawID == "." || rawID == ".." || strings.Contains(rawID, "/") {
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_JOB_ID", "invalid job identifier", corrID)
		return "", false
	}
	jobID, err := domain.ParseJobID(rawID)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_JOB_ID", "invalid job identifier", corrID)
		return "", false
	}
	if _, err := application.CanonicalJobStatusURL(jobID); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_JOB_ID", "invalid job identifier", corrID)
		return "", false
	}
	return jobID, true
}

func parseCanonicalEventPathID(w http.ResponseWriter, r *http.Request, corrID application.CorrelationID) (domain.EventID, bool) {
	rawID := r.PathValue("id")
	if rawID == "" || rawID == "." || rawID == ".." || strings.Contains(rawID, "/") {
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_EVENT_ID", "invalid event identifier", corrID)
		return "", false
	}
	evID, err := domain.ParseEventID(rawID)
	if err != nil {
		writeErrorJSON(w, http.StatusBadRequest, "INVALID_EVENT_ID", "invalid event identifier", corrID)
		return "", false
	}
	return evID, true
}

func publicationResponseFromView(p application.PublicationView) PublicationResponse {
	var ackAtStr *string
	if p.AckAt != nil {
		s := p.AckAt.UTC().Format(time.RFC3339)
		ackAtStr = &s
	}
	return PublicationResponse{
		EventID:             p.EventID.String(),
		JobID:               p.JobID.String(),
		Pipeline:            p.Pipeline.String(),
		Status:              p.State.String(),
		Topic:               p.Topic,
		PartitionKeyPresent: p.PartitionKeyPresent,
		Attempts:            p.AttemptTotal,
		Generation:          p.Generation,
		GenerationAttempt:   p.GenerationAttempt,
		MaxAttempts:         p.MaxAttempts,
		AckTopic:            p.AckTopic,
		Partition:           p.AckPartition,
		Offset:              p.AckOffset,
		AckAt:               ackAtStr,
		FailureCode:         NormalizePublicFailureCode(p.FailureCode),
		FailureRetryable:    p.FailureRetryable,
		CreatedAt:           p.CreatedAt.UTC().Format(time.RFC3339),
		UpdatedAt:           p.UpdatedAt.UTC().Format(time.RFC3339),
	}
}

func retryResponseFromOutcome(o application.RetryOutcome) RetryResponse {
	var evStr *string
	if o.EventID != nil {
		s := o.EventID.String()
		evStr = &s
	}
	return RetryResponse{
		JobID:              o.JobID.String(),
		EventID:            evStr,
		Phase:              string(o.Phase),
		AcceptedTransition: o.AcceptedTransition,
		Status:             o.Status.String(),
		PreviousGeneration: o.PreviousGeneration,
		NewGeneration:      o.NewGeneration,
		AuditID:            o.AuditID.String(),
		ObservedAt:         o.ObservedAt.UTC().Format(time.RFC3339),
	}
}

// writeExactPayloadJSON validates retained JSON object bytes and size bounds BEFORE
// sending HTTP 200, then splices the exact retained raw bytes verbatim into the "data"
// JSON member without encoding/json compaction or HTML escaping (F05).
func writeExactPayloadJSON(ctx context.Context, w http.ResponseWriter, p PayloadResponse, maxPayloadBytes int64) error {
	if int64(len(p.Data)) > maxPayloadBytes {
		return fmt.Errorf("retained payload exceeds response size ceiling %d: %w", maxPayloadBytes, application.ErrArtifactCorrupt)
	}
	if err := application.ValidateJSONObject(ctx, p.Data); err != nil {
		return fmt.Errorf("retained payload failed strict JSON validation: %w", application.ErrArtifactCorrupt)
	}

	var buf strings.Builder
	buf.Grow(len(p.Data) + 256)
	writeStringField := func(k, v string, comma bool) error {
		if comma {
			buf.WriteByte(',')
		}
		encK, err := marshalNoEscapeHTML(k)
		if err != nil {
			return err
		}
		encV, err := marshalNoEscapeHTML(v)
		if err != nil {
			return err
		}
		buf.Write(encK)
		buf.WriteByte(':')
		buf.Write(encV)
		return nil
	}

	buf.WriteByte('{')
	if err := writeStringField("job_id", p.JobID, false); err != nil {
		return err
	}
	if err := writeStringField("pipeline", p.Pipeline, true); err != nil {
		return err
	}
	if err := writeStringField("revision", p.Revision, true); err != nil {
		return err
	}
	if err := writeStringField("status", p.Status, true); err != nil {
		return err
	}
	buf.WriteString(`,"data":`)
	buf.Write(p.Data)
	if p.ProcessorID != "" {
		if err := writeStringField("processor_id", p.ProcessorID, true); err != nil {
			return err
		}
	}
	if p.ProcessorVersion != "" {
		if err := writeStringField("processor_version", p.ProcessorVersion, true); err != nil {
			return err
		}
	}
	if p.SchemaDigest != "" {
		if err := writeStringField("schema_digest", p.SchemaDigest, true); err != nil {
			return err
		}
	}
	if err := writeStringField("recorded_at", p.RecordedAt, true); err != nil {
		return err
	}
	buf.WriteString("}\n")

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(buf.String()))
	return nil
}

func marshalNoEscapeHTML(v string) ([]byte, error) {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return []byte(strings.TrimSuffix(b.String(), "\n")), nil
}

func writeOKJSON(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeAcceptedJSON(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(payload)
}
