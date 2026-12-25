package application

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	// DefaultPageLimit is the default list page size (Decision T).
	DefaultPageLimit = 50
	// MaxPageLimit is the hard ceiling on list page size (Decision T).
	MaxPageLimit = 200
	// MaxCursorBytes caps encoded pagination cursor length (Decision T).
	MaxCursorBytes = 1024
	// MinCursorSecretBytes is the minimum dedicated HMAC-SHA256 cursor secret length (Decision T).
	MinCursorSecretBytes = 32
	// MaxQueryDateRange bounds created_from..created_to list filter spans (Decision T).
	MaxQueryDateRange = 31 * 24 * time.Hour
	// MinOverviewWindow bounds the minimum overview window (Decision W).
	MinOverviewWindow = 1 * time.Minute
	// DefaultOverviewWindow is the default overview aggregation window (Decision W).
	DefaultOverviewWindow = 1 * time.Hour
	// MaxOverviewWindow bounds the maximum overview window (Decision W).
	MaxOverviewWindow = 24 * time.Hour
	// MaxRetryReasonBytes caps operator retry reason length (Decision U).
	MaxRetryReasonBytes = 256
	// MaxRetryGeneration prevents PostgreSQL 32-bit INTEGER overflow when incrementing generation.
	MaxRetryGeneration = math.MaxInt32 - 1
)

// TraceParent represents a strictly validated W3C traceparent header value
// ("00-<32hex>-<16hex>-<2hex>") with non-zero trace and span IDs (Decision V).
type TraceParent string

// ParseTraceParent validates a bounded W3C traceparent string, rejecting
// malformed formats, uppercase hex, unsupported versions, and all-zero trace/span IDs.
func ParseTraceParent(raw string) (TraceParent, error) {
	if len(raw) != 55 {
		return "", fmt.Errorf("traceparent must be 55 characters: %w", ErrInvalidInput)
	}
	if raw[0] != '0' || raw[1] != '0' || raw[2] != '-' || raw[35] != '-' || raw[52] != '-' {
		return "", fmt.Errorf("invalid traceparent format: %w", ErrInvalidInput)
	}
	traceID := raw[3:35]
	spanID := raw[36:52]
	flags := raw[53:55]
	if !isLowerHex(traceID) || !isLowerHex(spanID) || !isLowerHex(flags) {
		return "", fmt.Errorf("traceparent must contain lowercase hex: %w", ErrInvalidInput)
	}
	if isAllZeroHex(traceID) || isAllZeroHex(spanID) {
		return "", fmt.Errorf("traceparent trace_id and span_id must be non-zero: %w", ErrInvalidInput)
	}
	return TraceParent(raw), nil
}

// TraceID returns the 32-char lowercase hex trace ID component.
func (t TraceParent) TraceID() string {
	if len(t) != 55 {
		return ""
	}
	return string(t[3:35])
}

// SpanID returns the 16-char lowercase hex span ID component.
func (t TraceParent) SpanID() string {
	if len(t) != 55 {
		return ""
	}
	return string(t[36:52])
}

// String returns the canonical W3C traceparent string.
func (t TraceParent) String() string { return string(t) }

// IsZero reports whether no traceparent is set.
func (t TraceParent) IsZero() bool { return t == "" }

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return len(s) > 0
}

func isAllZeroHex(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] != '0' {
			return false
		}
	}
	return true
}

// AuditID uniquely identifies an atomic operator control action persisted in job_history.
type AuditID string

// NewAuditID generates a cryptographically random audit identifier ("aud_<32hex>").
func NewAuditID() (AuditID, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate audit id: %w", err)
	}
	return AuditID("aud_" + hex.EncodeToString(b[:])), nil
}

// ParseAuditID validates an audit identifier ("aud_<32hex>").
func ParseAuditID(raw string) (AuditID, error) {
	if len(raw) != 36 || !strings.HasPrefix(raw, "aud_") || !isLowerHex(raw[4:]) {
		return "", fmt.Errorf("invalid audit_id: %w", ErrInvalidInput)
	}
	return AuditID(raw), nil
}

// Validate checks whether AuditID is valid and non-empty.
func (a AuditID) Validate() error {
	_, err := ParseAuditID(string(a))
	return err
}

// String returns the audit ID string.
func (a AuditID) String() string { return string(a) }

// ValidateRetryReason enforces Decision U bounded UTF-8 reason rules:
// required, 1..256 bytes, valid UTF-8, trimmed, and free of ASCII control characters.
func ValidateRetryReason(raw string) (string, error) {
	if !utf8.ValidString(raw) {
		return "", fmt.Errorf("retry reason must be valid UTF-8: %w", ErrInvalidEnvelope)
	}
	if strings.TrimSpace(raw) != raw {
		return "", fmt.Errorf("retry reason must not have leading or trailing whitespace: %w", ErrInvalidEnvelope)
	}
	if len(raw) == 0 || len(raw) > MaxRetryReasonBytes {
		return "", fmt.Errorf("retry reason must be 1..%d bytes: %w", MaxRetryReasonBytes, ErrInvalidEnvelope)
	}
	for _, r := range raw {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("retry reason must not contain control characters: %w", ErrInvalidEnvelope)
		}
	}
	return raw, nil
}

// ValidateExpectedGeneration enforces Decision U expected_generation bounds (1..MaxInt32-1)
// so incrementing PostgreSQL INTEGER generation can never overflow.
func ValidateExpectedGeneration(gen int) error {
	if gen < 1 || gen > MaxRetryGeneration {
		return fmt.Errorf("expected_generation must be between 1 and %d: %w", MaxRetryGeneration, ErrInvalidEnvelope)
	}
	return nil
}

// CursorEndpoint identifies the specific list endpoint bound inside an HMAC-signed cursor.
type CursorEndpoint string

const (
	CursorEndpointJobs         CursorEndpoint = "jobs"
	CursorEndpointPublications CursorEndpoint = "publications"
	CursorEndpointJobEvents    CursorEndpoint = "job_events"
	CursorEndpointPipelines    CursorEndpoint = "pipelines"
)

// CursorBinding carries the server-side authentication, authorization, endpoint,
// filter, sort, and parent-resource context bound to a pagination cursor (Decision T).
type CursorBinding struct {
	Endpoint     CursorEndpoint
	Principal    PrincipalKey
	ScopeDigest  string
	FilterDigest string
	SortOrder    string
	ParentID     string
}

func (b CursorBinding) principalDigest() string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%d:%s|%d:%s", len(b.Principal.Issuer()), b.Principal.Issuer(), len(b.Principal.Subject()), b.Principal.Subject())
	return hex.EncodeToString(h.Sum(nil))
}

// CursorKey carries the exclusive keyset boundary from the last item of a page.
type CursorKey struct {
	// TimestampNano stores UTC Unix nanoseconds for (created_at, id) keysets.
	TimestampNano int64  `json:"ts,omitempty"`
	ID            string `json:"id,omitempty"`
	SeqID         int64  `json:"seq,omitempty"`
}

type signedCursorPayload struct {
	Version      int            `json:"v"`
	Endpoint     CursorEndpoint `json:"ep"`
	PrincipalDig string         `json:"pd"`
	ScopeDig     string         `json:"sd"`
	FilterDig    string         `json:"fd"`
	SortOrder    string         `json:"so"`
	ParentID     string         `json:"pid,omitempty"`
	Key          CursorKey      `json:"k"`
}

// CursorSigner signs and verifies stateless HMAC-SHA256 pagination cursors (Decision T).
// HMAC provides integrity (tamper detection), not confidentiality; no secrets or raw
// payloads are ever placed in cursor payloads.
type CursorSigner struct {
	secret []byte
}

// NewCursorSigner validates the dedicated >= 32-byte signing secret and returns a CursorSigner.
func NewCursorSigner(secret []byte) (*CursorSigner, error) {
	if len(secret) < MinCursorSecretBytes {
		return nil, fmt.Errorf("cursor HMAC secret must be at least %d bytes: %w", MinCursorSecretBytes, ErrInvalidConfig)
	}
	cp := make([]byte, len(secret))
	copy(cp, secret)
	return &CursorSigner{secret: cp}, nil
}

// Sign encodes and signs a bound keyset cursor ("v1.<b64url(payload)>.<b64url(mac)>").
func (s *CursorSigner) Sign(binding CursorBinding, key CursorKey) (string, error) {
	if s == nil || len(s.secret) < MinCursorSecretBytes {
		return "", fmt.Errorf("cursor signer uninitialized: %w", ErrInvalidConfig)
	}
	p := signedCursorPayload{
		Version:      1,
		Endpoint:     binding.Endpoint,
		PrincipalDig: binding.principalDigest(),
		ScopeDig:     binding.ScopeDigest,
		FilterDig:    binding.FilterDigest,
		SortOrder:    binding.SortOrder,
		ParentID:     binding.ParentID,
		Key:          key,
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("encode cursor: %w", ErrInvalidCursor)
	}
	encPayload := base64.RawURLEncoding.EncodeToString(raw)
	mac := s.computeMAC(encPayload)
	token := "v1." + encPayload + "." + base64.RawURLEncoding.EncodeToString(mac)
	if len(token) > MaxCursorBytes {
		return "", fmt.Errorf("encoded cursor exceeds %d bytes: %w", MaxCursorBytes, ErrInvalidCursor)
	}
	return token, nil
}

// Verify checks length, version, constant-time HMAC, and exact binding equality
// before returning the decoded keyset boundary.
func (s *CursorSigner) Verify(token string, expected CursorBinding) (CursorKey, error) {
	if s == nil || len(s.secret) < MinCursorSecretBytes {
		return CursorKey{}, fmt.Errorf("cursor signer uninitialized: %w", ErrInvalidConfig)
	}
	if len(token) == 0 || len(token) > MaxCursorBytes {
		return CursorKey{}, fmt.Errorf("cursor length out of bounds: %w", ErrInvalidCursor)
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] != "v1" {
		return CursorKey{}, fmt.Errorf("malformed cursor envelope: %w", ErrInvalidCursor)
	}
	gotMAC, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(gotMAC) != sha256.Size {
		return CursorKey{}, fmt.Errorf("malformed cursor signature: %w", ErrInvalidCursor)
	}
	wantMAC := s.computeMAC(parts[1])
	if !hmac.Equal(gotMAC, wantMAC) {
		return CursorKey{}, fmt.Errorf("cursor signature verification failed: %w", ErrInvalidCursor)
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return CursorKey{}, fmt.Errorf("malformed cursor payload: %w", ErrInvalidCursor)
	}
	var p signedCursorPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return CursorKey{}, fmt.Errorf("decode cursor payload: %w", ErrInvalidCursor)
	}
	if p.Version != 1 ||
		p.Endpoint != expected.Endpoint ||
		p.PrincipalDig != expected.principalDigest() ||
		p.ScopeDig != expected.ScopeDigest ||
		p.FilterDig != expected.FilterDigest ||
		p.SortOrder != expected.SortOrder ||
		p.ParentID != expected.ParentID {
		return CursorKey{}, fmt.Errorf("cursor binding mismatch: %w", ErrInvalidCursor)
	}
	return p.Key, nil
}

func (s *CursorSigner) computeMAC(encPayload string) []byte {
	m := hmac.New(sha256.New, s.secret)
	_, _ = m.Write([]byte("v1."))
	_, _ = m.Write([]byte(encPayload))
	return m.Sum(nil)
}

// =========================================================================
// Typed Operations Query & Response Models
// =========================================================================

// JobListFilter defines validated filters for GET /api/v1/jobs.
type JobListFilter struct {
	Status      *domain.JobState
	Pipeline    *domain.PipelineID
	CreatedFrom *time.Time
	CreatedTo   *time.Time
	Limit       int
	Cursor      string
}

// Validate normalizes and validates bounds on JobListFilter.
// One-sided date filters are rejected so optional filters cannot bypass the 31-day span cap.
func (f *JobListFilter) Validate() error {
	if f.Limit == 0 {
		f.Limit = DefaultPageLimit
	}
	if f.Limit < 1 || f.Limit > MaxPageLimit {
		return fmt.Errorf("limit must be 1..%d: %w", MaxPageLimit, ErrInvalidQuery)
	}
	if len(f.Cursor) > MaxCursorBytes {
		return fmt.Errorf("cursor exceeds %d bytes: %w", MaxCursorBytes, ErrInvalidCursor)
	}
	if f.Status != nil && !f.Status.IsValid() {
		return fmt.Errorf("invalid status filter: %w", ErrInvalidQuery)
	}
	if f.Pipeline != nil {
		if err := f.Pipeline.Validate(); err != nil {
			return fmt.Errorf("invalid pipeline filter: %w", ErrInvalidQuery)
		}
	}
	return validateDateRange(f.CreatedFrom, f.CreatedTo)
}

// Digest returns a canonical SHA-256 hex digest of the normalized filters.
func (f JobListFilter) Digest() string {
	h := sha256.New()
	status := ""
	if f.Status != nil {
		status = f.Status.String()
	}
	pipe := ""
	if f.Pipeline != nil {
		pipe = f.Pipeline.String()
	}
	from, to := "", ""
	if f.CreatedFrom != nil {
		from = f.CreatedFrom.UTC().Format(time.RFC3339Nano)
	}
	if f.CreatedTo != nil {
		to = f.CreatedTo.UTC().Format(time.RFC3339Nano)
	}
	_, _ = fmt.Fprintf(h, "jobs|%d:%s|%d:%s|%s|%s", len(status), status, len(pipe), pipe, from, to)
	return hex.EncodeToString(h.Sum(nil))
}

// JobListPage is one authorized keyset page of job metadata projections (no raw payloads).
type JobListPage struct {
	Items      []JobSnapshot
	NextCursor *string
}

// JobPayloadRecord represents a retained authorized input or result payload preserving exact JSON bytes.
type JobPayloadRecord struct {
	JobID            domain.JobID
	Pipeline         domain.PipelineID
	Revision         domain.PipelineRevision
	Status           domain.JobState
	Data             json.RawMessage
	ProcessorID      domain.ProcessorID
	ProcessorVersion domain.ProcessorVersion
	SchemaDigest     string
	RecordedAt       time.Time
}

// TimelineFilter defines validated pagination parameters for GET /api/v1/jobs/{id}/events.
type TimelineFilter struct {
	Limit  int
	Cursor string
}

// Validate enforces bounds on TimelineFilter.
func (f *TimelineFilter) Validate() error {
	if f.Limit == 0 {
		f.Limit = DefaultPageLimit
	}
	if f.Limit < 1 || f.Limit > MaxPageLimit {
		return fmt.Errorf("limit must be 1..%d: %w", MaxPageLimit, ErrInvalidQuery)
	}
	if len(f.Cursor) > MaxCursorBytes {
		return fmt.Errorf("cursor exceeds %d bytes: %w", MaxCursorBytes, ErrInvalidCursor)
	}
	return nil
}

// TimelineEntry is one authoritative append-only job_history transition record.
type TimelineEntry struct {
	SeqID          int64
	JobID          domain.JobID
	EventID        *domain.EventID
	Transition     string
	ActorIssuer    string
	ActorSubject   string
	ActorRedacted  bool
	Reason         string
	ReasonRedacted bool
	AuditID        string
	Generation     *int
	Attempt        *int
	Fence          *int64
	At             time.Time
}

// TimelinePage is one keyset page of authoritative job_history entries ordered by SeqID ASC.
type TimelinePage struct {
	Items      []TimelineEntry
	NextCursor *string
}

// PipelineListFilter defines validated pagination parameters for GET /api/v1/pipelines.
type PipelineListFilter struct {
	Limit  int
	Cursor string
}

// Validate enforces bounds on PipelineListFilter.
func (f *PipelineListFilter) Validate() error {
	if f.Limit == 0 {
		f.Limit = DefaultPageLimit
	}
	if f.Limit < 1 || f.Limit > MaxPageLimit {
		return fmt.Errorf("limit must be 1..%d: %w", MaxPageLimit, ErrInvalidQuery)
	}
	if len(f.Cursor) > MaxCursorBytes {
		return fmt.Errorf("cursor exceeds %d bytes: %w", MaxCursorBytes, ErrInvalidCursor)
	}
	return nil
}

// PipelineListItem exposes safe authorized pipeline metadata without credentials or secret config.
type PipelineListItem struct {
	PipelineID             domain.PipelineID
	ActiveRevision         domain.PipelineRevision
	RevisionDigest         string
	Enabled                bool
	ProcessorID            domain.ProcessorID
	ProcessorVersion       domain.ProcessorVersion
	InputSchemaID          string
	OutputSchemaID         string
	EventType              string
	EventSchemaVersion     string
	MaxProcessingAttempts  int
	MaxPublicationAttempts int
	UpdatedAt              time.Time
}

// PipelineListPage is one keyset page of authorized pipelines ordered by pipeline_id ASC.
type PipelineListPage struct {
	Items      []PipelineListItem
	NextCursor *string
}

// PublicationListFilter defines validated filters for GET /api/v1/publications.
type PublicationListFilter struct {
	State       *domain.PublicationState
	JobID       *domain.JobID
	Pipeline    *domain.PipelineID
	CreatedFrom *time.Time
	CreatedTo   *time.Time
	Limit       int
	Cursor      string
}

// Validate enforces bounds on PublicationListFilter.
func (f *PublicationListFilter) Validate() error {
	if f.Limit == 0 {
		f.Limit = DefaultPageLimit
	}
	if f.Limit < 1 || f.Limit > MaxPageLimit {
		return fmt.Errorf("limit must be 1..%d: %w", MaxPageLimit, ErrInvalidQuery)
	}
	if len(f.Cursor) > MaxCursorBytes {
		return fmt.Errorf("cursor exceeds %d bytes: %w", MaxCursorBytes, ErrInvalidCursor)
	}
	if f.State != nil && !f.State.IsValid() {
		return fmt.Errorf("invalid state filter: %w", ErrInvalidQuery)
	}
	if f.JobID != nil {
		if err := f.JobID.Validate(); err != nil {
			return fmt.Errorf("invalid job_id filter: %w", ErrInvalidQuery)
		}
	}
	if f.Pipeline != nil {
		if err := f.Pipeline.Validate(); err != nil {
			return fmt.Errorf("invalid pipeline filter: %w", ErrInvalidQuery)
		}
	}
	return validateDateRange(f.CreatedFrom, f.CreatedTo)
}

// Digest returns a canonical SHA-256 hex digest of the normalized publication filters.
func (f PublicationListFilter) Digest() string {
	h := sha256.New()
	st, jid, pipe, from, to := "", "", "", "", ""
	if f.State != nil {
		st = f.State.String()
	}
	if f.JobID != nil {
		jid = f.JobID.String()
	}
	if f.Pipeline != nil {
		pipe = f.Pipeline.String()
	}
	if f.CreatedFrom != nil {
		from = f.CreatedFrom.UTC().Format(time.RFC3339Nano)
	}
	if f.CreatedTo != nil {
		to = f.CreatedTo.UTC().Format(time.RFC3339Nano)
	}
	_, _ = fmt.Fprintf(h, "pubs|%d:%s|%d:%s|%d:%s|%s|%s", len(st), st, len(jid), jid, len(pipe), pipe, from, to)
	return hex.EncodeToString(h.Sum(nil))
}

// PublicationView exposes safe publication metadata and broker receipt without raw payload or raw partition key.
type PublicationView struct {
	EventID             domain.EventID
	JobID               domain.JobID
	Pipeline            domain.PipelineID
	State               domain.PublicationState
	Topic               string
	PartitionKeyPresent bool
	AttemptTotal        int
	Generation          int
	GenerationAttempt   int
	MaxAttempts         int
	AckTopic            *string
	AckPartition        *int32
	AckOffset           *int64
	AckAt               *time.Time
	FailureCode         *string
	FailureRetryable    *bool
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

// PublicationListPage is one authorized keyset page of publications ordered by (created_at DESC, event_id DESC).
type PublicationListPage struct {
	Items      []PublicationView
	NextCursor *string
}

// OverviewQuery carries validated bounds for GET /api/v1/overview.
type OverviewQuery struct {
	Window time.Duration
}

// Validate normalizes and bounds OverviewQuery.
func (q *OverviewQuery) Validate() error {
	if q.Window == 0 {
		q.Window = DefaultOverviewWindow
	}
	if q.Window < MinOverviewWindow || q.Window > MaxOverviewWindow {
		return fmt.Errorf("overview window must be between %s and %s: %w", MinOverviewWindow, MaxOverviewWindow, ErrInvalidQuery)
	}
	return nil
}

// OverviewCapacity exposes safe singleton capacity metrics ONLY to global overview operators.
type OverviewCapacity struct {
	ActiveJobs           int64
	MaxActiveJobs        int64
	ActualLogicalBytes   int64
	ReservedLogicalBytes int64
	MaxLogicalBytes      int64
	IntegrityBlocked     bool
}

// OverviewSnapshot is a single consistent READ ONLY REPEATABLE READ aggregate observation (Decision W).
// Distinguishes current-state backlog counts from distinct-job window counts and transition-event counts.
type OverviewSnapshot struct {
	ObservedAt                      time.Time
	WindowSeconds                   int64
	ScopedPipelines                 []domain.PipelineID
	GlobalScope                     bool
	AcceptedJobsInWindow            int64
	ProcessedJobsInWindow           int64
	CompletedJobsInWindow           int64
	ProcessingFailedJobsInWindow    int64
	PublicationFailedJobsInWindow   int64
	ProcessingRetryTransitions      int64
	PublicationRetryTransitions     int64
	BacklogProcessing               int64
	BacklogPublication              int64
	OldestPendingProcessingSeconds  *float64
	OldestPendingPublicationSeconds *float64
	Capacity                        *OverviewCapacity
}

// RetryPhase distinguishes processing retry from publication retry.
type RetryPhase string

const (
	RetryPhaseProcessing  RetryPhase = "PROCESSING"
	RetryPhasePublication RetryPhase = "PUBLICATION"
)

// RetryCommand is the validated operator retry control request (Decision U).
type RetryCommand struct {
	Reason             string
	ExpectedGeneration int
}

// Validate checks Decision U retry command invariants.
func (c RetryCommand) Validate() error {
	if _, err := ValidateRetryReason(c.Reason); err != nil {
		return err
	}
	return ValidateExpectedGeneration(c.ExpectedGeneration)
}

// RetryOutcome reports a durably confirmed audited retry transition (Decision U / F05).
// AcceptedTransition records the exact historical retry transition committed under AuditID
// (PROCESS_RETRYING or PUBLISH_RETRYING), while Status reflects the current observed job
// state at response or ambiguous-commit reconciliation time (which may have already advanced).
type RetryOutcome struct {
	JobID              domain.JobID
	EventID            *domain.EventID
	Phase              RetryPhase
	AcceptedTransition string
	Status             domain.JobState
	PreviousGeneration int
	NewGeneration      int
	AuditID            AuditID
	ObservedAt         time.Time
}

// RetryAuditReconciliation verifies whether an ambiguous T9 retry transaction
// committed the exact intended operation in PostgreSQL.
type RetryAuditReconciliation struct {
	Confirmed bool
	Outcome   RetryOutcome
}

// =========================================================================
// Consumer-Owned Persistence & Service Ports
// =========================================================================

// OperationsReadStore is the narrow persistence read port for WP-02 SQL projections,
// pagination, payload retention reads, overview snapshots, and T9 audit reconciliation.
type OperationsReadStore interface {
	ListJobsScoped(ctx context.Context, scope QueryScope, filter JobListFilter, after *CursorKey) ([]JobSnapshot, bool, error)
	GetJobInputWithOwner(ctx context.Context, jobID domain.JobID) (JobPayloadRecord, ResourceOwnership, *time.Time, error)
	GetJobResultWithOwner(ctx context.Context, jobID domain.JobID) (JobPayloadRecord, ResourceOwnership, domain.JobState, *time.Time, bool, error)
	ListJobTimeline(ctx context.Context, jobID domain.JobID, limit int, afterSeqID *int64) ([]TimelineEntry, bool, error)
	ListPipelinesScoped(ctx context.Context, scope PipelineQueryScope, limit int, afterID *string) ([]PipelineListItem, bool, error)
	ListPublicationsScoped(ctx context.Context, scope QueryScope, filter PublicationListFilter, after *CursorKey) ([]PublicationView, bool, error)
	GetPublicationWithOwner(ctx context.Context, eventID domain.EventID) (PublicationView, ResourceOwnership, error)
	GetOverviewSnapshot(ctx context.Context, scope OverviewScope, window time.Duration) (OverviewSnapshot, error)
	ReconcileRetryAudit(ctx context.Context, auditID AuditID, expectedJobID domain.JobID, expectedEventID *domain.EventID, expectedPhase RetryPhase, expectedActor PrincipalKey, expectedNewGen int) (RetryAuditReconciliation, error)
	GetBacklogSnapshot(ctx context.Context) (BacklogSnapshot, error)
}

// BacklogSnapshot holds bounded DB-derived backlog and oldest-pending age for cached metric probes.
type BacklogSnapshot struct {
	ObservedAt                      time.Time
	ProcessingBacklog               int64
	PublicationBacklog              int64
	OldestPendingProcessingSeconds  float64
	OldestPendingPublicationSeconds float64
}

// OperationsQueryPort is the transport-independent application port for PR06 HTTP query handlers.
type OperationsQueryPort interface {
	ListJobs(ctx context.Context, principal Principal, filter JobListFilter) (JobListPage, error)
	GetJob(ctx context.Context, principal Principal, jobID domain.JobID) (JobSnapshot, error)
	GetJobInput(ctx context.Context, principal Principal, jobID domain.JobID) (JobPayloadRecord, error)
	GetJobResult(ctx context.Context, principal Principal, jobID domain.JobID) (JobPayloadRecord, error)
	ListJobTimeline(ctx context.Context, principal Principal, jobID domain.JobID, filter TimelineFilter) (TimelinePage, error)
	ListPipelines(ctx context.Context, principal Principal, filter PipelineListFilter) (PipelineListPage, error)
	ListPublications(ctx context.Context, principal Principal, filter PublicationListFilter) (PublicationListPage, error)
	GetPublication(ctx context.Context, principal Principal, eventID domain.EventID) (PublicationView, error)
	GetOverview(ctx context.Context, principal Principal, query OverviewQuery) (OverviewSnapshot, error)
	GetRuntimeStatus(ctx context.Context, principal Principal) (RuntimeStatusSnapshot, error)
}

// RetryControlPort is the transport-independent application port for audited phase-specific retries.
type RetryControlPort interface {
	RetryProcessing(ctx context.Context, actor Principal, jobID domain.JobID, cmd RetryCommand) (RetryOutcome, error)
	RetryPublication(ctx context.Context, actor Principal, eventID domain.EventID, cmd RetryCommand) (RetryOutcome, error)
}

func validateDateRange(from, to *time.Time) error {
	if from == nil && to == nil {
		return nil
	}
	if from == nil || to == nil {
		return fmt.Errorf("created_from and created_to must both be provided when filtering by time range: %w", ErrInvalidQuery)
	}
	fUTC := from.UTC()
	tUTC := to.UTC()
	if fUTC.After(tUTC) {
		return fmt.Errorf("created_from must be <= created_to: %w", ErrInvalidQuery)
	}
	if tUTC.Sub(fUTC) > MaxQueryDateRange {
		return fmt.Errorf("date filter span exceeds maximum %s: %w", MaxQueryDateRange, ErrInvalidQuery)
	}
	return nil
}
