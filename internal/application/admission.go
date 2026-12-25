package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"time"
	"unicode/utf8"

	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	maxIdempotencyKeyBytes = 128
	maxCorrelationIDBytes  = 128
)

// IdempotencyKey is a validated 1-128 visible ASCII ([!-~]) idempotency key.
// String() returns a redacted placeholder so raw keys are not accidentally logged.
type IdempotencyKey struct {
	raw string
}

// ParseIdempotencyKey validates and constructs an IdempotencyKey.
func ParseIdempotencyKey(raw string) (IdempotencyKey, error) {
	if len(raw) == 0 || len(raw) > maxIdempotencyKeyBytes {
		return IdempotencyKey{}, fmt.Errorf("idempotency key length must be 1-%d: %w", maxIdempotencyKeyBytes, ErrInvalidEnvelope)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < 0x21 || raw[i] > 0x7e {
			return IdempotencyKey{}, fmt.Errorf("idempotency key must contain visible ASCII only: %w", ErrInvalidEnvelope)
		}
	}
	return IdempotencyKey{raw: raw}, nil
}

// Value returns the raw key value for scoped persistence/lookup boundaries only.
// Never log this value.
func (k IdempotencyKey) Value() string { return k.raw }

// IsZero reports whether the IdempotencyKey is uninitialized.
func (k IdempotencyKey) IsZero() bool { return k.raw == "" }

// Validate checks whether the IdempotencyKey is valid and non-zero.
func (k IdempotencyKey) Validate() error {
	_, err := ParseIdempotencyKey(k.raw)
	return err
}

// String returns a redacted placeholder to prevent accidental raw key leakage in logs.
func (k IdempotencyKey) String() string {
	if k.raw == "" {
		return ""
	}
	return "[REDACTED]"
}

// CorrelationID is a bounded, safe request correlation identifier [A-Za-z0-9._:-]{1,128}.
type CorrelationID string

// ParseCorrelationID validates and constructs a CorrelationID.
func ParseCorrelationID(raw string) (CorrelationID, error) {
	if len(raw) == 0 || len(raw) > maxCorrelationIDBytes || !utf8.ValidString(raw) {
		return "", fmt.Errorf("correlation_id: %w", ErrInvalidEnvelope)
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		isAllowed := c == '.' || c == '_' || c == ':' || c == '-'
		if !isAlpha && !isDigit && !isAllowed {
			return "", fmt.Errorf("correlation_id: %w", ErrInvalidEnvelope)
		}
	}
	return CorrelationID(raw), nil
}

// IsZero reports whether the CorrelationID is empty.
func (c CorrelationID) IsZero() bool { return c == "" }

// Validate checks whether the CorrelationID is valid and non-zero.
func (c CorrelationID) Validate() error {
	_, err := ParseCorrelationID(string(c))
	return err
}

// String returns the correlation identifier string.
func (c CorrelationID) String() string { return string(c) }

// RequestFingerprint holds the SHA-256 hex digest computed over exact original
// bounded request-body bytes (excluding headers, without JSON re-marshaling or
// whitespace/key-order normalization).
type RequestFingerprint string

// ComputeBodyFingerprint computes SHA-256 over the exact raw request-body bytes.
func ComputeBodyFingerprint(rawBody []byte) RequestFingerprint {
	sum := sha256.Sum256(rawBody)
	return RequestFingerprint(hex.EncodeToString(sum[:]))
}

// IsZero reports whether the fingerprint is empty.
func (f RequestFingerprint) IsZero() bool { return f == "" }

// Validate checks that the fingerprint is a valid 64-character lowercase SHA-256 hex digest.
func (f RequestFingerprint) Validate() error {
	if len(f) != sha256.Size*2 {
		return fmt.Errorf("request fingerprint: %w", ErrInvalidInput)
	}
	for i := 0; i < len(f); i++ {
		c := f[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
		if !isHex {
			return fmt.Errorf("request fingerprint: %w", ErrInvalidInput)
		}
	}
	return nil
}

// String returns the hex-encoded SHA-256 digest.
func (f RequestFingerprint) String() string { return string(f) }

// IdempotencyScope is a collision-safe composite key scoping idempotency by
// verified (Issuer, Subject), pipeline identity, and idempotency key.
type IdempotencyScope struct {
	principal PrincipalKey
	pipeline  domain.PipelineID
	key       IdempotencyKey
}

// NewIdempotencyScope validates and constructs a collision-safe IdempotencyScope.
func NewIdempotencyScope(principal PrincipalKey, pipeline domain.PipelineID, key IdempotencyKey) (IdempotencyScope, error) {
	if err := principal.Validate(); err != nil {
		return IdempotencyScope{}, err
	}
	if err := pipeline.Validate(); err != nil {
		return IdempotencyScope{}, fmt.Errorf("idempotency scope pipeline: %w", ErrInvalidEnvelope)
	}
	if err := key.Validate(); err != nil {
		return IdempotencyScope{}, err
	}
	return IdempotencyScope{
		principal: principal,
		pipeline:  pipeline,
		key:       key,
	}, nil
}

// Principal returns the verified principal key component.
func (s IdempotencyScope) Principal() PrincipalKey { return s.principal }

// Pipeline returns the pipeline identity component.
func (s IdempotencyScope) Pipeline() domain.PipelineID { return s.pipeline }

// Key returns the validated idempotency key component.
func (s IdempotencyScope) Key() IdempotencyKey { return s.key }

// Validate checks whether all scope components are valid.
func (s IdempotencyScope) Validate() error {
	_, err := NewIdempotencyScope(s.principal, s.pipeline, s.key)
	return err
}

// AdmissionMode explicitly communicates whether the caller is authorized to
// create a new job or strictly limited to replaying an existing authorized job.
// Replay entitlement is never create entitlement.
type AdmissionMode string

const (
	// AdmissionModeSubmitAndReplay permits creating a new job (subject to active
	// pipeline eligibility and current schema) or replaying an existing matching job.
	AdmissionModeSubmitAndReplay AdmissionMode = "SUBMIT_AND_REPLAY"
	// AdmissionModeReplayOnly strictly prohibits creating a new job; AdmissionPort
	// may only return an existing authorized matching record (200) or conflict (409),
	// and MUST return ErrForbidden if no matching authorized record exists.
	AdmissionModeReplayOnly AdmissionMode = "REPLAY_ONLY"
)

// IsValid reports whether m is a recognized AdmissionMode.
func (m AdmissionMode) IsValid() bool {
	return m == AdmissionModeSubmitAndReplay || m == AdmissionModeReplayOnly
}

// AllowsCreate reports whether this mode permits creating a new job.
func (m AdmissionMode) AllowsCreate() bool {
	return m == AdmissionModeSubmitAndReplay
}

// CanonicalJobStatusURL builds the canonical relative status path for a validated JobID.
// Dot-only path segments ("." and "..") are explicitly rejected so HTTP path
// normalization can never redirect a job Location to a different resource.
func CanonicalJobStatusURL(jobID domain.JobID) (string, error) {
	if err := jobID.Validate(); err != nil {
		return "", err
	}
	if jobID == "." || jobID == ".." {
		return "", fmt.Errorf("job id %q is not a canonical HTTP path segment: %w", jobID, ErrInvalidInput)
	}
	return "/api/v1/jobs/" + jobID.String(), nil
}

// AdmissionCommand is the transport-independent command passed to AdmissionPort.Admit.
// Mutable payload bytes and metadata maps are defensively copied on construction and access.
type AdmissionCommand struct {
	principal     Principal
	pipeline      domain.PipelineID
	scope         IdempotencyScope
	fingerprint   RequestFingerprint
	payload       json.RawMessage
	metadata      map[string]string
	correlationID CorrelationID
	traceParent   TraceParent
	mode          AdmissionMode
}

// NewAdmissionCommand validates and constructs an immutable AdmissionCommand
// defaulting to AdmissionModeSubmitAndReplay. For replay-only requests, use
// NewAdmissionCommandWithMode.
func NewAdmissionCommand(
	principal Principal,
	pipeline domain.PipelineID,
	key IdempotencyKey,
	fingerprint RequestFingerprint,
	payload json.RawMessage,
	metadata map[string]string,
	correlationID CorrelationID,
) (AdmissionCommand, error) {
	return NewAdmissionCommandWithMode(
		principal, pipeline, key, fingerprint, payload, metadata, correlationID, AdmissionModeSubmitAndReplay,
	)
}

// NewAdmissionCommandWithMode validates and constructs an immutable AdmissionCommand
// carrying an explicit AdmissionMode (SubmitAndReplay vs ReplayOnly).
func NewAdmissionCommandWithMode(
	principal Principal,
	pipeline domain.PipelineID,
	key IdempotencyKey,
	fingerprint RequestFingerprint,
	payload json.RawMessage,
	metadata map[string]string,
	correlationID CorrelationID,
	mode AdmissionMode,
) (AdmissionCommand, error) {
	if !mode.IsValid() {
		return AdmissionCommand{}, fmt.Errorf("invalid admission mode %q: %w", mode, ErrInvalidInput)
	}
	if err := principal.Validate(); err != nil {
		return AdmissionCommand{}, err
	}
	if err := pipeline.Validate(); err != nil {
		return AdmissionCommand{}, fmt.Errorf("pipeline: %w", ErrInvalidEnvelope)
	}
	scope, err := NewIdempotencyScope(principal.Key(), pipeline, key)
	if err != nil {
		return AdmissionCommand{}, err
	}
	if err := fingerprint.Validate(); err != nil {
		return AdmissionCommand{}, err
	}
	if err := ValidateJSONObject(context.Background(), payload); err != nil {
		return AdmissionCommand{}, err
	}
	if !correlationID.IsZero() {
		if err := correlationID.Validate(); err != nil {
			return AdmissionCommand{}, err
		}
	}
	return AdmissionCommand{
		principal:     principal,
		pipeline:      pipeline,
		scope:         scope,
		fingerprint:   fingerprint,
		payload:       json.RawMessage(bytes.Clone(payload)),
		metadata:      maps.Clone(metadata),
		correlationID: correlationID,
		mode:          mode,
	}, nil
}

// Mode returns the explicit authorization mode for this admission command.
func (c AdmissionCommand) Mode() AdmissionMode { return c.mode }

// AllowsCreate reports whether this command is permitted to create a new job.
func (c AdmissionCommand) AllowsCreate() bool { return c.mode.AllowsCreate() }

// Principal returns the verified caller principal.
func (c AdmissionCommand) Principal() Principal { return c.principal }

// Pipeline returns the requested pipeline identifier.
func (c AdmissionCommand) Pipeline() domain.PipelineID { return c.pipeline }

// Scope returns the collision-safe idempotency scope.
func (c AdmissionCommand) Scope() IdempotencyScope { return c.scope }

// Fingerprint returns the exact raw-body SHA-256 fingerprint.
func (c AdmissionCommand) Fingerprint() RequestFingerprint { return c.fingerprint }

// Payload returns an independently owned copy of the validated JSON object payload.
func (c AdmissionCommand) Payload() json.RawMessage {
	return json.RawMessage(bytes.Clone(c.payload))
}

// Metadata returns an independently owned copy of approved request metadata.
func (c AdmissionCommand) Metadata() map[string]string {
	return maps.Clone(c.metadata)
}

// CorrelationID returns the validated correlation identifier.
func (c AdmissionCommand) CorrelationID() CorrelationID { return c.correlationID }

// TraceParent returns the validated server-governed W3C traceparent captured at admission, if any.
// TraceParent is strictly excluded from RequestFingerprint and idempotency matching (Decision V).
func (c AdmissionCommand) TraceParent() TraceParent { return c.traceParent }

// WithTraceParent returns a copy of the AdmissionCommand carrying a validated W3C TraceParent.
func (c AdmissionCommand) WithTraceParent(tp TraceParent) AdmissionCommand {
	c.traceParent = tp
	return c
}

// AdmissionStatus distinguishes newly committed durable admission from authorized replay.
type AdmissionStatus string

const (
	// AdmissionStatusCreated maps to HTTP 202 Accepted after confirmed durable commit.
	AdmissionStatusCreated AdmissionStatus = "CREATED"
	// AdmissionStatusReplayed maps to HTTP 200 OK for an existing authorized job with matching fingerprint.
	AdmissionStatusReplayed AdmissionStatus = "REPLAYED"
)

// JobSnapshot is the minimal, transport-independent status snapshot returned by
// admission and job status query contracts.
type JobSnapshot struct {
	JobID                 domain.JobID
	Status                domain.JobState
	StatusURL             string
	Pipeline              domain.PipelineID
	Revision              domain.PipelineRevision
	CorrelationID         CorrelationID
	CreatedAt             time.Time
	UpdatedAt             time.Time
	ProcessingAttempts    int
	PublicationAttempts   int
	ProcessingGeneration  int
	PublicationGeneration int
	FailureCode           *string
}

// AdmissionOutcome carries the classified result of AdmissionPort.Admit.
type AdmissionOutcome struct {
	Status AdmissionStatus
	Job    JobSnapshot
}

// AdmissionPort is the narrow consumer-owned application port for job admission.
// Implementations must enforce:
//  1. Resolve scoped idempotency key; evaluate current resource authorization BEFORE
//     disclosing any existing record or idempotency conflict.
//  2. If existing and authorized: matching fingerprint returns AdmissionStatusReplayed
//     (without requiring current new-admission schema); mismatched fingerprint returns
//     ErrIdempotencyConflict.
//  3. If no existing record: MUST reject with ErrForbidden when !cmd.AllowsCreate()
//     (AdmissionModeReplayOnly never creates a job).
//  4. For new jobs: require current submit authorization, active pipeline eligibility,
//     and current approved schema validation before atomic persistence (PR04).
//  5. Never return AdmissionStatusCreated on an unconfirmed/ambiguous commit.
type AdmissionPort interface {
	Admit(ctx context.Context, cmd AdmissionCommand) (AdmissionOutcome, error)
}

// JobQueryPort is the minimal consumer-owned port for authorized single-job status
// queries, supporting subsequent PR04/PR06 integration.
type JobQueryPort interface {
	GetJob(ctx context.Context, principal Principal, jobID domain.JobID) (JobSnapshot, error)
}
