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
}

// NewAdmissionCommand validates and constructs an immutable AdmissionCommand.
func NewAdmissionCommand(
	principal Principal,
	pipeline domain.PipelineID,
	key IdempotencyKey,
	fingerprint RequestFingerprint,
	payload json.RawMessage,
	metadata map[string]string,
	correlationID CorrelationID,
) (AdmissionCommand, error) {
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
	}, nil
}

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
	JobID               domain.JobID
	Status              domain.JobState
	StatusURL           string
	Pipeline            domain.PipelineID
	Revision            domain.PipelineRevision
	CorrelationID       CorrelationID
	CreatedAt           time.Time
	UpdatedAt           time.Time
	ProcessingAttempts  int
	PublicationAttempts int
	FailureCode         *string
}

// AdmissionOutcome carries the classified result of AdmissionPort.Admit.
type AdmissionOutcome struct {
	Status AdmissionStatus
	Job    JobSnapshot
}

// AdmissionPort is the narrow consumer-owned application port for job admission.
// Implementations must preserve replay-before-current-schema ordering:
//  1. Resolve scoped idempotency key.
//  2. If existing and matching fingerprint, enforce replay authorization and return
//     AdmissionStatusReplayed without requiring the current new-admission schema.
//  3. If existing and different fingerprint, return ErrIdempotencyConflict.
//  4. For new jobs, validate payload against the current approved pipeline schema
//     and persist atomically (implemented in PR04 PostgreSQL adapter).
//  5. Never return AdmissionStatusCreated on an unconfirmed/ambiguous commit.
type AdmissionPort interface {
	Admit(ctx context.Context, cmd AdmissionCommand) (AdmissionOutcome, error)
}

// JobQueryPort is the minimal consumer-owned port for authorized single-job status
// queries, supporting subsequent PR04/PR06 integration.
type JobQueryPort interface {
	GetJob(ctx context.Context, principal Principal, jobID domain.JobID) (JobSnapshot, error)
}
