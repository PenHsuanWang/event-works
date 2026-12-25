// Package application defines consumer-owned ports, immutable versioned
// processor registration, verified principal/authorization contracts,
// bounded JSON validation, and transport-independent admission contracts.
// It depends only on internal/domain and the Go standard library.
package application

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

var (
	// ErrInvalidInput indicates a malformed, invalid, or contract-violating input, envelope, or lookup key.
	ErrInvalidInput = errors.New("application: invalid input")
	// ErrInvalidEnvelope indicates a structurally valid JSON object violating the admission envelope contract.
	ErrInvalidEnvelope = errors.New("application: invalid envelope")
	// ErrUnsupportedProcessor indicates no compiled processor is registered for the exact (id, version) key.
	ErrUnsupportedProcessor = errors.New("application: unsupported processor")
	// ErrDuplicateProcessor indicates duplicate registration of the same (id, version) key.
	ErrDuplicateProcessor = errors.New("application: duplicate processor registration")
	// ErrInvalidRegistration indicates a registration with an invalid key or nil/typed-nil processor.
	ErrInvalidRegistration = errors.New("application: invalid processor registration")
	// ErrInvalidConfig indicates invalid processor, auth, schema, or pipeline configuration.
	ErrInvalidConfig = errors.New("application: invalid configuration")
	// ErrProcessingFailed indicates a business processing failure not classified as invalid input.
	ErrProcessingFailed = errors.New("application: processing failed")
	// ErrUnauthenticated indicates missing, malformed, expired, or unverified credentials.
	ErrUnauthenticated = errors.New("application: unauthenticated")
	// ErrForbidden indicates an authenticated principal is not authorized for the requested operation.
	ErrForbidden = errors.New("application: forbidden")
	// ErrNotFound indicates a resource does not exist or is inaccessible under non-disclosure policy.
	ErrNotFound = errors.New("application: not found")
	// ErrIdempotencyConflict indicates a scoped idempotency key was reused with a different request fingerprint.
	ErrIdempotencyConflict = errors.New("application: idempotency conflict")
	// ErrInvalidState indicates an operation is not legal in the resource's current state.
	ErrInvalidState = errors.New("application: invalid state")
	// ErrPayloadTooLarge indicates the request body or payload exceeded configured byte limits.
	ErrPayloadTooLarge = errors.New("application: payload too large")
	// ErrUnsupportedMediaType indicates an unsupported Content-Type, charset, or Content-Encoding.
	ErrUnsupportedMediaType = errors.New("application: unsupported media type")
	// ErrSchemaViolation indicates a syntactically valid payload failed configured pipeline JSON Schema validation.
	ErrSchemaViolation = errors.New("application: schema violation")
	// ErrCapacityExceeded indicates admission or caller capacity limits were exceeded.
	ErrCapacityExceeded = errors.New("application: capacity exceeded")
	// ErrDependencyUnavailable indicates a required durable dependency is unavailable.
	ErrDependencyUnavailable = errors.New("application: dependency unavailable")
	// ErrAmbiguousCommit indicates a durable admission commit outcome could not be confirmed; never return 202.
	ErrAmbiguousCommit = errors.New("application: ambiguous commit outcome")
	// ErrPipelineDisabled indicates the requested pipeline exists but is disabled for new submissions.
	ErrPipelineDisabled = errors.New("application: pipeline disabled")
	// ErrRevisionConflict indicates a pipeline revision already exists with a different content digest.
	ErrRevisionConflict = errors.New("application: pipeline revision digest conflict")
	// ErrStaleLease indicates a lease renewal or fenced state transition failed ownership, fence, or expiry validation.
	ErrStaleLease = errors.New("application: stale or expired lease")
	// ErrCapacityDrift indicates logical capacity counters do not match durable rows during reconciliation.
	ErrCapacityDrift = errors.New("application: capacity reconciliation drift")
	// ErrPublishTransient indicates a transient or ambiguous broker publication failure eligible for bounded retry.
	ErrPublishTransient = errors.New("application: transient or ambiguous publication failure")
	// ErrPublishPermanent indicates a permanent or operator-controlled publication failure (e.g., ACL, topic, size).
	ErrPublishPermanent = errors.New("application: permanent publication failure")
	// ErrPayloadPurged indicates an authorized payload/result was authoritatively purged under retention policy (HTTP 410).
	ErrPayloadPurged = errors.New("application: payload authoritatively purged")
	// ErrResultNotReady indicates a job has not produced a result yet or failed processing before producing one (HTTP 409).
	ErrResultNotReady = errors.New("application: job result not available")
	// ErrArtifactCorrupt indicates an unexpected missing or corrupt required durable artifact (HTTP 500, never HTTP 410).
	ErrArtifactCorrupt = errors.New("application: durable artifact integrity error")
	// ErrStaleGeneration indicates a retry expected_generation does not match the current failed generation (HTTP 409).
	ErrStaleGeneration = errors.New("application: stale retry generation")
	// ErrInvalidCursor indicates a malformed, oversized, tampered, or mismatched pagination cursor (HTTP 400).
	ErrInvalidCursor = errors.New("application: invalid pagination cursor")
	// ErrInvalidQuery indicates invalid query parameters, filters, date ranges, limits, or sort values (HTTP 400).
	ErrInvalidQuery = errors.New("application: invalid query parameters")
)

// SchemaValidationError carries sanitized, bounded schema failure metadata without
// exposing submitted payload values.
type SchemaValidationError struct {
	SchemaID string
	Pointers []string
	Summary  string
}

// Error returns a sanitized description of the schema violation.
func (e *SchemaValidationError) Error() string {
	if e == nil {
		return ErrSchemaViolation.Error()
	}
	if len(e.Pointers) > 0 {
		return fmt.Sprintf("schema %q violation at %s: %s", e.SchemaID, strings.Join(e.Pointers, ", "), e.Summary)
	}
	if e.Summary != "" {
		return fmt.Sprintf("schema %q violation: %s", e.SchemaID, e.Summary)
	}
	return ErrSchemaViolation.Error()
}

// Unwrap enables errors.Is(err, ErrSchemaViolation).
func (e *SchemaValidationError) Unwrap() error {
	return ErrSchemaViolation
}

// RetryAfterError wraps ErrCapacityExceeded or ErrDependencyUnavailable with an
// optional sanitized retry hint for HTTP Retry-After mapping.
type RetryAfterError struct {
	Err        error
	RetryAfter time.Duration
}

// Error implements error.
func (e *RetryAfterError) Error() string {
	if e == nil || e.Err == nil {
		return "<nil>"
	}
	return e.Err.Error()
}

// Unwrap returns the underlying sentinel error.
func (e *RetryAfterError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}
