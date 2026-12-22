package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

// ErrorResponse is the stable, sanitized JSON error envelope defined by the HTTP contract.
type ErrorResponse struct {
	Code          string `json:"code"`
	Message       string `json:"message"`
	CorrelationID string `json:"correlation_id"`
}

// JobResponse is the bounded transport DTO returned for 202 Created and 200 Replayed
// admission outcomes as well as minimal job status queries.
type JobResponse struct {
	JobID                 string  `json:"job_id"`
	Status                string  `json:"status"`
	StatusURL             string  `json:"status_url"`
	Pipeline              string  `json:"pipeline,omitempty"`
	Revision              string  `json:"revision,omitempty"`
	CorrelationID         string  `json:"correlation_id,omitempty"`
	CreatedAt             string  `json:"created_at,omitempty"`
	UpdatedAt             string  `json:"updated_at,omitempty"`
	ProcessingAttempts    *int    `json:"processing_attempts,omitempty"`
	PublicationAttempts   *int    `json:"publication_attempts,omitempty"`
	ProcessingGeneration  *int    `json:"processing_generation,omitempty"`
	PublicationGeneration *int    `json:"publication_generation,omitempty"`
	FailureCode           *string `json:"failure_code,omitempty"`
}

func jobResponseFromSnapshot(s application.JobSnapshot) JobResponse {
	resp := JobResponse{
		JobID:         s.JobID.String(),
		Status:        s.Status.String(),
		StatusURL:     s.StatusURL,
		Pipeline:      s.Pipeline.String(),
		Revision:      s.Revision.String(),
		CorrelationID: s.CorrelationID.String(),
		FailureCode:   NormalizePublicFailureCode(s.FailureCode),
	}
	if !s.CreatedAt.IsZero() {
		resp.CreatedAt = s.CreatedAt.UTC().Format(time.RFC3339)
	}
	if !s.UpdatedAt.IsZero() {
		resp.UpdatedAt = s.UpdatedAt.UTC().Format(time.RFC3339)
	}
	if s.ProcessingAttempts > 0 || !s.CreatedAt.IsZero() {
		pa := s.ProcessingAttempts
		resp.ProcessingAttempts = &pa
	}
	if s.PublicationAttempts > 0 || !s.CreatedAt.IsZero() {
		puba := s.PublicationAttempts
		resp.PublicationAttempts = &puba
	}
	if s.ProcessingGeneration > 0 {
		pg := s.ProcessingGeneration
		resp.ProcessingGeneration = &pg
	}
	if s.PublicationGeneration > 0 {
		pubg := s.PublicationGeneration
		resp.PublicationGeneration = &pubg
	}
	return resp
}

// ParsedEnvelope holds the strictly validated admission request fields extracted from
// raw UTF-8 JSON bytes while preserving exact raw payload bytes and numeric precision.
type ParsedEnvelope struct {
	Pipeline      domain.PipelineID
	Payload       json.RawMessage
	Metadata      map[string]string
	CorrelationID application.CorrelationID
}

// ParseAdmissionEnvelope enforces strict UTF-8 RFC 8259 JSON syntax, bounded nesting
// depth, recursive duplicate-key rejection, exact case-sensitive envelope and metadata
// key names (rejecting Go struct case-insensitive matching and unknown fields),
// independent payload byte limits, and exact raw payload preservation.
func ParseAdmissionEnvelope(
	ctx context.Context,
	rawBody []byte,
	maxDepth int,
	maxPayloadBytes int64,
) (ParsedEnvelope, error) {
	if err := application.ValidateJSONObjectBounded(ctx, rawBody, maxDepth); err != nil {
		return ParsedEnvelope{}, err
	}

	var root map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &root); err != nil {
		return ParsedEnvelope{}, fmt.Errorf("decode admission envelope: %w", application.ErrInvalidInput)
	}

	// Enforce exact case-sensitive top-level key allowlist: pipeline, payload, optional metadata.
	for k := range root {
		if k != "pipeline" && k != "payload" && k != "metadata" {
			return ParsedEnvelope{}, fmt.Errorf("unknown envelope field %q: %w", k, application.ErrInvalidEnvelope)
		}
	}

	rawPipeline, hasPipeline := root["pipeline"]
	if !hasPipeline {
		return ParsedEnvelope{}, fmt.Errorf("missing required field \"pipeline\": %w", application.ErrInvalidEnvelope)
	}
	pipelineStr, err := decodeStrictJSONString(rawPipeline)
	if err != nil {
		return ParsedEnvelope{}, fmt.Errorf("field \"pipeline\" must be a string: %w", application.ErrInvalidEnvelope)
	}
	pipelineID, err := domain.ParsePipelineID(pipelineStr)
	if err != nil {
		return ParsedEnvelope{}, fmt.Errorf("invalid field \"pipeline\": %w", application.ErrInvalidEnvelope)
	}

	rawPayload, hasPayload := root["payload"]
	if !hasPayload {
		return ParsedEnvelope{}, fmt.Errorf("missing required field \"payload\": %w", application.ErrInvalidEnvelope)
	}
	if !isRawJSONObject(rawPayload) {
		return ParsedEnvelope{}, fmt.Errorf("field \"payload\" must be a JSON object: %w", application.ErrInvalidEnvelope)
	}
	if maxPayloadBytes > 0 && int64(len(rawPayload)) > maxPayloadBytes {
		return ParsedEnvelope{}, fmt.Errorf("payload exceeds maximum %d bytes: %w", maxPayloadBytes, application.ErrPayloadTooLarge)
	}

	var meta map[string]string
	var corrID application.CorrelationID
	if rawMeta, hasMeta := root["metadata"]; hasMeta {
		if !isRawJSONObject(rawMeta) {
			return ParsedEnvelope{}, fmt.Errorf("field \"metadata\" must be a JSON object: %w", application.ErrInvalidEnvelope)
		}
		var metaFields map[string]json.RawMessage
		if err := json.Unmarshal(rawMeta, &metaFields); err != nil {
			return ParsedEnvelope{}, fmt.Errorf("decode metadata object: %w", application.ErrInvalidEnvelope)
		}
		for mk := range metaFields {
			if mk != "correlation_id" {
				return ParsedEnvelope{}, fmt.Errorf("unknown metadata field %q: %w", mk, application.ErrInvalidEnvelope)
			}
		}
		if rawCorr, hasCorr := metaFields["correlation_id"]; hasCorr {
			corrStr, err := decodeStrictJSONString(rawCorr)
			if err != nil {
				return ParsedEnvelope{}, fmt.Errorf("metadata.correlation_id must be a string: %w", application.ErrInvalidEnvelope)
			}
			parsedCorr, err := application.ParseCorrelationID(corrStr)
			if err != nil {
				return ParsedEnvelope{}, err
			}
			corrID = parsedCorr
			meta = map[string]string{"correlation_id": parsedCorr.String()}
		}
	}

	return ParsedEnvelope{
		Pipeline:      pipelineID,
		Payload:       json.RawMessage(bytes.Clone(rawPayload)),
		Metadata:      meta,
		CorrelationID: corrID,
	}, nil
}

func isRawJSONObject(raw json.RawMessage) bool {
	trimmed := trimJSONSpace(raw)
	return len(trimmed) >= 2 && trimmed[0] == '{' && trimmed[len(trimmed)-1] == '}'
}

func decodeStrictJSONString(raw json.RawMessage) (string, error) {
	trimmed := trimJSONSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '"' {
		return "", fmt.Errorf("not a JSON string")
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", err
	}
	return s, nil
}

func trimJSONSpace(raw []byte) []byte {
	start := 0
	for start < len(raw) && isJSONSpace(raw[start]) {
		start++
	}
	end := len(raw)
	for end > start && isJSONSpace(raw[end-1]) {
		end--
	}
	return raw[start:end]
}

func isJSONSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

// allowedPublicFailureCodes is the explicit allowlist of approved public domain
// failure codes permitted for HTTP response disclosure (F02-A). Any value absent
// from this set (including uppercase arbitrary or secret-bearing strings) is
// normalized to "INTERNAL_FAILURE" without modifying authoritative DB rows.
var allowedPublicFailureCodes = map[string]struct{}{
	// Processing / worker / reaper codes:
	"PIPELINE_REVISION_MISSING":     {},
	"UNSUPPORTED_PROCESSOR":         {},
	"PROCESSING_DEADLINE_EXHAUSTED": {},
	"PROCESSING_BUDGET_EXHAUSTED":   {},
	"INVALID_PIPELINE_REF":          {},
	"ATTEMPT_TIMEOUT":               {},
	"INVALID_INPUT":                 {},
	"PROCESSOR_PANIC":               {},
	"PROCESSOR_INVALID_INPUT":       {},
	"PROCESSOR_CONFIG_ERROR":        {},
	"PROCESSOR_TRANSIENT":           {},
	"OUTPUT_TOO_LARGE":              {},
	"SCHEMA_COMPILE_ERROR":          {},
	"OUTPUT_SCHEMA_VIOLATION":       {},
	"INVALID_PARTITION_KEY":         {},
	"EVENT_ID_GENERATION_FAILED":    {},
	"EVENT_TOO_LARGE":               {},
	"EVENT_BUILD_FAILED":            {},
	"LEASE_EXPIRED_RECOVERED":       {},
	"LEASE_EXPIRED_EXHAUSTED":       {},

	// Publication / relay / Kafka / reaper codes:
	"PUBLICATION_DEADLINE_EXHAUSTED":      {},
	"PUBLICATION_BUDGET_EXHAUSTED":        {},
	"PUBLICATION_LEASE_EXPIRED_RECOVERED": {},
	"PUBLICATION_LEASE_EXPIRED_EXHAUSTED": {},
	"CORRUPT_PUBLICATION_ARTIFACT":        {},
	"INVALID_BROKER_RECEIPT":              {},
	"RECEIPT_TOPIC_MISMATCH":              {},
	"PUBLISH_TRANSIENT":                   {},
	"PUBLISH_PERMANENT":                   {},
	"PUBLISH_DELIVERY_TIMEOUT":            {},
	"TOPIC_NOT_AUTHORIZED":                {},
	"KAFKA_PRODUCER_UNINITIALIZED":        {},
	"KAFKA_KEY_INVALID":                   {},
	"KAFKA_HEADERS_INVALID":               {},
	"KAFKA_RECORD_TOO_LARGE":              {},
	"KAFKA_RECEIPT_MISSING":               {},
	"KAFKA_RECEIPT_INVALID":               {},
	"KAFKA_DELIVERY_TIMEOUT":              {},
	"KAFKA_DELIVERY_CANCELED":             {},
	"KAFKA_BUFFER_FULL":                   {},
	"KAFKA_CLIENT_CLOSED":                 {},
	"KAFKA_TOPIC_INVALID":                 {},
	"KAFKA_ACL_DENIED":                    {},
	"KAFKA_AUTH_FAILED":                   {},
	"KAFKA_CONFIG_INCOMPATIBLE":           {},
	"KAFKA_BROKER_RETRIABLE":              {},
	"KAFKA_BROKER_REJECTED":               {},
	"KAFKA_TRANSPORT_ERROR":               {},
	"KAFKA_BROKER_UNAVAILABLE":            {},

	// Normalized generic fallback:
	"INTERNAL_FAILURE": {},
}

// NormalizePublicFailureCode maps raw failure codes strictly against the explicit
// public domain allowlist (F02-A). Unknown codes (including arbitrary uppercase
// secret-bearing values) map to "INTERNAL_FAILURE".
func NormalizePublicFailureCode(raw *string) *string {
	if raw == nil {
		return nil
	}
	if _, ok := allowedPublicFailureCodes[*raw]; ok {
		cp := *raw
		return &cp
	}
	fallback := "INTERNAL_FAILURE"
	return &fallback
}
