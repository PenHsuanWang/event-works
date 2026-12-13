package application

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"

	"github.com/PenHsuanWang/event-works/internal/domain"
)

// Processor is the consumer-owned contract implemented by trusted compiled business processors.
// Implementations must be concurrency-safe, deterministic, side-effect-free, honor context
// cancellation, and never mutate caller-owned inputs or return aliased mutable state.
type Processor interface {
	Process(ctx context.Context, input ProcessInput) (ProcessResult, error)
}

// ProcessInput carries immutable job/pipeline context and defensive-copied JSON payload
// and metadata for a single processor invocation.
type ProcessInput struct {
	jobID    domain.JobID
	pipeline domain.PipelineRef
	payload  json.RawMessage
	metadata map[string]string
}

// NewProcessInput validates and constructs an immutable ProcessInput, copying mutable
// payload bytes and metadata maps so caller mutations cannot affect the processor.
func NewProcessInput(
	jobID domain.JobID,
	pipeline domain.PipelineRef,
	payload json.RawMessage,
	metadata map[string]string,
) (ProcessInput, error) {
	return NewProcessInputContext(context.Background(), jobID, pipeline, payload, metadata)
}

// NewProcessInputContext validates and constructs an immutable ProcessInput while
// honoring cooperative context cancellation during payload validation.
func NewProcessInputContext(
	ctx context.Context,
	jobID domain.JobID,
	pipeline domain.PipelineRef,
	payload json.RawMessage,
	metadata map[string]string,
) (ProcessInput, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ProcessInput{}, err
		}
	}
	if err := jobID.Validate(); err != nil {
		return ProcessInput{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if err := pipeline.Validate(); err != nil {
		return ProcessInput{}, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	if err := ValidateJSONObject(ctx, payload); err != nil {
		return ProcessInput{}, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ProcessInput{}, err
		}
	}
	return ProcessInput{
		jobID:    jobID,
		pipeline: pipeline,
		payload:  json.RawMessage(bytes.Clone(payload)),
		metadata: maps.Clone(metadata),
	}, nil
}

// JobID returns the immutable job identity.
func (in ProcessInput) JobID() domain.JobID { return in.jobID }

// Pipeline returns the immutable pinned pipeline reference.
func (in ProcessInput) Pipeline() domain.PipelineRef { return in.pipeline }

// Payload returns an independently owned copy of the validated JSON object payload.
func (in ProcessInput) Payload() json.RawMessage {
	return json.RawMessage(bytes.Clone(in.payload))
}

// Metadata returns an independently owned copy of the restricted metadata map.
func (in ProcessInput) Metadata() map[string]string {
	return maps.Clone(in.metadata)
}

// ProcessResult holds the validated business JSON object produced by a processor
// and any explicitly allowed metadata. It never carries runtime-owned routing,
// event identity, or transport fields.
type ProcessResult struct {
	data     json.RawMessage
	metadata map[string]string
}

// NewProcessResult validates and constructs an immutable ProcessResult, copying mutable
// byte slices and metadata maps to guarantee independent ownership.
func NewProcessResult(data json.RawMessage, metadata map[string]string) (ProcessResult, error) {
	return NewProcessResultContext(context.Background(), data, metadata)
}

// NewProcessResultContext validates and constructs an immutable ProcessResult while
// propagating the caller's context into final JSON validation and cancellation checks.
func NewProcessResultContext(ctx context.Context, data json.RawMessage, metadata map[string]string) (ProcessResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ProcessResult{}, err
		}
	}
	if err := ValidateJSONObject(ctx, data); err != nil {
		return ProcessResult{}, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ProcessResult{}, err
		}
	}
	return ProcessResult{
		data:     json.RawMessage(bytes.Clone(data)),
		metadata: maps.Clone(metadata),
	}, nil
}

// Data returns an independently owned copy of the validated JSON object result.
func (r ProcessResult) Data() json.RawMessage {
	return json.RawMessage(bytes.Clone(r.data))
}

// Metadata returns an independently owned copy of the result metadata map.
func (r ProcessResult) Metadata() map[string]string {
	return maps.Clone(r.metadata)
}
