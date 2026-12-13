// Package transform implements the EventWorks reference deterministic transform processor.
// It renames the root numeric "value" field to "processed_value", preserves unrelated
// business fields and nested data with exact numeric fidelity, and rejects missing,
// non-numeric, or colliding fields. It performs no external I/O.
package transform

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	// DefaultID is the canonical processor identifier for the reference transform processor.
	DefaultID domain.ProcessorID = "transform"
	// DefaultVersion is the canonical version for the reference transform processor.
	DefaultVersion domain.ProcessorVersion = "1.0.0"

	sourceField = "value"
	targetField = "processed_value"
)

// Key returns the validated canonical ProcessorKey for this reference processor.
func Key() domain.ProcessorKey {
	key, err := domain.NewProcessorKey(DefaultID, DefaultVersion)
	if err != nil {
		panic(err)
	}
	return key
}

// Processor is a stateless, concurrency-safe transform implementation of application.Processor.
type Processor struct{}

// New constructs a new transform Processor.
func New() *Processor {
	return &Processor{}
}

// Process renames root numeric field "value" to "processed_value" deterministically
// while preserving all other fields and exact JSON numeric representations.
func (p *Processor) Process(ctx context.Context, input application.ProcessInput) (application.ProcessResult, error) {
	if err := ctx.Err(); err != nil {
		return application.ProcessResult{}, err
	}
	payload := input.Payload()
	if err := application.ValidateJSONObject(ctx, payload); err != nil {
		return application.ProcessResult{}, err
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return application.ProcessResult{}, fmt.Errorf("decode JSON object: %w", application.ErrInvalidInput)
	}

	if err := ctx.Err(); err != nil {
		return application.ProcessResult{}, err
	}

	if _, exists := fields[targetField]; exists {
		return application.ProcessResult{}, fmt.Errorf("field %q already exists: %w", targetField, application.ErrInvalidInput)
	}
	rawVal, ok := fields[sourceField]
	if !ok {
		return application.ProcessResult{}, fmt.Errorf("missing required field %q: %w", sourceField, application.ErrInvalidInput)
	}
	if !isJSONNumber(rawVal) {
		return application.ProcessResult{}, fmt.Errorf("field %q must be a JSON number: %w", sourceField, application.ErrInvalidInput)
	}

	delete(fields, sourceField)
	fields[targetField] = json.RawMessage(bytes.Clone(bytes.TrimSpace(rawVal)))

	out, err := marshalDeterministicObject(ctx, fields)
	if err != nil {
		return application.ProcessResult{}, err
	}
	return application.NewProcessResult(out, nil)
}

func isJSONNumber(raw json.RawMessage) bool {
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(raw)))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return false
	}
	_, ok := tok.(json.Number)
	return ok
}

func marshalDeterministicObject(ctx context.Context, fields map[string]json.RawMessage) (json.RawMessage, error) {
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, k := range keys {
		if i%64 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if i > 0 {
			buf.WriteByte(',')
		}
		encodedKey, err := json.Marshal(k)
		if err != nil {
			return nil, fmt.Errorf("encode field key: %w", application.ErrProcessingFailed)
		}
		buf.Write(encodedKey)
		buf.WriteByte(':')
		buf.Write(bytes.TrimSpace(fields[k]))
	}
	buf.WriteByte('}')
	return json.RawMessage(buf.Bytes()), nil
}
