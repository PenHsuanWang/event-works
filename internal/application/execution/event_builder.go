package execution

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

const maxPartitionKeyBytes = 256

type canonicalEventEnvelope struct {
	EventID       string                 `json:"event_id"`
	EventType     string                 `json:"event_type"`
	SchemaVersion string                 `json:"schema_version"`
	Source        string                 `json:"source"`
	Timestamp     string                 `json:"timestamp"`
	CorrelationID string                 `json:"correlation_id"`
	JobID         string                 `json:"job_id"`
	Pipeline      canonicalEventPipeline `json:"pipeline"`
	Processor     canonicalEventProc     `json:"processor"`
	Data          json.RawMessage        `json:"data"`
}

type canonicalEventPipeline struct {
	Name     string `json:"name"`
	Revision string `json:"revision"`
}

type canonicalEventProc struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// ExtractPartitionKey strictly extracts a non-empty bounded UTF-8 string
// partition key from the exact top-level keyField of a validated JSON object.
// Never performs case-insensitive fallback or coerces non-string types.
func ExtractPartitionKey(ctx context.Context, resultBytes json.RawMessage, keyField string) ([]byte, error) {
	if keyField == "" {
		return nil, fmt.Errorf("key_field is empty: %w", application.ErrInvalidConfig)
	}
	if err := application.ValidateJSONObject(ctx, resultBytes); err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(resultBytes, &fields); err != nil {
		return nil, fmt.Errorf("unmarshal result fields: %w", application.ErrInvalidInput)
	}
	rawVal, ok := fields[keyField]
	if !ok {
		return nil, fmt.Errorf("missing partition key field %q: %w", keyField, application.ErrInvalidInput)
	}
	var keyStr string
	if err := json.Unmarshal(rawVal, &keyStr); err != nil {
		return nil, fmt.Errorf("partition key field %q must be a JSON string: %w", keyField, application.ErrInvalidInput)
	}
	if len(keyStr) == 0 || len(keyStr) > maxPartitionKeyBytes || !utf8.ValidString(keyStr) {
		return nil, fmt.Errorf("partition key field %q must be 1..%d valid UTF-8 bytes: %w", keyField, maxPartitionKeyBytes, application.ErrInvalidInput)
	}
	return []byte(keyStr), nil
}

// BuildCanonicalEventEnvelope constructs the immutable EventWorks v1 JSON event
// matching docs/design/draft/event-v1.schema.json while preserving exact raw
// numeric precision inside the embedded `data` object.
func BuildCanonicalEventEnvelope(
	ctx context.Context,
	eventID domain.EventID,
	snap application.PipelineRevisionSnapshot,
	jobID domain.JobID,
	corrID application.CorrelationID,
	resultBytes json.RawMessage,
	timestamp time.Time,
) (json.RawMessage, error) {
	if err := eventID.Validate(); err != nil {
		return nil, fmt.Errorf("event_id: %w", application.ErrInvalidInput)
	}
	if err := jobID.Validate(); err != nil {
		return nil, fmt.Errorf("job_id: %w", application.ErrInvalidInput)
	}
	if err := corrID.Validate(); err != nil {
		return nil, err
	}
	if err := application.ValidateJSONObject(ctx, resultBytes); err != nil {
		return nil, err
	}
	if timestamp.IsZero() {
		return nil, fmt.Errorf("event timestamp must not be zero: %w", application.ErrInvalidInput)
	}

	env := canonicalEventEnvelope{
		EventID:       eventID.String(),
		EventType:     snap.EventType,
		SchemaVersion: snap.EventSchemaVersion,
		Source:        snap.EventSource,
		Timestamp:     timestamp.UTC().Format(time.RFC3339),
		CorrelationID: corrID.String(),
		JobID:         jobID.String(),
		Pipeline: canonicalEventPipeline{
			Name:     snap.Pipeline.String(),
			Revision: snap.Revision.String(),
		},
		Processor: canonicalEventProc{
			Name:    snap.Processor.ID().String(),
			Version: snap.Processor.Version().String(),
		},
		Data: json.RawMessage(bytes.Clone(resultBytes)),
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(env); err != nil {
		return nil, fmt.Errorf("encode event envelope: %w", application.ErrProcessingFailed)
	}
	out := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	if int64(len(out)) > snap.MaxEventValueBytes {
		return nil, fmt.Errorf("event envelope size %d exceeds limit %d: %w", len(out), snap.MaxEventValueBytes, application.ErrPayloadTooLarge)
	}
	if err := application.ValidateJSONObject(ctx, out); err != nil {
		return nil, err
	}
	return json.RawMessage(out), nil
}
