package application

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	// CanonicalEventSchemaVersion is the pinned EventWorks event envelope schema version.
	CanonicalEventSchemaVersion = "1.0"
	// CanonicalEventSource is the pinned EventWorks event envelope source identifier.
	CanonicalEventSource = "event-works"

	maxTopicLen      = 249
	maxEventTypeLen  = 128
	maxKeyFieldLen   = 128
	maxSchemaIDLen   = 128
	maxSchemaSizeCap = 1 << 20 // 1 MiB per stored schema resource
)

// SchemaCompiler compiles a bounded map of trusted local schema documents into
// an immutable SchemaValidator. Consumer-owned so execution services remain
// decoupled from concrete schema-library adapters.
type SchemaCompiler interface {
	Compile(schemas map[string][]byte) (SchemaValidator, error)
}

// PipelineRevisionSnapshot is an immutable, content-addressed configuration
// snapshot pinned to every durably accepted job so historical work is never
// reinterpreted under a newer pipeline revision.
type PipelineRevisionSnapshot struct {
	Pipeline               domain.PipelineID
	Revision               domain.PipelineRevision
	Digest                 string
	Processor              domain.ProcessorKey
	InputSchemaID          string
	InputSchemaDigest      string
	InputSchemaBytes       []byte
	OutputSchemaID         string
	OutputSchemaDigest     string
	OutputSchemaBytes      []byte
	AdditionalSchemas      map[string][]byte
	EventType              string
	EventSchemaVersion     string
	EventSource            string
	Topic                  string
	KeyField               string
	MaxProcessingAttempts  int
	ProcessingDeadline     time.Duration
	MaxPublicationAttempts int
	PublicationDeadline    time.Duration
	MaxResultBytes         int64
	MaxEventValueBytes     int64
}

// PipelineActivation represents the mutable activation pointer for a pipeline,
// intentionally separated from immutable PipelineRevisionSnapshot contents.
type PipelineActivation struct {
	Pipeline       domain.PipelineID
	ActiveRevision domain.PipelineRevision
	Enabled        bool
	UpdatedAt      time.Time
}

// PipelineStore is the consumer-owned persistence port for immutable pipeline
// revision snapshots and mutable pipeline activation state.
type PipelineStore interface {
	PutRevision(ctx context.Context, snap PipelineRevisionSnapshot) error
	SetActivation(ctx context.Context, act PipelineActivation) error
	GetRevision(ctx context.Context, pipeline domain.PipelineID, revision domain.PipelineRevision) (PipelineRevisionSnapshot, error)
	GetActivePipeline(ctx context.Context, pipeline domain.PipelineID) (PipelineRevisionSnapshot, bool, error)
}

// PipelineActivationEntry pairs an immutable pipeline revision snapshot with its
// desired mutable activation enabled flag for atomic startup synchronization (F01).
type PipelineActivationEntry struct {
	Snapshot PipelineRevisionSnapshot
	Enabled  bool
}

// PipelineActivationSyncRequest defines an atomic startup activation update (F01):
//   - Registers all immutable snapshots (rejecting digest conflicts).
//   - Refuses to silently revert an existing pipeline to an older revision
//     (created before the currently active revision) unless AllowRevisionRollback is true.
//   - Disables any previously active pipeline omitted from Entries while preserving
//     its historical immutable revisions and accepted jobs for authorized replay.
type PipelineActivationSyncRequest struct {
	Entries               []PipelineActivationEntry
	AllowRevisionRollback bool
}

// PipelineActivationSyncer is the consumer-owned persistence port for atomic
// multi-pipeline revision registration and governed activation publication (F01).
type PipelineActivationSyncer interface {
	SyncPipelineActivations(ctx context.Context, req PipelineActivationSyncRequest) error
}

// Clone returns an independently owned copy of the snapshot with cloned byte slices and map.
func (s PipelineRevisionSnapshot) Clone() PipelineRevisionSnapshot {
	out := s
	out.InputSchemaBytes = bytes.Clone(s.InputSchemaBytes)
	out.OutputSchemaBytes = bytes.Clone(s.OutputSchemaBytes)
	if len(s.AdditionalSchemas) > 0 {
		out.AdditionalSchemas = make(map[string][]byte, len(s.AdditionalSchemas))
		for k, v := range s.AdditionalSchemas {
			out.AdditionalSchemas[k] = bytes.Clone(v)
		}
	} else {
		out.AdditionalSchemas = nil
	}
	return out
}

// SchemaDocuments returns a freshly cloned map of all trusted local schema
// documents pinned by this snapshot (input, output, and any additional local resources).
func (s PipelineRevisionSnapshot) SchemaDocuments() map[string][]byte {
	docs := make(map[string][]byte, 2+len(s.AdditionalSchemas))
	for k, v := range s.AdditionalSchemas {
		docs[k] = bytes.Clone(v)
	}
	docs[s.InputSchemaID] = bytes.Clone(s.InputSchemaBytes)
	docs[s.OutputSchemaID] = bytes.Clone(s.OutputSchemaBytes)
	return docs
}

// Ref returns the validated domain.PipelineRef for this snapshot.
func (s PipelineRevisionSnapshot) Ref() (domain.PipelineRef, error) {
	return domain.NewPipelineRef(s.Pipeline, s.Revision, s.Processor)
}

// ComputeSHA256Hex returns the lowercase 64-character SHA-256 hex digest of raw.
func ComputeSHA256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// ComputeDigest computes the canonical SHA-256 hex digest over all immutable
// semantic fields of the snapshot using length-prefixed framing to eliminate
// concatenation ambiguity.
func (s PipelineRevisionSnapshot) ComputeDigest() (string, error) {
	if err := s.validateFieldsWithoutDigest(); err != nil {
		return "", err
	}
	h := sha256.New()
	writeBytes := func(label string, b []byte) {
		var lenBuf [8]byte
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(label)))
		h.Write(lenBuf[:])
		h.Write([]byte(label))
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(b)))
		h.Write(lenBuf[:])
		h.Write(b)
	}
	writeStr := func(label, v string) { writeBytes(label, []byte(v)) }
	writeInt64 := func(label string, v int64) {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(v))
		writeBytes(label, buf[:])
	}

	writeStr("pipeline", s.Pipeline.String())
	writeStr("revision", s.Revision.String())
	writeStr("processor_id", s.Processor.ID().String())
	writeStr("processor_version", s.Processor.Version().String())
	writeStr("input_schema_id", s.InputSchemaID)
	writeStr("input_schema_digest", ComputeSHA256Hex(s.InputSchemaBytes))
	writeBytes("input_schema_bytes", s.InputSchemaBytes)
	writeStr("output_schema_id", s.OutputSchemaID)
	writeStr("output_schema_digest", ComputeSHA256Hex(s.OutputSchemaBytes))
	writeBytes("output_schema_bytes", s.OutputSchemaBytes)

	addKeys := slices.Sorted(maps.Keys(s.AdditionalSchemas))
	writeInt64("additional_schemas_count", int64(len(addKeys)))
	for _, k := range addKeys {
		writeStr("additional_schema_id", k)
		writeBytes("additional_schema_bytes", s.AdditionalSchemas[k])
	}

	writeStr("event_type", s.EventType)
	writeStr("event_schema_version", s.EventSchemaVersion)
	writeStr("event_source", s.EventSource)
	writeStr("topic", s.Topic)
	writeStr("key_field", s.KeyField)
	writeInt64("max_processing_attempts", int64(s.MaxProcessingAttempts))
	writeInt64("processing_deadline_seconds", int64(s.ProcessingDeadline/time.Second))
	writeInt64("max_publication_attempts", int64(s.MaxPublicationAttempts))
	writeInt64("publication_deadline_seconds", int64(s.PublicationDeadline/time.Second))
	writeInt64("max_result_bytes", s.MaxResultBytes)
	writeInt64("max_event_value_bytes", s.MaxEventValueBytes)

	return hex.EncodeToString(h.Sum(nil)), nil
}

// Finalize populates InputSchemaDigest, OutputSchemaDigest, and Digest from the
// snapshot's canonical contents and validates the resulting immutable snapshot.
func (s PipelineRevisionSnapshot) Finalize() (PipelineRevisionSnapshot, error) {
	out := s.Clone()
	if out.EventSchemaVersion == "" {
		out.EventSchemaVersion = CanonicalEventSchemaVersion
	}
	if out.EventSource == "" {
		out.EventSource = CanonicalEventSource
	}
	out.InputSchemaDigest = ComputeSHA256Hex(out.InputSchemaBytes)
	out.OutputSchemaDigest = ComputeSHA256Hex(out.OutputSchemaBytes)
	digest, err := out.ComputeDigest()
	if err != nil {
		return PipelineRevisionSnapshot{}, err
	}
	out.Digest = digest
	if err := out.Validate(); err != nil {
		return PipelineRevisionSnapshot{}, err
	}
	return out, nil
}

// Validate verifies every field, schema digest, and canonical snapshot digest.
func (s PipelineRevisionSnapshot) Validate() error {
	if err := s.validateFieldsWithoutDigest(); err != nil {
		return err
	}
	if want := ComputeSHA256Hex(s.InputSchemaBytes); s.InputSchemaDigest != want {
		return fmt.Errorf("input_schema_digest mismatch: %w", ErrInvalidConfig)
	}
	if want := ComputeSHA256Hex(s.OutputSchemaBytes); s.OutputSchemaDigest != want {
		return fmt.Errorf("output_schema_digest mismatch: %w", ErrInvalidConfig)
	}
	expectedDigest, err := s.ComputeDigest()
	if err != nil {
		return err
	}
	if s.Digest != expectedDigest {
		return fmt.Errorf("pipeline revision digest mismatch: %w", ErrInvalidConfig)
	}
	return nil
}

func (s PipelineRevisionSnapshot) validateFieldsWithoutDigest() error {
	if err := s.Pipeline.Validate(); err != nil {
		return fmt.Errorf("pipeline: %w", ErrInvalidConfig)
	}
	if err := s.Revision.Validate(); err != nil {
		return fmt.Errorf("revision: %w", ErrInvalidConfig)
	}
	if err := s.Processor.Validate(); err != nil {
		return fmt.Errorf("processor key: %w", ErrInvalidConfig)
	}
	if err := validateSchemaResourceID(s.InputSchemaID); err != nil {
		return fmt.Errorf("input_schema_id: %w", err)
	}
	if len(s.InputSchemaBytes) == 0 || len(s.InputSchemaBytes) > maxSchemaSizeCap || !utf8.Valid(s.InputSchemaBytes) {
		return fmt.Errorf("input_schema_bytes invalid or out of bounds: %w", ErrInvalidConfig)
	}
	if err := validateSchemaResourceID(s.OutputSchemaID); err != nil {
		return fmt.Errorf("output_schema_id: %w", err)
	}
	if len(s.OutputSchemaBytes) == 0 || len(s.OutputSchemaBytes) > maxSchemaSizeCap || !utf8.Valid(s.OutputSchemaBytes) {
		return fmt.Errorf("output_schema_bytes invalid or out of bounds: %w", ErrInvalidConfig)
	}
	if s.InputSchemaID == s.OutputSchemaID && !bytes.Equal(s.InputSchemaBytes, s.OutputSchemaBytes) {
		return fmt.Errorf("input and output share schema id %q with different bytes: %w", s.InputSchemaID, ErrInvalidConfig)
	}
	for id, raw := range s.AdditionalSchemas {
		if err := validateSchemaResourceID(id); err != nil {
			return fmt.Errorf("additional schema id %q: %w", id, err)
		}
		if id == s.InputSchemaID || id == s.OutputSchemaID {
			return fmt.Errorf("additional schema id %q collides with input/output schema: %w", id, ErrInvalidConfig)
		}
		if len(raw) == 0 || len(raw) > maxSchemaSizeCap || !utf8.Valid(raw) {
			return fmt.Errorf("additional schema %q bytes invalid: %w", id, ErrInvalidConfig)
		}
	}
	if len(s.EventType) == 0 || len(s.EventType) > maxEventTypeLen || strings.TrimSpace(s.EventType) != s.EventType || !utf8.ValidString(s.EventType) {
		return fmt.Errorf("event_type invalid: %w", ErrInvalidConfig)
	}
	if s.EventSchemaVersion != CanonicalEventSchemaVersion {
		return fmt.Errorf("event_schema_version must be %q: %w", CanonicalEventSchemaVersion, ErrInvalidConfig)
	}
	if s.EventSource != CanonicalEventSource {
		return fmt.Errorf("event_source must be %q: %w", CanonicalEventSource, ErrInvalidConfig)
	}
	if err := validateKafkaTopicName(s.Topic); err != nil {
		return err
	}
	if len(s.KeyField) == 0 || len(s.KeyField) > maxKeyFieldLen || strings.TrimSpace(s.KeyField) != s.KeyField || !utf8.ValidString(s.KeyField) {
		return fmt.Errorf("key_field invalid: %w", ErrInvalidConfig)
	}
	if s.MaxProcessingAttempts < 1 || s.MaxProcessingAttempts > 20 {
		return fmt.Errorf("max_processing_attempts must be 1..20: %w", ErrInvalidConfig)
	}
	if s.ProcessingDeadline < time.Second || s.ProcessingDeadline%time.Second != 0 || s.ProcessingDeadline > 24*time.Hour {
		return fmt.Errorf("processing_deadline must be whole seconds between 1s and 24h: %w", ErrInvalidConfig)
	}
	if s.MaxPublicationAttempts < 1 || s.MaxPublicationAttempts > 20 {
		return fmt.Errorf("max_publication_attempts must be 1..20: %w", ErrInvalidConfig)
	}
	if s.PublicationDeadline < time.Second || s.PublicationDeadline%time.Second != 0 || s.PublicationDeadline > 24*time.Hour {
		return fmt.Errorf("publication_deadline must be whole seconds between 1s and 24h: %w", ErrInvalidConfig)
	}
	if s.MaxResultBytes < 1 || s.MaxResultBytes > 10<<20 {
		return fmt.Errorf("max_result_bytes out of bounds: %w", ErrInvalidConfig)
	}
	if s.MaxEventValueBytes < s.MaxResultBytes || s.MaxEventValueBytes > 10<<20 {
		return fmt.Errorf("max_event_value_bytes must be >= max_result_bytes and <= 10MiB: %w", ErrInvalidConfig)
	}
	return nil
}

func validateSchemaResourceID(id string) error {
	if len(id) == 0 || len(id) > maxSchemaIDLen || strings.TrimSpace(id) != id {
		return fmt.Errorf("invalid schema id %q: %w", id, ErrInvalidConfig)
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' || c == ':'
		if !ok {
			return fmt.Errorf("invalid schema id character in %q: %w", id, ErrInvalidConfig)
		}
	}
	return nil
}

func validateKafkaTopicName(topic string) error {
	if len(topic) == 0 || len(topic) > maxTopicLen || topic == "." || topic == ".." {
		return fmt.Errorf("invalid topic name %q: %w", topic, ErrInvalidConfig)
	}
	for i := 0; i < len(topic); i++ {
		c := topic[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-'
		if !ok {
			return fmt.Errorf("invalid topic character in %q: %w", topic, ErrInvalidConfig)
		}
	}
	return nil
}
