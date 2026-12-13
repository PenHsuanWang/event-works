package domain

import (
	"fmt"
	"unicode/utf8"
)

const (
	maxIdentifierBytes = 128
	maxRevisionBytes   = 64
)

// validateToken checks that s is non-empty, valid UTF-8, within maxLen bytes,
// and contains only safe ASCII identifier characters [A-Za-z0-9._:+-].
func validateToken(s string, maxLen int) bool {
	if len(s) == 0 || len(s) > maxLen || !utf8.ValidString(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		isAllowedPunct := c == '.' || c == '_' || c == ':' || c == '+' || c == '-'
		if !isAlpha && !isDigit && !isAllowedPunct {
			return false
		}
	}
	return true
}

// JobID uniquely identifies a durable job in EventWorks.
type JobID string

// ParseJobID validates and constructs a JobID.
func ParseJobID(raw string) (JobID, error) {
	if !validateToken(raw, maxIdentifierBytes) {
		return "", fmt.Errorf("job id: %w", ErrInvalidID)
	}
	return JobID(raw), nil
}

// Validate checks whether the JobID is valid and non-zero.
func (id JobID) Validate() error {
	_, err := ParseJobID(string(id))
	return err
}

// IsZero reports whether the JobID is the zero value.
func (id JobID) IsZero() bool { return id == "" }

// String returns the canonical string representation.
func (id JobID) String() string { return string(id) }

// EventID uniquely identifies an emitted business event.
type EventID string

// ParseEventID validates and constructs an EventID.
func ParseEventID(raw string) (EventID, error) {
	if !validateToken(raw, maxIdentifierBytes) {
		return "", fmt.Errorf("event id: %w", ErrInvalidID)
	}
	return EventID(raw), nil
}

// Validate checks whether the EventID is valid and non-zero.
func (id EventID) Validate() error {
	_, err := ParseEventID(string(id))
	return err
}

// IsZero reports whether the EventID is the zero value.
func (id EventID) IsZero() bool { return id == "" }

// String returns the canonical string representation.
func (id EventID) String() string { return string(id) }

// PipelineID identifies a named approved pipeline.
type PipelineID string

// ParsePipelineID validates and constructs a PipelineID.
func ParsePipelineID(raw string) (PipelineID, error) {
	if !validateToken(raw, maxIdentifierBytes) {
		return "", fmt.Errorf("pipeline id: %w", ErrInvalidID)
	}
	return PipelineID(raw), nil
}

// Validate checks whether the PipelineID is valid and non-zero.
func (id PipelineID) Validate() error {
	_, err := ParsePipelineID(string(id))
	return err
}

// IsZero reports whether the PipelineID is the zero value.
func (id PipelineID) IsZero() bool { return id == "" }

// String returns the canonical string representation.
func (id PipelineID) String() string { return string(id) }

// PipelineRevision identifies an immutable pinned revision of a pipeline.
type PipelineRevision string

// ParsePipelineRevision validates and constructs a PipelineRevision.
func ParsePipelineRevision(raw string) (PipelineRevision, error) {
	if !validateToken(raw, maxRevisionBytes) {
		return "", fmt.Errorf("pipeline revision: %w", ErrInvalidRevision)
	}
	return PipelineRevision(raw), nil
}

// Validate checks whether the PipelineRevision is valid and non-zero.
func (r PipelineRevision) Validate() error {
	_, err := ParsePipelineRevision(string(r))
	return err
}

// IsZero reports whether the PipelineRevision is the zero value.
func (r PipelineRevision) IsZero() bool { return r == "" }

// String returns the canonical string representation.
func (r PipelineRevision) String() string { return string(r) }

// ProcessorID identifies a trusted compiled processor family.
type ProcessorID string

// ParseProcessorID validates and constructs a ProcessorID.
func ParseProcessorID(raw string) (ProcessorID, error) {
	if !validateToken(raw, maxIdentifierBytes) {
		return "", fmt.Errorf("processor id: %w", ErrInvalidID)
	}
	return ProcessorID(raw), nil
}

// Validate checks whether the ProcessorID is valid and non-zero.
func (id ProcessorID) Validate() error {
	_, err := ParseProcessorID(string(id))
	return err
}

// IsZero reports whether the ProcessorID is the zero value.
func (id ProcessorID) IsZero() bool { return id == "" }

// String returns the canonical string representation.
func (id ProcessorID) String() string { return string(id) }

// ProcessorVersion identifies an exact compiled processor version.
// Version comparison is exact string equality; no SemVer coercion or fallback is performed.
type ProcessorVersion string

// ParseProcessorVersion validates and constructs a ProcessorVersion.
func ParseProcessorVersion(raw string) (ProcessorVersion, error) {
	if !validateToken(raw, maxIdentifierBytes) {
		return "", fmt.Errorf("processor version: %w", ErrInvalidVersion)
	}
	return ProcessorVersion(raw), nil
}

// Validate checks whether the ProcessorVersion is valid and non-zero.
func (v ProcessorVersion) Validate() error {
	_, err := ParseProcessorVersion(string(v))
	return err
}

// IsZero reports whether the ProcessorVersion is the zero value.
func (v ProcessorVersion) IsZero() bool { return v == "" }

// String returns the canonical string representation.
func (v ProcessorVersion) String() string { return string(v) }

// ProcessorKey is the immutable exact-match registry key (ProcessorID, ProcessorVersion).
type ProcessorKey struct {
	id      ProcessorID
	version ProcessorVersion
}

// NewProcessorKey validates and constructs an immutable ProcessorKey.
func NewProcessorKey(id ProcessorID, version ProcessorVersion) (ProcessorKey, error) {
	if err := id.Validate(); err != nil {
		return ProcessorKey{}, fmt.Errorf("processor key: %w", err)
	}
	if err := version.Validate(); err != nil {
		return ProcessorKey{}, fmt.Errorf("processor key: %w", err)
	}
	return ProcessorKey{id: id, version: version}, nil
}

// ID returns the processor identifier.
func (k ProcessorKey) ID() ProcessorID { return k.id }

// Version returns the exact processor version.
func (k ProcessorKey) Version() ProcessorVersion { return k.version }

// Validate checks whether both key components are valid and non-zero.
func (k ProcessorKey) Validate() error {
	_, err := NewProcessorKey(k.id, k.version)
	return err
}

// IsZero reports whether the ProcessorKey is the zero value.
func (k ProcessorKey) IsZero() bool { return k.id.IsZero() && k.version.IsZero() }

// String returns a human-readable "id@version" representation.
func (k ProcessorKey) String() string { return string(k.id) + "@" + string(k.version) }

// PipelineRef is an immutable reference to a pinned pipeline revision and its processor key.
type PipelineRef struct {
	id        PipelineID
	revision  PipelineRevision
	processor ProcessorKey
}

// NewPipelineRef validates and constructs an immutable PipelineRef.
func NewPipelineRef(id PipelineID, revision PipelineRevision, processor ProcessorKey) (PipelineRef, error) {
	if err := id.Validate(); err != nil {
		return PipelineRef{}, fmt.Errorf("pipeline ref: %w: %w", ErrInvalidReference, err)
	}
	if err := revision.Validate(); err != nil {
		return PipelineRef{}, fmt.Errorf("pipeline ref: %w: %w", ErrInvalidReference, err)
	}
	if err := processor.Validate(); err != nil {
		return PipelineRef{}, fmt.Errorf("pipeline ref: %w: %w", ErrInvalidReference, err)
	}
	return PipelineRef{
		id:        id,
		revision:  revision,
		processor: processor,
	}, nil
}

// ID returns the pipeline identifier.
func (r PipelineRef) ID() PipelineID { return r.id }

// Revision returns the pinned pipeline revision.
func (r PipelineRef) Revision() PipelineRevision { return r.revision }

// Processor returns the pinned processor key.
func (r PipelineRef) Processor() ProcessorKey { return r.processor }

// Validate checks whether the PipelineRef is valid and complete.
func (r PipelineRef) Validate() error {
	_, err := NewPipelineRef(r.id, r.revision, r.processor)
	return err
}

// IsZero reports whether the PipelineRef is the zero value.
func (r PipelineRef) IsZero() bool {
	return r.id.IsZero() && r.revision.IsZero() && r.processor.IsZero()
}

// String returns a human-readable representation of the pinned pipeline reference.
func (r PipelineRef) String() string {
	return fmt.Sprintf("%s@%s(%s)", r.id, r.revision, r.processor)
}
