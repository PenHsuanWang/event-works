// Package schema implements EventWorks' local-only JSON Schema Draft 2020-12
// validation adapter, confining github.com/santhosh-tekuri/jsonschema/v6 inside
// this owning outbound adapter boundary.
package schema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const (
	localSchemaPrefix   = "urn:eventworks:schema:"
	maxSanitizedPtrs    = 8
	maxSanitizedPtrLen  = 128
	maxSanitizedSummary = 256
)

// rejectAllURLLoader unconditionally blocks all external network, filesystem,
// or unregistered URI lookups during schema compilation so attacker-controlled
// or unapproved $ref/$dynamicRef targets can never be fetched.
type rejectAllURLLoader struct{}

func (rejectAllURLLoader) Load(url string) (any, error) {
	return nil, fmt.Errorf("external or unregistered schema reference %q is forbidden", url)
}

// Validator is an immutable, concurrency-safe implementation of application.SchemaValidator
// compiled solely from trusted locally registered Draft 2020-12 schema documents.
type Validator struct {
	schemas map[string]*jsonschema.Schema
}

// NewValidator compiles the given named schema definitions into an immutable Validator.
// Every resource is validated as strict UTF-8 JSON before compilation, and all external
// $ref / $dynamicRef fetches are disabled. Additional local supporting resources may be
// referenced via "urn:eventworks:schema:<id>" if included in definitions.
func NewValidator(definitions map[string][]byte) (*Validator, error) {
	if len(definitions) == 0 {
		return nil, fmt.Errorf("schema definitions must not be empty: %w", application.ErrInvalidConfig)
	}

	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.UseLoader(rejectAllURLLoader{})

	ids := make([]string, 0, len(definitions))
	for id := range definitions {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	for _, id := range ids {
		if !isValidSchemaID(id) {
			return nil, fmt.Errorf("invalid schema id %q: %w", id, application.ErrInvalidConfig)
		}
		raw := definitions[id]
		if err := application.ValidateJSONObject(context.Background(), raw); err != nil {
			return nil, fmt.Errorf("schema %q invalid JSON object: %w", id, application.ErrInvalidConfig)
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("schema %q decode failed: %w", id, application.ErrInvalidConfig)
		}
		uri := localSchemaPrefix + id
		if err := compiler.AddResource(uri, doc); err != nil {
			return nil, fmt.Errorf("schema %q resource registration failed: %w", id, application.ErrInvalidConfig)
		}
	}

	compiled := make(map[string]*jsonschema.Schema, len(ids))
	for _, id := range ids {
		s, err := compiler.Compile(localSchemaPrefix + id)
		if err != nil {
			return nil, fmt.Errorf("schema %q compile failed: %w", id, application.ErrInvalidConfig)
		}
		compiled[id] = s
	}

	return &Validator{schemas: compiled}, nil
}

// ValidatePayload validates a JSON object payload against the compiled local schema
// identified by schemaID. Numeric precision is preserved via json.Number decoding,
// and validation errors report only bounded safe JSON pointers (never raw payload values).
func (v *Validator) ValidatePayload(ctx context.Context, schemaID string, payload json.RawMessage) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if v == nil {
		return fmt.Errorf("nil schema validator: %w", application.ErrInvalidConfig)
	}
	compiled, ok := v.schemas[schemaID]
	if !ok {
		return fmt.Errorf("unknown schema %q: %w", schemaID, application.ErrInvalidConfig)
	}
	if err := application.ValidateJSONObject(ctx, payload); err != nil {
		return err
	}

	// jsonschema.UnmarshalJSON uses json.Decoder.UseNumber internally, preserving
	// exact JSON numeric fidelity (e.g., 9007199254740993) without float64 rounding.
	instance, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("decode payload for schema validation: %w", application.ErrInvalidInput)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}

	if err := compiled.Validate(instance); err != nil {
		return sanitizeValidationError(schemaID, err)
	}
	return nil
}

func sanitizeValidationError(schemaID string, err error) error {
	var ve *jsonschema.ValidationError
	if !errors.As(err, &ve) {
		return &application.SchemaValidationError{
			SchemaID: schemaID,
			Summary:  "payload failed schema validation",
		}
	}

	pointers := collectSafePointers(ve)
	summary := "payload does not satisfy configured schema"
	if len(summary) > maxSanitizedSummary {
		summary = summary[:maxSanitizedSummary]
	}
	return &application.SchemaValidationError{
		SchemaID: schemaID,
		Pointers: pointers,
		Summary:  summary,
	}
}

func collectSafePointers(root *jsonschema.ValidationError) []string {
	var ptrs []string
	seen := make(map[string]struct{})
	var walk func(e *jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		if e == nil || len(ptrs) >= maxSanitizedPtrs {
			return
		}
		if len(e.Causes) == 0 {
			ptr := formatJSONPointer(e.InstanceLocation)
			if _, dup := seen[ptr]; !dup {
				seen[ptr] = struct{}{}
				ptrs = append(ptrs, ptr)
			}
			return
		}
		for _, child := range e.Causes {
			walk(child)
			if len(ptrs) >= maxSanitizedPtrs {
				return
			}
		}
	}
	walk(root)
	slices.Sort(ptrs)
	return ptrs
}

func formatJSONPointer(loc []string) string {
	if len(loc) == 0 {
		return "/"
	}
	var b strings.Builder
	for _, seg := range loc {
		b.WriteByte('/')
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			if c == '~' {
				b.WriteString("~0")
			} else if c == '/' {
				b.WriteString("~1")
			} else if c >= 0x20 && c <= 0x7e {
				b.WriteByte(c)
			} else {
				b.WriteByte('?')
			}
		}
	}
	out := b.String()
	if len(out) > maxSanitizedPtrLen {
		return out[:maxSanitizedPtrLen]
	}
	return out
}

func isValidSchemaID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		isAllowed := c == '.' || c == '_' || c == '-'
		if !isAlpha && !isDigit && !isAllowed {
			return false
		}
	}
	return true
}
