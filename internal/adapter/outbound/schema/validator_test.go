package schema_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/application"
)

func loadApprovedSchema(t *testing.T, name string) []byte {
	t.Helper()
	p := filepath.Join("..", "..", "..", "..", "schemas", name)
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return raw
}

func TestReferenceInputAndOutputSchemas(t *testing.T) {
	v, err := schema.NewValidator(map[string][]byte{
		"input-v1":  loadApprovedSchema(t, "input-v1.schema.json"),
		"output-v1": loadApprovedSchema(t, "output-v1.schema.json"),
	})
	if err != nil {
		t.Fatalf("NewValidator: %v", err)
	}

	// Valid transform input with large integer (>2^53), decimals, exponents, and additional business fields.
	validInputs := []string{
		`{"entity_id":"demo-01","value":92.5}`,
		`{"entity_id":"demo-01","value":9007199254740993,"extra":{"nested":[1,2.5e-4]}}`,
		`{"entity_id":"demo-01","value":-1.234567890123456789e12}`,
	}
	for _, raw := range validInputs {
		if err := v.ValidatePayload(context.Background(), "input-v1", json.RawMessage(raw)); err != nil {
			t.Fatalf("ValidatePayload(%s) unexpected error: %v", raw, err)
		}
	}

	// Valid transform output.
	if err := v.ValidatePayload(context.Background(), "output-v1", json.RawMessage(`{"entity_id":"demo-01","processed_value":9007199254740993}`)); err != nil {
		t.Fatalf("ValidatePayload(output-v1) unexpected error: %v", err)
	}

	// Invalid inputs must return ErrSchemaViolation and NEVER leak raw payload values in errors.
	secretVal := "SENSITIVE_SECRET_VALUE_987654"
	invalidInputs := []struct {
		name string
		raw  string
	}{
		{"missing_value", `{"entity_id":"demo-01"}`},
		{"missing_entity_id", `{"value":92.5}`},
		{"empty_entity_id", `{"entity_id":"","value":92.5}`},
		{"non_numeric_value", `{"entity_id":"demo-01","value":"` + secretVal + `"}`},
		{"preexisting_processed_value", `{"entity_id":"demo-01","value":1,"processed_value":2}`},
	}
	for _, tc := range invalidInputs {
		t.Run(tc.name, func(t *testing.T) {
			err := v.ValidatePayload(context.Background(), "input-v1", json.RawMessage(tc.raw))
			if !errors.Is(err, application.ErrSchemaViolation) {
				t.Fatalf("%s: err = %v, want ErrSchemaViolation", tc.name, err)
			}
			if strings.Contains(err.Error(), secretVal) {
				t.Fatalf("validation error leaked submitted payload value: %s", err.Error())
			}
			var sve *application.SchemaValidationError
			if !errors.As(err, &sve) {
				t.Fatalf("expected *SchemaValidationError, got %T", err)
			}
		})
	}
}

func TestExactNumericFidelityAboveSafeInteger(t *testing.T) {
	// Schema requiring const 9007199254740993: float64 rounding would turn 9007199254740993
	// into 9007199254740992 and falsely accept 9007199254740992!
	exactSchema := []byte(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"type": "object",
		"required": ["n"],
		"properties": {
			"n": { "const": 9007199254740993 }
		}
	}`)
	v, err := schema.NewValidator(map[string][]byte{"exact-int": exactSchema})
	if err != nil {
		t.Fatalf("NewValidator: %v", err)
	}

	if err := v.ValidatePayload(context.Background(), "exact-int", json.RawMessage(`{"n":9007199254740993}`)); err != nil {
		t.Fatalf("exact 9007199254740993 rejected: %v", err)
	}
	if err := v.ValidatePayload(context.Background(), "exact-int", json.RawMessage(`{"n":9007199254740992}`)); !errors.Is(err, application.ErrSchemaViolation) {
		t.Fatalf("9007199254740992 was not distinguished from 9007199254740993: err=%v", err)
	}
}

func TestLocalRefAllowedAndRemoteRefRejected(t *testing.T) {
	// Local trusted $defs and registered urn:eventworks:schema:<id> ref succeed.
	common := []byte(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"$defs": {
			"entityId": { "type": "string", "minLength": 1, "maxLength": 64 }
		}
	}`)
	mainSchema := []byte(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"type": "object",
		"required": ["entity_id"],
		"properties": {
			"entity_id": { "$ref": "urn:eventworks:schema:common#/$defs/entityId" }
		}
	}`)
	v, err := schema.NewValidator(map[string][]byte{
		"common": common,
		"main":   mainSchema,
	})
	if err != nil {
		t.Fatalf("local registered ref failed: %v", err)
	}
	if err := v.ValidatePayload(context.Background(), "main", json.RawMessage(`{"entity_id":"ok-1"}`)); err != nil {
		t.Fatalf("local ref validation failed: %v", err)
	}

	// Remote HTTP/HTTPS and file:// $ref MUST fail closed at compile time without network/FS access.
	forbiddenRefs := []struct {
		name string
		raw  string
	}{
		{"https_ref", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"https://evil.example/schema.json"}`},
		{"http_ref", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"http://127.0.0.1:9999/schema.json"}`},
		{"file_ref", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"file:///etc/passwd"}`},
		{"unregistered_local_ref", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"urn:eventworks:schema:does-not-exist"}`},
		{"invalid_schema_type", `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"not-a-json-type"}`},
	}
	for _, tc := range forbiddenRefs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := schema.NewValidator(map[string][]byte{"bad": []byte(tc.raw)}); !errors.Is(err, application.ErrInvalidConfig) {
				t.Fatalf("%s: err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}
}
