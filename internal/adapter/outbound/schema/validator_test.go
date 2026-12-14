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

	validInputs := []string{
		`{"entity_id":"demo-01","value":92.5}`,
		`{"entity_id":"demo-01","value":9007199254740993,"extra":{"nested":[1,2.5e-4]}}`,
		`{"entity_id":"demo-01","value":-1.234567890123456789e12}`,
		`{"entity_id":"demo-01","value":1e308}`,
	}
	for _, raw := range validInputs {
		if err := v.ValidatePayload(context.Background(), "input-v1", json.RawMessage(raw)); err != nil {
			t.Fatalf("ValidatePayload(%s) unexpected error: %v", raw, err)
		}
	}

	if err := v.ValidatePayload(context.Background(), "output-v1", json.RawMessage(`{"entity_id":"demo-01","processed_value":9007199254740993}`)); err != nil {
		t.Fatalf("ValidatePayload(output-v1) unexpected error: %v", err)
	}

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

func TestExactNumericFidelityAndDecimals(t *testing.T) {
	exactSchema := []byte(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"type": "object",
		"required": ["n"],
		"properties": {
			"n": { "const": 9007199254740993 },
			"dec": { "type": "number", "multipleOf": 0.01, "minimum": -1e20, "maximum": 1e20 }
		}
	}`)
	v, err := schema.NewValidator(map[string][]byte{"exact-int": exactSchema})
	if err != nil {
		t.Fatalf("NewValidator: %v", err)
	}

	if err := v.ValidatePayload(context.Background(), "exact-int", json.RawMessage(`{"n":9007199254740993,"dec":12.34}`)); err != nil {
		t.Fatalf("exact 9007199254740993 + decimal rejected: %v", err)
	}
	if err := v.ValidatePayload(context.Background(), "exact-int", json.RawMessage(`{"n":9007199254740992}`)); !errors.Is(err, application.ErrSchemaViolation) {
		t.Fatalf("9007199254740992 was not distinguished from 9007199254740993: err=%v", err)
	}
	if err := v.ValidatePayload(context.Background(), "exact-int", json.RawMessage(`{"n":9007199254740993,"dec":12.345}`)); !errors.Is(err, application.ErrSchemaViolation) {
		t.Fatalf("non-multipleOf 0.01 decimal unexpectedly accepted: err=%v", err)
	}
}

func TestLocalIndirectDynamicRefsAndPolicyRejections(t *testing.T) {
	// Direct, indirect chained, and local $dynamicRef / $dynamicAnchor resolution.
	leaf := []byte(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"$defs": {
			"idStr": { "type": "string", "minLength": 1, "maxLength": 64 }
		}
	}`)
	mid := []byte(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"$defs": {
			"entity": { "$ref": "urn:eventworks:schema:leaf#/$defs/idStr" }
		}
	}`)
	dynBase := []byte(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"$defs": {
			"item": { "$dynamicAnchor": "item", "type": "string" }
		},
		"type": "object",
		"required": ["entity_id", "tag"],
		"properties": {
			"entity_id": { "$ref": "urn:eventworks:schema:mid#/$defs/entity" },
			"tag": { "$dynamicRef": "#item" }
		}
	}`)
	v, err := schema.NewValidator(map[string][]byte{
		"leaf":    leaf,
		"mid":     mid,
		"dynbase": dynBase,
	})
	if err != nil {
		t.Fatalf("local/indirect/dynamic ref compile failed: %v", err)
	}
	if err := v.ValidatePayload(context.Background(), "dynbase", json.RawMessage(`{"entity_id":"ok-1","tag":"alpha"}`)); err != nil {
		t.Fatalf("local/indirect/dynamic ref valid payload failed: %v", err)
	}
	if err := v.ValidatePayload(context.Background(), "dynbase", json.RawMessage(`{"entity_id":"ok-1","tag":123}`)); !errors.Is(err, application.ErrSchemaViolation) {
		t.Fatalf("dynamic ref violation err = %v, want ErrSchemaViolation", err)
	}

	// External refs, external dynamicRef, unsupported dialects, non-local $id, and invalid schemas MUST fail closed.
	forbiddenSchemas := []struct {
		name string
		raw  string
	}{
		{"https_ref", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"https://evil.example/schema.json"}`},
		{"http_ref", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"http://127.0.0.1:9999/schema.json"}`},
		{"file_ref", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"file:///etc/passwd"}`},
		{"external_dynamic_ref", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$dynamicRef":"https://evil.example/dyn#meta"}`},
		{"unregistered_local_ref", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":"urn:eventworks:schema:does-not-exist"}`},
		{"unsupported_draft07_dialect", `{"$schema":"http://json-schema.org/draft-07/schema#","type":"object"}`},
		{"unsupported_draft04_dialect", `{"$schema":"http://json-schema.org/draft-04/schema#","type":"object"}`},
		{"unsupported_custom_dialect", `{"$schema":"https://custom.example/dialect","type":"object"}`},
		{"non_local_id_rejected", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$id":"https://evil.example/base.json","type":"object"}`},
		{"f10_embedded_draft07_dialect_rejected", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$defs":{"sub":{"$id":"urn:eventworks:schema:sub7","$schema":"http://json-schema.org/draft-07/schema#","type":"string"}},"type":"object","properties":{"a":{"$ref":"urn:eventworks:schema:sub7"}}}`},
		{"f10_embedded_non_local_id_in_defs_rejected", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$defs":{"sub":{"$id":"https://evil.example/sub.json","type":"string"}},"type":"object","properties":{"a":{"$ref":"https://evil.example/sub.json"}}}`},
		{"f10_embedded_non_local_id_in_property_subschema_rejected", `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"a":{"$id":"https://evil.example/prop.json","type":"string"}}}`},
		{"f10_embedded_draft04_in_allOf_rejected", `{"$schema":"https://json-schema.org/draft/2020-12/schema","allOf":[{"$schema":"http://json-schema.org/draft-04/schema#","type":"object"}]}`},
		{"r02_pointer_ref_to_unvisited_custom_key_draft07_rejected", `{"$schema":"https://json-schema.org/draft/2020-12/schema","x-hidden":{"sub":{"$schema":"http://json-schema.org/draft-07/schema#","type":"string"}},"type":"object","properties":{"a":{"$ref":"#/x-hidden/sub"}}}`},
		{"r02_pointer_ref_to_unvisited_custom_key_non_local_id_rejected", `{"$schema":"https://json-schema.org/draft/2020-12/schema","x-hidden":{"sub":{"$id":"https://evil.example/hidden.json","type":"string"}},"type":"object","properties":{"a":{"$ref":"#/x-hidden/sub"}}}`},
		{"r02_indirect_pointer_ref_chain_to_hidden_draft07_rejected", `{"$schema":"https://json-schema.org/draft/2020-12/schema","x-a":{"step1":{"$ref":"#/x-b/step2"}},"x-b":{"step2":{"$schema":"http://json-schema.org/draft-07/schema#","type":"number"}},"type":"object","properties":{"v":{"$ref":"#/x-a/step1"}}}`},
		{"r02_dynamic_anchor_in_hidden_key_non_local_id_rejected", `{"$schema":"https://json-schema.org/draft/2020-12/schema","x-hidden":{"sub":{"$dynamicAnchor":"dynHidden","$id":"https://evil.example/dyn.json","type":"string"}},"type":"object","properties":{"a":{"$dynamicRef":"#dynHidden"}}}`},
		{"invalid_schema_type", `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"not-a-json-type"}`},
	}
	for _, tc := range forbiddenSchemas {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := schema.NewValidator(map[string][]byte{"bad": []byte(tc.raw)}); !errors.Is(err, application.ErrInvalidConfig) {
				t.Fatalf("%s: err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}

	// F10 positive: embedded resource using approved Draft 2020-12 & local urn:eventworks:schema: $id
	// AND ordinary business-data properties literally named "$schema" and "$id" MUST be accepted!
	t.Run("f10_embedded_draft2020_and_business_props_named_dollar_schema_or_id", func(t *testing.T) {
		doc := []byte(`{
			"$schema": "https://json-schema.org/draft/2020-12/schema",
			"$defs": {
				"embeddedLocal": {
					"$id": "urn:eventworks:schema:embedded-v1",
					"$schema": "https://json-schema.org/draft/2020-12/schema",
					"type": "string",
					"minLength": 1
				}
			},
			"type": "object",
			"required": ["$schema", "$id", "ref_val"],
			"properties": {
				"$schema": { "type": "string" },
				"$id": { "type": "string" },
				"ref_val": { "$ref": "urn:eventworks:schema:embedded-v1" },
				"meta": { "const": { "$schema": "http://not-a-schema-keyword", "$id": "https://business-data.example" } }
			}
		}`)
		val, err := schema.NewValidator(map[string][]byte{"biz": doc})
		if err != nil {
			t.Fatalf("valid embedded Draft 2020-12 + business $schema/$id props failed: %v", err)
		}
		payload := json.RawMessage(`{"$schema":"user-value","$id":"user-id","ref_val":"hello","meta":{"$schema":"http://not-a-schema-keyword","$id":"https://business-data.example"}}`)
		if err := val.ValidatePayload(context.Background(), "biz", payload); err != nil {
			t.Fatalf("business payload with $schema/$id fields failed: %v", err)
		}
	})

	// R02 positive & cross-document pointer tests:
	t.Run("r02_valid_pointer_ref_under_custom_key_and_cyclic_ref", func(t *testing.T) {
		doc := []byte(`{
			"$schema": "https://json-schema.org/draft/2020-12/schema",
			"x-custom": {
				"node": {
					"$schema": "https://json-schema.org/draft/2020-12/schema",
					"type": "object",
					"properties": {
						"name": { "type": "string" },
						"next": { "$ref": "#/x-custom/node" }
					},
					"required": ["name"]
				}
			},
			"$ref": "#/x-custom/node"
		}`)
		val, err := schema.NewValidator(map[string][]byte{"tree": doc})
		if err != nil {
			t.Fatalf("valid Draft 2020-12 pointer ref + cyclic ref failed: %v", err)
		}
		if err := val.ValidatePayload(context.Background(), "tree", json.RawMessage(`{"name":"root","next":{"name":"child"}}`)); err != nil {
			t.Fatalf("valid cyclic tree payload failed: %v", err)
		}
	})

	t.Run("r02_cross_document_pointer_ref_to_hidden_draft07_rejected", func(t *testing.T) {
		docs := map[string][]byte{
			"lib": []byte(`{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"x-hidden": {
					"sub": {
						"$schema": "http://json-schema.org/draft-07/schema#",
						"type": "string"
					}
				},
				"type": "object"
			}`),
			"main": []byte(`{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"type": "object",
				"properties": {
					"v": { "$ref": "urn:eventworks:schema:lib#/x-hidden/sub" }
				}
			}`),
		}
		if _, err := schema.NewValidator(docs); !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("cross-doc pointer ref to hidden Draft-07 err = %v, want ErrInvalidConfig", err)
		}
	})

	// F08 negative & positive JSON Pointer / URI fragment / embedded $id base URI tests.
	f08Negative := []struct {
		name string
		raw  string
	}{
		{
			name: "f08_slash_pointer_empty_key_draft07_rejected",
			raw: `{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"": {
					"$schema": "http://json-schema.org/draft-07/schema#",
					"type": "string"
				},
				"type": "object",
				"properties": { "v": { "$ref": "#/" } }
			}`,
		},
		{
			name: "f08_percent_encoded_slash_fragment_hidden_draft07_rejected",
			raw: `{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"x hidden": {
					"sub": {
						"$schema": "http://json-schema.org/draft-07/schema#",
						"type": "string"
					}
				},
				"type": "object",
				"properties": { "v": { "$ref": "#%2Fx%20hidden%2Fsub" } }
			}`,
		},
		{
			name: "f08_embedded_id_pointer_ref_to_hidden_draft07_rejected",
			raw: `{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"$defs": {
					"emb": {
						"$id": "urn:eventworks:schema:emb-v1",
						"$schema": "https://json-schema.org/draft/2020-12/schema",
						"x-hidden": {
							"bad": {
								"$schema": "http://json-schema.org/draft-07/schema#",
								"type": "string"
							}
						},
						"type": "object",
						"properties": { "v": { "$ref": "#/x-hidden/bad" } }
					}
				},
				"type": "object",
				"properties": { "e": { "$ref": "urn:eventworks:schema:emb-v1" } }
			}`,
		},
		{
			name: "f08_embedded_id_cross_ref_hidden_non_local_id_rejected",
			raw: `{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"$defs": {
					"emb": {
						"$id": "urn:eventworks:schema:emb-v2",
						"$schema": "https://json-schema.org/draft/2020-12/schema",
						"x-hidden": {
							"bad": {
								"$id": "https://evil.example/emb.json",
								"type": "string"
							}
						},
						"type": "object"
					}
				},
				"type": "object",
				"properties": { "e": { "$ref": "urn:eventworks:schema:emb-v2#/x-hidden/bad" } }
			}`,
		},
		{
			name: "f08_unresolvable_pointer_fails_closed",
			raw: `{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"type": "object",
				"properties": { "v": { "$ref": "#/does/not/exist" } }
			}`,
		},
	}
	for _, tc := range f08Negative {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := schema.NewValidator(map[string][]byte{"bad": []byte(tc.raw)}); !errors.Is(err, application.ErrInvalidConfig) {
				t.Fatalf("%s: err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}

	t.Run("f08_valid_slash_pointer_percent_encoded_and_embedded_id_relative_ref", func(t *testing.T) {
		doc := []byte(`{
			"$schema": "https://json-schema.org/draft/2020-12/schema",
			"": {
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"type": "string",
				"minLength": 1
			},
			"$defs": {
				"emb": {
					"$id": "urn:eventworks:schema:emb-ok",
					"$schema": "https://json-schema.org/draft/2020-12/schema",
					"x local": {
						"num": { "type": "number" }
					},
					"type": "object",
					"required": ["n"],
					"properties": { "n": { "$ref": "#/x%20local/num" } }
				}
			},
			"type": "object",
			"required": ["empty_key_ref", "emb_ref"],
			"properties": {
				"empty_key_ref": { "$ref": "#/" },
				"emb_ref": { "$ref": "urn:eventworks:schema:emb-ok" }
			}
		}`)
		val, err := schema.NewValidator(map[string][]byte{"ok": doc})
		if err != nil {
			t.Fatalf("valid F08 schema failed: %v", err)
		}
		if err := val.ValidatePayload(context.Background(), "ok", json.RawMessage(`{"empty_key_ref":"abc","emb_ref":{"n":42}}`)); err != nil {
			t.Fatalf("valid F08 payload failed: %v", err)
		}
	})
}

type cancelAfterPollsCtx struct {
	context.Context
	limit int
	polls int
}

func (c *cancelAfterPollsCtx) Err() error {
	c.polls++
	if c.polls >= c.limit {
		return context.Canceled
	}
	return nil
}

func TestSchemaResourceBoundsAndCancellationCheckpoints(t *testing.T) {
	opts := schema.ValidatorOptions{
		MaxSchemaResources: 1,
		MaxSchemaBytes:     512,
		MaxSchemaDepth:     8,
		MaxPayloadBytes:    128,
		MaxPayloadDepth:    4,
	}

	// Too many schema resources rejected.
	if _, err := schema.NewValidatorWithOptions(map[string][]byte{
		"s1": []byte(`{"type":"object"}`),
		"s2": []byte(`{"type":"object"}`),
	}, opts); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("exceeding MaxSchemaResources err = %v, want ErrInvalidConfig", err)
	}

	// Oversized schema document rejected.
	bigSchema := []byte(`{"type":"object","description":"` + strings.Repeat("x", 600) + `"}`)
	if _, err := schema.NewValidatorWithOptions(map[string][]byte{"big": bigSchema}, opts); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("exceeding MaxSchemaBytes err = %v, want ErrInvalidConfig", err)
	}

	// Direct adapter call enforces MaxPayloadBytes and MaxPayloadDepth.
	v, err := schema.NewValidatorWithOptions(map[string][]byte{
		"obj": []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object"}`),
	}, opts)
	if err != nil {
		t.Fatalf("NewValidatorWithOptions: %v", err)
	}

	overPayload := []byte(`{"a":"` + strings.Repeat("z", 130) + `"}`)
	if err := v.ValidatePayload(context.Background(), "obj", overPayload); !errors.Is(err, application.ErrPayloadTooLarge) {
		t.Fatalf("direct oversized payload err = %v, want ErrPayloadTooLarge", err)
	}

	deepPayload := []byte(`{"a":{"b":{"c":{"d":{"e":1}}}}}`) // depth 5 > MaxPayloadDepth 4
	if err := v.ValidatePayload(context.Background(), "obj", deepPayload); !errors.Is(err, application.ErrInvalidInput) {
		t.Fatalf("direct deep payload err = %v, want ErrInvalidInput", err)
	}

	// Pre-canceled and post-validation cooperative cancellation checkpoints.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := v.ValidatePayload(canceledCtx, "obj", []byte(`{"a":1}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled ValidatePayload err = %v, want context.Canceled", err)
	}

	// Deterministic post-validation cancellation checkpoint.
	postCtx := &cancelAfterPollsCtx{Context: context.Background(), limit: 5}
	if err := v.ValidatePayload(postCtx, "obj", []byte(`{"a":1}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("post-validation cancel checkpoint err = %v, want context.Canceled (polls=%d)", err, postCtx.polls)
	}
}
