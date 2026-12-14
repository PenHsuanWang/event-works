package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"unicode/utf8"
)

const maxConfigJSONDepth = 32

// validateStrictConfigJSON verifies UTF-8 validity, RFC 8259 syntax (via
// json.Valid without stripping illegal whitespace), single root JSON object,
// bounded nesting depth, and recursive duplicate-key rejection.
func validateStrictConfigJSON(raw []byte) error {
	if len(raw) == 0 {
		return fmt.Errorf("config JSON is empty")
	}
	if !utf8.Valid(raw) {
		return fmt.Errorf("config JSON contains invalid UTF-8")
	}
	if !json.Valid(raw) {
		return fmt.Errorf("config JSON is syntactically invalid")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("config JSON root: %w", err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return fmt.Errorf("config JSON root must be an object")
	}
	if err := walkStrictJSONObject(dec, 1); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("config JSON has trailing tokens")
	}
	return nil
}

func walkStrictJSONObject(dec *json.Decoder, depth int) error {
	if depth > maxConfigJSONDepth {
		return fmt.Errorf("config JSON exceeds max nesting depth %d", maxConfigJSONDepth)
	}
	seen := make(map[string]struct{})
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("config JSON object key: %w", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return fmt.Errorf("config JSON expected string key")
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("config JSON contains duplicate key %q", key)
		}
		seen[key] = struct{}{}
		if err := walkStrictJSONValue(dec, depth); err != nil {
			return err
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("config JSON object close: %w", err)
	}
	if d, ok := endTok.(json.Delim); !ok || d != '}' {
		return fmt.Errorf("config JSON expected '}'")
	}
	return nil
}

func walkStrictJSONArray(dec *json.Decoder, depth int) error {
	if depth > maxConfigJSONDepth {
		return fmt.Errorf("config JSON exceeds max nesting depth %d", maxConfigJSONDepth)
	}
	for dec.More() {
		if err := walkStrictJSONValue(dec, depth); err != nil {
			return err
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("config JSON array close: %w", err)
	}
	if d, ok := endTok.(json.Delim); !ok || d != ']' {
		return fmt.Errorf("config JSON expected ']'")
	}
	return nil
}

func walkStrictJSONValue(dec *json.Decoder, depth int) error {
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("config JSON value: %w", err)
	}
	if d, ok := tok.(json.Delim); ok {
		switch d {
		case '{':
			return walkStrictJSONObject(dec, depth+1)
		case '[':
			return walkStrictJSONArray(dec, depth+1)
		default:
			return fmt.Errorf("config JSON unexpected delimiter %q", d)
		}
	}
	return nil
}

// decodeStrictObjectMap parses a JSON object into exact case-sensitive keys
// and rejects any key absent from allowed (blocking unknown fields and case-variant aliases).
func decodeStrictObjectMap(raw []byte, section string, allowed map[string]struct{}) (map[string]json.RawMessage, error) {
	trimmed := bytes.TrimLeft(raw, " \t\r\n")
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("%s must be a JSON object", section)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", section, err)
	}
	for k := range m {
		if _, ok := allowed[k]; !ok {
			return nil, fmt.Errorf("%s contains unknown or disallowed field %q", section, k)
		}
	}
	return m, nil
}

func keySet(keys ...string) map[string]struct{} {
	out := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		out[k] = struct{}{}
	}
	return out
}

func decodeStringField(m map[string]json.RawMessage, key string) (string, bool, error) {
	raw, ok := m[key]
	if !ok {
		return "", false, nil
	}
	var v string
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", true, fmt.Errorf("field %q must be a string", key)
	}
	return v, true, nil
}

func decodeBoolField(m map[string]json.RawMessage, key string) (bool, bool, error) {
	raw, ok := m[key]
	if !ok {
		return false, false, nil
	}
	var v bool
	if err := json.Unmarshal(raw, &v); err != nil {
		return false, true, fmt.Errorf("field %q must be a boolean", key)
	}
	return v, true, nil
}

func decodeInt64Field(m map[string]json.RawMessage, key string) (int64, bool, error) {
	raw, ok := m[key]
	if !ok {
		return 0, false, nil
	}
	var v int64
	if err := json.Unmarshal(raw, &v); err != nil {
		return 0, true, fmt.Errorf("field %q must be an integer", key)
	}
	return v, true, nil
}

func decodeStringSliceField(m map[string]json.RawMessage, key string) ([]string, bool, error) {
	raw, ok := m[key]
	if !ok {
		return nil, false, nil
	}
	var v []string
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, true, fmt.Errorf("field %q must be a string array", key)
	}
	return v, true, nil
}

func decodeStringMapField(m map[string]json.RawMessage, key string) (map[string]string, bool, error) {
	raw, ok := m[key]
	if !ok {
		return nil, false, nil
	}
	var v map[string]string
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, true, fmt.Errorf("field %q must be a string map", key)
	}
	return v, true, nil
}
