package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"time"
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

func trimJSONWS(raw []byte) []byte {
	return bytes.Trim(raw, " \t\r\n")
}

// decodeStrictObjectMap parses a JSON object (explicitly rejecting null and non-objects)
// into exact case-sensitive keys and rejects any key absent from allowed.
func decodeStrictObjectMap(raw []byte, section string, allowed map[string]struct{}) (map[string]json.RawMessage, error) {
	trimmed := trimJSONWS(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("%s must be a JSON object (null and non-object values are rejected)", section)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &m); err != nil {
		return nil, fmt.Errorf("%s: %w", section, err)
	}
	for k := range m {
		if _, ok := allowed[k]; !ok {
			return nil, fmt.Errorf("%s contains unknown or disallowed field %q", section, k)
		}
	}
	return m, nil
}

func decodeStrictArrayRaw(raw []byte, section string) ([]json.RawMessage, error) {
	trimmed := trimJSONWS(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, fmt.Errorf("%s must be a JSON array (null and non-array values are rejected)", section)
	}
	var items []json.RawMessage
	if err := json.Unmarshal(trimmed, &items); err != nil {
		return nil, fmt.Errorf("%s must be a JSON array: %w", section, err)
	}
	return items, nil
}

func keySet(keys ...string) map[string]struct{} {
	out := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		out[k] = struct{}{}
	}
	return out
}

// decodeStringField enforces an exact JSON string scalar (rejecting null and non-strings).
func decodeStringField(m map[string]json.RawMessage, key string) (string, bool, error) {
	raw, ok := m[key]
	if !ok {
		return "", false, nil
	}
	trimmed := trimJSONWS(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", true, fmt.Errorf("field %q must be a non-null string", key)
	}
	var v string
	if err := json.Unmarshal(trimmed, &v); err != nil {
		return "", true, fmt.Errorf("field %q must be a string", key)
	}
	return v, true, nil
}

// decodeBoolField enforces an exact JSON boolean scalar (rejecting null and non-booleans).
func decodeBoolField(m map[string]json.RawMessage, key string) (bool, bool, error) {
	raw, ok := m[key]
	if !ok {
		return false, false, nil
	}
	trimmed := trimJSONWS(raw)
	if bytes.Equal(trimmed, []byte("true")) {
		return true, true, nil
	}
	if bytes.Equal(trimmed, []byte("false")) {
		return false, true, nil
	}
	return false, true, fmt.Errorf("field %q must be a non-null boolean", key)
}

// decodeInt64Field enforces an exact base-10 signed 64-bit JSON integer scalar
// (rejecting null, floats, scientific notation, strings, and int64 overflow).
func decodeInt64Field(m map[string]json.RawMessage, key string) (int64, bool, error) {
	raw, ok := m[key]
	if !ok {
		return 0, false, nil
	}
	trimmed := trimJSONWS(raw)
	if len(trimmed) == 0 {
		return 0, true, fmt.Errorf("field %q must be a non-null integer", key)
	}
	first := trimmed[0]
	if first != '-' && (first < '0' || first > '9') {
		return 0, true, fmt.Errorf("field %q must be a non-null integer", key)
	}
	v, err := strconv.ParseInt(string(trimmed), 10, 64)
	if err != nil {
		return 0, true, fmt.Errorf("field %q must be an exact 64-bit integer within range", key)
	}
	return v, true, nil
}

// decodeIntField checks bounds before narrowing int64 to int.
func decodeIntField(m map[string]json.RawMessage, key string, minVal, maxVal int) (int, bool, error) {
	v, ok, err := decodeInt64Field(m, key)
	if err != nil || !ok {
		return 0, ok, err
	}
	if v < int64(minVal) || v > int64(maxVal) {
		return 0, true, fmt.Errorf("field %q value %d out of range [%d, %d]", key, v, minVal, maxVal)
	}
	return int(v), true, nil
}

// decodeInt32Field checks bounds before narrowing int64 to int32.
func decodeInt32Field(m map[string]json.RawMessage, key string, minVal, maxVal int32) (int32, bool, error) {
	v, ok, err := decodeInt64Field(m, key)
	if err != nil || !ok {
		return 0, ok, err
	}
	if v < int64(minVal) || v > int64(maxVal) {
		return 0, true, fmt.Errorf("field %q value %d out of range [%d, %d]", key, v, minVal, maxVal)
	}
	return int32(v), true, nil
}

// decodeInt64BoundedField validates range for 64-bit byte/count fields.
func decodeInt64BoundedField(m map[string]json.RawMessage, key string, minVal, maxVal int64) (int64, bool, error) {
	v, ok, err := decodeInt64Field(m, key)
	if err != nil || !ok {
		return 0, ok, err
	}
	if v < minVal || v > maxVal {
		return 0, true, fmt.Errorf("field %q value %d out of range [%d, %d]", key, v, minVal, maxVal)
	}
	return v, true, nil
}

// decodeDurationSeconds validates whole-second bounds BEFORE multiplying by
// time.Second so overflow can never wrap into an apparently valid duration.
func decodeDurationSeconds(m map[string]json.RawMessage, key string, minSec, maxSec int64) (time.Duration, bool, error) {
	const absMaxSec = math.MaxInt64 / int64(time.Second)
	if maxSec > absMaxSec {
		maxSec = absMaxSec
	}
	v, ok, err := decodeInt64Field(m, key)
	if err != nil || !ok {
		return 0, ok, err
	}
	if v < minSec || v > maxSec {
		return 0, true, fmt.Errorf("field %q value %d seconds out of range [%d, %d]", key, v, minSec, maxSec)
	}
	return time.Duration(v) * time.Second, true, nil
}

// decodeDurationMillis validates millisecond bounds BEFORE multiplying by
// time.Millisecond so overflow can never wrap into an apparently valid duration.
func decodeDurationMillis(m map[string]json.RawMessage, key string, minMS, maxMS int64) (time.Duration, bool, error) {
	const absMaxMS = math.MaxInt64 / int64(time.Millisecond)
	if maxMS > absMaxMS {
		maxMS = absMaxMS
	}
	v, ok, err := decodeInt64Field(m, key)
	if err != nil || !ok {
		return 0, ok, err
	}
	if v < minMS || v > maxMS {
		return 0, true, fmt.Errorf("field %q value %d ms out of range [%d, %d]", key, v, minMS, maxMS)
	}
	return time.Duration(v) * time.Millisecond, true, nil
}

// decodeStringSliceField enforces a non-null JSON array of non-null strings.
func decodeStringSliceField(m map[string]json.RawMessage, key string) ([]string, bool, error) {
	raw, ok := m[key]
	if !ok {
		return nil, false, nil
	}
	items, err := decodeStrictArrayRaw(raw, fmt.Sprintf("field %q", key))
	if err != nil {
		return nil, true, err
	}
	out := make([]string, len(items))
	for i, item := range items {
		trimmed := trimJSONWS(item)
		if len(trimmed) == 0 || trimmed[0] != '"' {
			return nil, true, fmt.Errorf("field %q[%d] must be a non-null string", key, i)
		}
		if err := json.Unmarshal(trimmed, &out[i]); err != nil {
			return nil, true, fmt.Errorf("field %q[%d] must be a string", key, i)
		}
	}
	return out, true, nil
}

// decodeStringMapField enforces a non-null JSON object with non-null string values.
func decodeStringMapField(m map[string]json.RawMessage, key string) (map[string]string, bool, error) {
	raw, ok := m[key]
	if !ok {
		return nil, false, nil
	}
	trimmed := trimJSONWS(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, true, fmt.Errorf("field %q must be a non-null JSON object", key)
	}
	var entries map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &entries); err != nil {
		return nil, true, fmt.Errorf("field %q must be a string map", key)
	}
	out := make(map[string]string, len(entries))
	for k, vRaw := range entries {
		vt := trimJSONWS(vRaw)
		if len(vt) == 0 || vt[0] != '"' {
			return nil, true, fmt.Errorf("field %q[%q] must be a non-null string", key, k)
		}
		var s string
		if err := json.Unmarshal(vt, &s); err != nil {
			return nil, true, fmt.Errorf("field %q[%q] must be a string", key, k)
		}
		out[k] = s
	}
	return out, true, nil
}
