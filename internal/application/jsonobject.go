package application

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"
)

const cancelCheckInterval = 64

// ValidateJSONObject verifies that raw is a single, valid UTF-8 RFC 8259 JSON
// object with no trailing tokens and no duplicate object keys at any nesting
// level (including JSON-escaped equivalent keys). Original raw bytes are
// validated directly without stripping non-JSON Unicode whitespace, and numeric
// tokens are decoded via json.Decoder.UseNumber without float64 conversion.
func ValidateJSONObject(ctx context.Context, raw []byte) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if len(raw) == 0 {
		return fmt.Errorf("empty JSON payload: %w", ErrInvalidInput)
	}
	if !utf8.Valid(raw) {
		return fmt.Errorf("invalid UTF-8 in JSON payload: %w", ErrInvalidInput)
	}
	if !json.Valid(raw) {
		return fmt.Errorf("invalid JSON syntax: %w", ErrInvalidInput)
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("invalid JSON syntax: %w", ErrInvalidInput)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return fmt.Errorf("JSON root must be an object: %w", ErrInvalidInput)
	}

	var tokenCount int
	if err := validateObjectBody(ctx, dec, &tokenCount); err != nil {
		return err
	}

	// Reject trailing tokens or non-JSON trailing whitespace after the root object.
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("trailing data after JSON object: %w", ErrInvalidInput)
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

func validateObjectBody(ctx context.Context, dec *json.Decoder, tokenCount *int) error {
	seen := make(map[string]struct{})
	for dec.More() {
		if err := checkCancel(ctx, tokenCount); err != nil {
			return err
		}
		keyTok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("invalid JSON object key: %w", ErrInvalidInput)
		}
		key, ok := keyTok.(string)
		if !ok {
			return fmt.Errorf("JSON object key must be string: %w", ErrInvalidInput)
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("duplicate JSON object key: %w", ErrInvalidInput)
		}
		seen[key] = struct{}{}

		if err := validateValue(ctx, dec, tokenCount); err != nil {
			return err
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("unterminated JSON object: %w", ErrInvalidInput)
	}
	if d, ok := endTok.(json.Delim); !ok || d != '}' {
		return fmt.Errorf("expected closing object delimiter: %w", ErrInvalidInput)
	}
	return nil
}

func validateArrayBody(ctx context.Context, dec *json.Decoder, tokenCount *int) error {
	for dec.More() {
		if err := checkCancel(ctx, tokenCount); err != nil {
			return err
		}
		if err := validateValue(ctx, dec, tokenCount); err != nil {
			return err
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("unterminated JSON array: %w", ErrInvalidInput)
	}
	if d, ok := endTok.(json.Delim); !ok || d != ']' {
		return fmt.Errorf("expected closing array delimiter: %w", ErrInvalidInput)
	}
	return nil
}

func validateValue(ctx context.Context, dec *json.Decoder, tokenCount *int) error {
	if err := checkCancel(ctx, tokenCount); err != nil {
		return err
	}
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("invalid JSON value: %w", ErrInvalidInput)
	}
	if delim, ok := tok.(json.Delim); ok {
		switch delim {
		case '{':
			return validateObjectBody(ctx, dec, tokenCount)
		case '[':
			return validateArrayBody(ctx, dec, tokenCount)
		default:
			return fmt.Errorf("unexpected JSON delimiter: %w", ErrInvalidInput)
		}
	}
	return nil
}

func checkCancel(ctx context.Context, tokenCount *int) error {
	*tokenCount++
	if ctx != nil && (*tokenCount)%cancelCheckInterval == 0 {
		return ctx.Err()
	}
	return nil
}
