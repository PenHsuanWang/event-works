// Package application defines consumer-owned processor ports, immutable
// versioned processor registration, and processor boundary contracts.
// It depends only on internal/domain and the Go standard library.
package application

import "errors"

var (
	// ErrInvalidInput indicates a malformed, invalid, or contract-violating processor input or lookup key.
	ErrInvalidInput = errors.New("application: invalid input")
	// ErrUnsupportedProcessor indicates no compiled processor is registered for the exact (id, version) key.
	ErrUnsupportedProcessor = errors.New("application: unsupported processor")
	// ErrDuplicateProcessor indicates duplicate registration of the same (id, version) key.
	ErrDuplicateProcessor = errors.New("application: duplicate processor registration")
	// ErrInvalidRegistration indicates a registration with an invalid key or nil/typed-nil processor.
	ErrInvalidRegistration = errors.New("application: invalid processor registration")
	// ErrInvalidConfig indicates invalid processor or pipeline configuration.
	ErrInvalidConfig = errors.New("application: invalid configuration")
	// ErrProcessingFailed indicates a business processing failure not classified as invalid input.
	ErrProcessingFailed = errors.New("application: processing failed")
)
