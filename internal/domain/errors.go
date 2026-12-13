// Package domain defines EventWorks pure domain identities, value types,
// canonical job and publication state semantics, and typed domain errors.
// It has zero infrastructure, application, or adapter dependencies.
package domain

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidID indicates an empty, malformed, or out-of-bounds domain identifier.
	ErrInvalidID = errors.New("domain: invalid identifier")
	// ErrInvalidVersion indicates an empty, malformed, or out-of-bounds processor version.
	ErrInvalidVersion = errors.New("domain: invalid version")
	// ErrInvalidRevision indicates an empty, malformed, or out-of-bounds pipeline revision.
	ErrInvalidRevision = errors.New("domain: invalid revision")
	// ErrInvalidReference indicates an incomplete or invalid composite domain reference.
	ErrInvalidReference = errors.New("domain: invalid reference")
	// ErrInvalidState indicates an unknown or zero job/publication state.
	ErrInvalidState = errors.New("domain: invalid state")
	// ErrInvalidTransition indicates a forbidden state transition or unsupported reason.
	ErrInvalidTransition = errors.New("domain: invalid state transition")
	// ErrTerminalState indicates an attempted transition out of a terminal state.
	ErrTerminalState = errors.New("domain: terminal state cannot transition")
	// ErrInvalidGuard indicates unmet semantic preconditions for an otherwise legal transition.
	ErrInvalidGuard = errors.New("domain: transition guard not satisfied")
)

// TransitionError provides structured context for a rejected state transition.
type TransitionError struct {
	Entity string
	From   string
	To     string
	Reason string
	Detail string
	Err    error
}

// Error implements the error interface without exposing raw business payloads.
func (e *TransitionError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Detail != "" {
		return fmt.Sprintf("%s transition %q -> %q (%s): %s: %v", e.Entity, e.From, e.To, e.Reason, e.Detail, e.Err)
	}
	return fmt.Sprintf("%s transition %q -> %q (%s): %v", e.Entity, e.From, e.To, e.Reason, e.Err)
}

// Unwrap returns the underlying sentinel error for errors.Is classification.
func (e *TransitionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}
