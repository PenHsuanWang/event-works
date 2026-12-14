package application

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	maxPrincipalIssuerBytes  = 256
	maxPrincipalSubjectBytes = 256
	maxPrincipalClaimItemLen = 128
	maxPrincipalClaimItems   = 64
)

// PrincipalKey uniquely identifies an authenticated principal by its separate
// (Issuer, Subject) pair without ambiguous string concatenation.
type PrincipalKey struct {
	issuer  string
	subject string
}

// NewPrincipalKey validates and constructs an immutable PrincipalKey.
func NewPrincipalKey(issuer, subject string) (PrincipalKey, error) {
	if !isValidPrincipalField(issuer, maxPrincipalIssuerBytes) {
		return PrincipalKey{}, fmt.Errorf("principal issuer: %w", ErrUnauthenticated)
	}
	if !isValidPrincipalField(subject, maxPrincipalSubjectBytes) {
		return PrincipalKey{}, fmt.Errorf("principal subject: %w", ErrUnauthenticated)
	}
	return PrincipalKey{issuer: issuer, subject: subject}, nil
}

// Issuer returns the verified credential issuer.
func (k PrincipalKey) Issuer() string { return k.issuer }

// Subject returns the verified stable principal subject.
func (k PrincipalKey) Subject() string { return k.subject }

// IsZero reports whether the PrincipalKey is uninitialized.
func (k PrincipalKey) IsZero() bool { return k.issuer == "" || k.subject == "" }

// Validate checks whether the PrincipalKey is valid and non-zero.
func (k PrincipalKey) Validate() error {
	_, err := NewPrincipalKey(k.issuer, k.subject)
	return err
}

// Principal represents an immutable authenticated identity derived strictly from
// verified credentials.
type Principal struct {
	key    PrincipalKey
	roles  []string
	scopes []string
}

// NewPrincipal validates and constructs an immutable Principal with defensive copies
// of roles and scopes.
func NewPrincipal(issuer, subject string, roles, scopes []string) (Principal, error) {
	key, err := NewPrincipalKey(issuer, subject)
	if err != nil {
		return Principal{}, err
	}
	cleanRoles, err := sanitizeClaimSlice(roles, "role")
	if err != nil {
		return Principal{}, err
	}
	cleanScopes, err := sanitizeClaimSlice(scopes, "scope")
	if err != nil {
		return Principal{}, err
	}
	return Principal{
		key:    key,
		roles:  cleanRoles,
		scopes: cleanScopes,
	}, nil
}

// Key returns the collision-safe (Issuer, Subject) identity key.
func (p Principal) Key() PrincipalKey { return p.key }

// Issuer returns the verified issuer.
func (p Principal) Issuer() string { return p.key.issuer }

// Subject returns the verified subject.
func (p Principal) Subject() string { return p.key.subject }

// IsZero reports whether the Principal is uninitialized.
func (p Principal) IsZero() bool { return p.key.IsZero() }

// Validate checks whether the Principal is valid and non-zero.
func (p Principal) Validate() error { return p.key.Validate() }

// Roles returns a defensive copy of verified roles.
func (p Principal) Roles() []string { return slices.Clone(p.roles) }

// Scopes returns a defensive copy of verified scopes.
func (p Principal) Scopes() []string { return slices.Clone(p.scopes) }

// HasRole reports whether the principal carries the given verified role.
func (p Principal) HasRole(role string) bool { return slices.Contains(p.roles, role) }

// HasScope reports whether the principal carries the given verified scope.
func (p Principal) HasScope(scope string) bool { return slices.Contains(p.scopes, scope) }

// PrincipalVerifier is the consumer-owned authentication port implemented by
// trusted credential verification adapters (e.g., JWT Bearer verifier).
type PrincipalVerifier interface {
	Verify(ctx context.Context, credential string) (Principal, error)
}

func isValidPrincipalField(s string, maxLen int) bool {
	if len(s) == 0 || len(s) > maxLen || !utf8.ValidString(s) {
		return false
	}
	if strings.TrimSpace(s) != s {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return false
		}
	}
	return true
}

func sanitizeClaimSlice(items []string, label string) ([]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	if len(items) > maxPrincipalClaimItems {
		return nil, fmt.Errorf("too many principal %ss: %w", label, ErrUnauthenticated)
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, item := range items {
		if !isValidPrincipalField(item, maxPrincipalClaimItemLen) {
			return nil, fmt.Errorf("invalid principal %s claim: %w", label, ErrUnauthenticated)
		}
		if _, dup := seen[item]; dup {
			continue
		}
		seen[item] = struct{}{}
		out = append(out, item)
	}
	slices.Sort(out)
	return out, nil
}
