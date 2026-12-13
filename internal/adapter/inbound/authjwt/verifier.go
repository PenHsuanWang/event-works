package authjwt

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const maxCredentialBytes = 8192

var supportedAlgorithms = []string{
	"RS256", "RS384", "RS512",
	"ES256", "ES384", "ES512",
	"EdDSA",
}

// Config holds module-local JWT verification settings passed by bootstrap.
type Config struct {
	Issuer            string
	Audience          string
	AllowedAlgorithms []string
	AllowedTypes      []string
	ClockSkew         time.Duration
	RolesClaim        string
	ScopesClaim       string
}

// Validate enforces fail-closed issuer, audience, asymmetric algorithm allowlist,
// and bounded clock-skew constraints.
func (c Config) Validate() error {
	if strings.TrimSpace(c.Issuer) == "" || strings.TrimSpace(c.Issuer) != c.Issuer {
		return fmt.Errorf("authjwt.Config.Issuer must be non-empty and trimmed")
	}
	if strings.TrimSpace(c.Audience) == "" || strings.TrimSpace(c.Audience) != c.Audience {
		return fmt.Errorf("authjwt.Config.Audience must be non-empty and trimmed")
	}
	if len(c.AllowedAlgorithms) == 0 {
		return fmt.Errorf("authjwt.Config.AllowedAlgorithms must not be empty")
	}
	for _, alg := range c.AllowedAlgorithms {
		if !slices.Contains(supportedAlgorithms, alg) {
			return fmt.Errorf("authjwt.Config.AllowedAlgorithms contains unsupported algorithm %q", alg)
		}
	}
	if c.ClockSkew < 0 || c.ClockSkew > 5*time.Minute {
		return fmt.Errorf("authjwt.Config.ClockSkew must be between 0 and 5m")
	}
	return nil
}

// Verifier implements application.PrincipalVerifier for signed Bearer JWT access tokens.
type Verifier struct {
	issuer       string
	audience     string
	allowedAlgs  []string
	allowedTypes []string
	clockSkew    time.Duration
	rolesClaim   string
	scopesClaim  string
	keys         KeySet
	now          func() time.Time
}

// NewVerifier validates configuration and constructs an immutable JWT Verifier.
func NewVerifier(cfg Config, keys KeySet) (*Verifier, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", application.ErrInvalidConfig, err)
	}
	if keys == nil {
		return nil, fmt.Errorf("key set must not be nil: %w", application.ErrInvalidConfig)
	}
	rolesClaim := cfg.RolesClaim
	if rolesClaim == "" {
		rolesClaim = "roles"
	}
	scopesClaim := cfg.ScopesClaim
	if scopesClaim == "" {
		scopesClaim = "scope"
	}
	return &Verifier{
		issuer:       cfg.Issuer,
		audience:     cfg.Audience,
		allowedAlgs:  slices.Clone(cfg.AllowedAlgorithms),
		allowedTypes: slices.Clone(cfg.AllowedTypes),
		clockSkew:    cfg.ClockSkew,
		rolesClaim:   rolesClaim,
		scopesClaim:  scopesClaim,
		keys:         keys,
		now:          time.Now,
	}, nil
}

// WithClock overrides the clock used for expiration/not-before checks (primarily for deterministic tests).
func (v *Verifier) WithClock(now func() time.Time) *Verifier {
	if v == nil || now == nil {
		return v
	}
	copied := *v
	copied.now = now
	return &copied
}

// Verify validates signature, algorithm allowlist, issuer, audience, expiration,
// not-before, subject, and trusted key ownership before returning a verified Principal.
// Raw token strings are never included in returned errors.
func (v *Verifier) Verify(ctx context.Context, credential string) (application.Principal, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return application.Principal{}, err
		}
	}
	if v == nil || v.keys == nil {
		return application.Principal{}, application.ErrUnauthenticated
	}
	if len(credential) == 0 || len(credential) > maxCredentialBytes {
		return application.Principal{}, fmt.Errorf("invalid credential length: %w", application.ErrUnauthenticated)
	}

	claims := jwt.MapClaims{}
	parser := jwt.NewParser(
		jwt.WithValidMethods(v.allowedAlgs),
		jwt.WithIssuer(v.issuer),
		jwt.WithAudience(v.audience),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(v.clockSkew),
		jwt.WithTimeFunc(v.now),
	)

	tok, err := parser.ParseWithClaims(credential, claims, func(token *jwt.Token) (any, error) {
		// Reject untrusted token-supplied key discovery/embedding headers.
		for _, forbidden := range []string{"jku", "x5u", "jwk", "x5c"} {
			if _, exists := token.Header[forbidden]; exists {
				return nil, fmt.Errorf("forbidden jwt header %q: %w", forbidden, application.ErrUnauthenticated)
			}
		}
		if len(v.allowedTypes) > 0 {
			typ, _ := token.Header["typ"].(string)
			if !slices.Contains(v.allowedTypes, typ) {
				return nil, fmt.Errorf("unsupported token type: %w", application.ErrUnauthenticated)
			}
		}
		alg, _ := token.Header["alg"].(string)
		if !slices.Contains(v.allowedAlgs, alg) {
			return nil, fmt.Errorf("disallowed jwt algorithm: %w", application.ErrUnauthenticated)
		}
		kid, _ := token.Header["kid"].(string)
		if kid == "" {
			return nil, fmt.Errorf("missing jwt kid header: %w", application.ErrUnauthenticated)
		}
		return v.keys.ResolveKey(ctx, kid, alg)
	})
	if err != nil || tok == nil || !tok.Valid {
		return application.Principal{}, fmt.Errorf("token verification failed: %w", application.ErrUnauthenticated)
	}

	iss, err := claims.GetIssuer()
	if err != nil || iss != v.issuer {
		return application.Principal{}, fmt.Errorf("issuer verification failed: %w", application.ErrUnauthenticated)
	}
	sub, err := claims.GetSubject()
	if err != nil || sub == "" {
		return application.Principal{}, fmt.Errorf("missing subject claim: %w", application.ErrUnauthenticated)
	}

	roles, err := extractStringListClaim(claims, v.rolesClaim, false)
	if err != nil {
		return application.Principal{}, fmt.Errorf("invalid roles claim: %w", application.ErrUnauthenticated)
	}
	scopes, err := extractStringListClaim(claims, v.scopesClaim, true)
	if err != nil {
		return application.Principal{}, fmt.Errorf("invalid scopes claim: %w", application.ErrUnauthenticated)
	}

	return application.NewPrincipal(iss, sub, roles, scopes)
}

func extractStringListClaim(claims jwt.MapClaims, name string, allowSpaceDelimited bool) ([]string, error) {
	raw, exists := claims[name]
	if !exists || raw == nil {
		return nil, nil
	}
	switch v := raw.(type) {
	case string:
		if !allowSpaceDelimited {
			return nil, fmt.Errorf("expected string slice")
		}
		return strings.Fields(v), nil
	case []any:
		out := make([]string, 0, len(v))
		for _, elem := range v {
			s, ok := elem.(string)
			if !ok {
				return nil, fmt.Errorf("non-string claim element")
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported claim type")
	}
}
