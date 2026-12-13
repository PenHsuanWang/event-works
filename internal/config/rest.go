package config

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"
)

const (
	// DefaultMaxBodyBytes is the PR03 development default HTTP request body limit (256 KiB).
	DefaultMaxBodyBytes int64 = 262144
	// DefaultMaxPayloadBytes is the PR03 development default independent payload object limit (128 KiB).
	DefaultMaxPayloadBytes int64 = 131072
	// DefaultMaxJSONDepth is the PR03 development default maximum JSON container nesting depth.
	DefaultMaxJSONDepth int = 32
	// DefaultMaxAuthHeaderBytes bounds Authorization header size before JWT parsing.
	DefaultMaxAuthHeaderBytes int = 8192
	// DefaultMaxClockSkew bounds allowed JWT clock skew.
	DefaultMaxClockSkew = 30 * time.Second
	// DefaultJWKSTimeout bounds outbound JWKS fetch duration.
	DefaultJWKSTimeout = 5 * time.Second
	// DefaultJWKSCacheTTL bounds JWKS cache retention before routine refresh.
	DefaultJWKSCacheTTL = 5 * time.Minute
	// DefaultJWKSMinRefreshInterval rate-limits unknown-kid refresh bursts.
	DefaultJWKSMinRefreshInterval = 15 * time.Second
	// DefaultJWKSMaxResponseBytes caps JWKS HTTP response size (256 KiB).
	DefaultJWKSMaxResponseBytes int64 = 262144
)

// HTTPAdmissionLimits holds bounded, validated transport limits for the isolated
// REST job admission handler. It does not activate business routes.
type HTTPAdmissionLimits struct {
	MaxBodyBytes       int64
	MaxPayloadBytes    int64
	MaxJSONDepth       int
	MaxAuthHeaderBytes int
}

// DefaultHTTPAdmissionLimits returns the reviewed PR03 development profile limits.
func DefaultHTTPAdmissionLimits() HTTPAdmissionLimits {
	return HTTPAdmissionLimits{
		MaxBodyBytes:       DefaultMaxBodyBytes,
		MaxPayloadBytes:    DefaultMaxPayloadBytes,
		MaxJSONDepth:       DefaultMaxJSONDepth,
		MaxAuthHeaderBytes: DefaultMaxAuthHeaderBytes,
	}
}

// Validate rejects zero, negative, or contradictory admission transport limits.
func (l HTTPAdmissionLimits) Validate() error {
	if l.MaxBodyBytes < 1 {
		return fmt.Errorf("MaxBodyBytes must be >= 1")
	}
	if l.MaxPayloadBytes < 1 {
		return fmt.Errorf("MaxPayloadBytes must be >= 1")
	}
	if l.MaxPayloadBytes > l.MaxBodyBytes {
		return fmt.Errorf("MaxPayloadBytes (%d) must not exceed MaxBodyBytes (%d)", l.MaxPayloadBytes, l.MaxBodyBytes)
	}
	if l.MaxJSONDepth < 2 {
		// Root envelope is depth 1 and envelope.payload object is depth 2.
		return fmt.Errorf("MaxJSONDepth must be >= 2")
	}
	if l.MaxAuthHeaderBytes < 64 {
		return fmt.Errorf("MaxAuthHeaderBytes must be >= 64")
	}
	return nil
}

var supportedJWTAlgorithms = []string{
	"RS256", "RS384", "RS512",
	"ES256", "ES384", "ES512",
	"EdDSA",
}

// JWTAuthConfig holds public, immutable JWT Bearer verification settings.
// Provider-specific deployment values remain environment decisions.
type JWTAuthConfig struct {
	Issuer                 string
	Audience               string
	AllowedAlgorithms      []string
	AllowedTypes           []string
	ClockSkew              time.Duration
	RolesClaim             string
	ScopesClaim            string
	JWKSURL                string
	JWKSTimeout            time.Duration
	JWKSCacheTTL           time.Duration
	JWKSMinRefreshInterval time.Duration
	JWKSMaxResponseBytes   int64
}

// Validate enforces fail-closed JWT verification settings: explicit issuer,
// audience, asymmetric algorithm allowlist (never "none" or HMAC confusion),
// bounded skew, and HTTPS-only remote JWKS URL when configured.
func (c JWTAuthConfig) Validate() error {
	if strings.TrimSpace(c.Issuer) == "" || strings.TrimSpace(c.Issuer) != c.Issuer {
		return fmt.Errorf("JWTAuthConfig.Issuer must be non-empty and trimmed")
	}
	if strings.TrimSpace(c.Audience) == "" || strings.TrimSpace(c.Audience) != c.Audience {
		return fmt.Errorf("JWTAuthConfig.Audience must be non-empty and trimmed")
	}
	if len(c.AllowedAlgorithms) == 0 {
		return fmt.Errorf("JWTAuthConfig.AllowedAlgorithms must not be empty")
	}
	for _, alg := range c.AllowedAlgorithms {
		if !slices.Contains(supportedJWTAlgorithms, alg) {
			return fmt.Errorf("JWTAuthConfig.AllowedAlgorithms contains unsupported algorithm %q", alg)
		}
	}
	if c.ClockSkew < 0 || c.ClockSkew > 5*time.Minute {
		return fmt.Errorf("JWTAuthConfig.ClockSkew must be between 0 and 5m")
	}
	if c.JWKSURL != "" {
		u, err := url.Parse(c.JWKSURL)
		if err != nil || u.Scheme != "https" || u.Host == "" {
			return fmt.Errorf("JWTAuthConfig.JWKSURL must be a valid https URL")
		}
		if c.JWKSTimeout <= 0 || c.JWKSTimeout > 30*time.Second {
			return fmt.Errorf("JWTAuthConfig.JWKSTimeout must be between 1ns and 30s")
		}
		if c.JWKSCacheTTL <= 0 || c.JWKSCacheTTL > 24*time.Hour {
			return fmt.Errorf("JWTAuthConfig.JWKSCacheTTL must be between 1ns and 24h")
		}
		if c.JWKSMinRefreshInterval < 0 || c.JWKSMinRefreshInterval > c.JWKSCacheTTL {
			return fmt.Errorf("JWTAuthConfig.JWKSMinRefreshInterval must be between 0 and JWKSCacheTTL")
		}
		if c.JWKSMaxResponseBytes < 1024 || c.JWKSMaxResponseBytes > 4<<20 {
			return fmt.Errorf("JWTAuthConfig.JWKSMaxResponseBytes must be between 1024 and 4MiB")
		}
	}
	return nil
}
