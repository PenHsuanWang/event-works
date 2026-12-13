package config_test

import (
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/config"
)

func TestHTTPAdmissionLimitsValidate(t *testing.T) {
	if err := config.DefaultHTTPAdmissionLimits().Validate(); err != nil {
		t.Fatalf("DefaultHTTPAdmissionLimits().Validate() unexpected error: %v", err)
	}

	invalid := []struct {
		name string
		cfg  config.HTTPAdmissionLimits
	}{
		{"zero_body", config.HTTPAdmissionLimits{MaxBodyBytes: 0, MaxPayloadBytes: 1, MaxJSONDepth: 2, MaxAuthHeaderBytes: 64}},
		{"zero_payload", config.HTTPAdmissionLimits{MaxBodyBytes: 100, MaxPayloadBytes: 0, MaxJSONDepth: 2, MaxAuthHeaderBytes: 64}},
		{"payload_gt_body", config.HTTPAdmissionLimits{MaxBodyBytes: 100, MaxPayloadBytes: 101, MaxJSONDepth: 2, MaxAuthHeaderBytes: 64}},
		{"depth_too_small", config.HTTPAdmissionLimits{MaxBodyBytes: 100, MaxPayloadBytes: 50, MaxJSONDepth: 1, MaxAuthHeaderBytes: 64}},
		{"auth_header_too_small", config.HTTPAdmissionLimits{MaxBodyBytes: 100, MaxPayloadBytes: 50, MaxJSONDepth: 2, MaxAuthHeaderBytes: 16}},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("%s unexpectedly passed validation", tc.name)
			}
		})
	}
}

func TestJWTAuthConfigValidate(t *testing.T) {
	valid := config.JWTAuthConfig{
		Issuer:                 "https://idp.example",
		Audience:               "event-works-api",
		AllowedAlgorithms:      []string{"RS256", "ES256", "EdDSA"},
		ClockSkew:              30 * time.Second,
		JWKSURL:                "https://idp.example/.well-known/jwks.json",
		JWKSTimeout:            5 * time.Second,
		JWKSCacheTTL:           5 * time.Minute,
		JWKSMinRefreshInterval: 15 * time.Second,
		JWKSMaxResponseBytes:   262144,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid JWTAuthConfig failed: %v", err)
	}

	bad := []struct {
		name   string
		mutate func(*config.JWTAuthConfig)
	}{
		{"empty_issuer", func(c *config.JWTAuthConfig) { c.Issuer = "" }},
		{"empty_audience", func(c *config.JWTAuthConfig) { c.Audience = "" }},
		{"empty_algs", func(c *config.JWTAuthConfig) { c.AllowedAlgorithms = nil }},
		{"alg_none", func(c *config.JWTAuthConfig) { c.AllowedAlgorithms = []string{"none"} }},
		{"alg_hs256_disallowed", func(c *config.JWTAuthConfig) { c.AllowedAlgorithms = []string{"HS256"} }},
		{"negative_skew", func(c *config.JWTAuthConfig) { c.ClockSkew = -time.Second }},
		{"excessive_skew", func(c *config.JWTAuthConfig) { c.ClockSkew = 10 * time.Minute }},
		{"http_jwks_rejected", func(c *config.JWTAuthConfig) { c.JWKSURL = "http://idp.example/jwks.json" }},
		{"bad_jwks_timeout", func(c *config.JWTAuthConfig) { c.JWKSTimeout = 0 }},
		{"bad_jwks_cache", func(c *config.JWTAuthConfig) { c.JWKSCacheTTL = 0 }},
		{"refresh_gt_cache", func(c *config.JWTAuthConfig) { c.JWKSMinRefreshInterval = 10 * time.Minute }},
		{"bad_jwks_max_bytes", func(c *config.JWTAuthConfig) { c.JWKSMaxResponseBytes = 100 }},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("%s unexpectedly passed validation", tc.name)
			}
		})
	}
}
