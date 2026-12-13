package authjwt_test

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/authjwt"
	"github.com/PenHsuanWang/event-works/internal/application"
)

func signToken(t *testing.T, method jwt.SigningMethod, key any, headers map[string]any, claims jwt.MapClaims) string {
	t.Helper()
	tok := jwt.NewWithClaims(method, claims)
	for k, v := range headers {
		tok.Header[k] = v
	}
	signed, err := tok.SignedString(key)
	if err != nil {
		t.Fatalf("SignedString: %v", err)
	}
	return signed
}

func TestJWTVerifierSecurityMatrix(t *testing.T) {
	fixedNow := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	otherRSA, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey other: %v", err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519.GenerateKey: %v", err)
	}

	ks, err := authjwt.NewStaticKeySet(map[string]authjwt.KeyEntry{
		"rsa-1": {Key: &rsaKey.PublicKey, Alg: "RS256"},
		"ec-1":  {Key: &ecKey.PublicKey, Alg: "ES256"},
		"ed-1":  {Key: edPub, Alg: "EdDSA"},
	})
	if err != nil {
		t.Fatalf("NewStaticKeySet: %v", err)
	}

	cfg := authjwt.Config{
		Issuer:            "https://idp.synthetic.example",
		Audience:          "event-works-api",
		AllowedAlgorithms: []string{"RS256", "ES256", "EdDSA"},
		AllowedTypes:      []string{"at+jwt", "JWT"},
		ClockSkew:         30 * time.Second,
	}
	v, err := authjwt.NewVerifier(cfg, ks)
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	v = v.WithClock(func() time.Time { return fixedNow })

	baseClaims := func() jwt.MapClaims {
		return jwt.MapClaims{
			"iss":   "https://idp.synthetic.example",
			"aud":   "event-works-api",
			"sub":   "service-client-01",
			"exp":   fixedNow.Add(5 * time.Minute).Unix(),
			"nbf":   fixedNow.Add(-1 * time.Minute).Unix(),
			"roles": []string{"submitter-transform"},
			"scope": "jobs:submit jobs:read:own",
		}
	}

	// Valid RS256, ES256, and EdDSA credentials succeed.
	for _, tc := range []struct {
		name   string
		method jwt.SigningMethod
		key    any
		kid    string
	}{
		{"valid_rs256", jwt.SigningMethodRS256, rsaKey, "rsa-1"},
		{"valid_es256", jwt.SigningMethodES256, ecKey, "ec-1"},
		{"valid_eddsa", jwt.SigningMethodEdDSA, edPriv, "ed-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := signToken(t, tc.method, tc.key, map[string]any{"kid": tc.kid, "typ": "at+jwt"}, baseClaims())
			p, err := v.Verify(context.Background(), raw)
			if err != nil {
				t.Fatalf("%s failed: %v", tc.name, err)
			}
			if p.Issuer() != "https://idp.synthetic.example" || p.Subject() != "service-client-01" {
				t.Fatalf("unexpected principal: %+v", p)
			}
			if !p.HasRole("submitter-transform") || !p.HasScope("jobs:submit") {
				t.Fatalf("missing expected claims: roles=%v scopes=%v", p.Roles(), p.Scopes())
			}
		})
	}

	// Security rejection matrix.
	badTokens := []struct {
		name  string
		token string
	}{
		{"empty_token", ""},
		{"malformed_token", "not.a.jwt"},
		{"invalid_signature_wrong_key", signToken(t, jwt.SigningMethodRS256, otherRSA, map[string]any{"kid": "rsa-1", "typ": "JWT"}, baseClaims())},
		{"alg_none_unsigned", signToken(t, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, map[string]any{"kid": "rsa-1", "typ": "JWT"}, baseClaims())},
		{"alg_hs256_confusion", signToken(t, jwt.SigningMethodHS256, []byte("secret"), map[string]any{"kid": "rsa-1", "typ": "JWT"}, baseClaims())},
		{"wrong_issuer", func() string {
			c := baseClaims()
			c["iss"] = "https://other.example"
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "JWT"}, c)
		}()},
		{"wrong_audience", func() string {
			c := baseClaims()
			c["aud"] = "other-api"
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "JWT"}, c)
		}()},
		{"missing_subject", func() string {
			c := baseClaims()
			delete(c, "sub")
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "JWT"}, c)
		}()},
		{"expired_token", func() string {
			c := baseClaims()
			c["exp"] = fixedNow.Add(-2 * time.Minute).Unix()
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "JWT"}, c)
		}()},
		{"future_nbf", func() string {
			c := baseClaims()
			c["nbf"] = fixedNow.Add(2 * time.Minute).Unix()
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "JWT"}, c)
		}()},
		{"unknown_kid", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "unknown-kid", "typ": "JWT"}, baseClaims())},
		{"missing_kid", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"typ": "JWT"}, baseClaims())},
		{"forbidden_jku_header", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "JWT", "jku": "https://attacker.example/jwks.json"}, baseClaims())},
		{"forbidden_x5u_header", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "JWT", "x5u": "https://attacker.example/cert.pem"}, baseClaims())},
		{"forbidden_typ", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "id+jwt"}, baseClaims())},
		{"key_alg_mismatch", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "ec-1", "typ": "JWT"}, baseClaims())},
	}

	for _, tc := range badTokens {
		t.Run(tc.name, func(t *testing.T) {
			_, err := v.Verify(context.Background(), tc.token)
			if !errors.Is(err, application.ErrUnauthenticated) {
				t.Fatalf("%s: err = %v, want ErrUnauthenticated", tc.name, err)
			}
			if tc.token != "" && strings.Contains(err.Error(), tc.token) {
				t.Fatalf("error leaked raw credential")
			}
		})
	}
}

func rsaToJWK(kid string, pub *rsa.PublicKey) map[string]any {
	eBytes := big.NewInt(int64(pub.E)).Bytes()
	return map[string]any{
		"kty": "RSA",
		"use": "sig",
		"kid": kid,
		"alg": "RS256",
		"n":   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		"e":   base64.RawURLEncoding.EncodeToString(eBytes),
	}
}

func TestJWKSKeyRotationAndFailureClosed(t *testing.T) {
	k1, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}

	var rotated atomic.Bool
	var failServer atomic.Bool
	var fetchCount atomic.Int32

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetchCount.Add(1)
		if failServer.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		keys := []map[string]any{rsaToJWK("k1", &k1.PublicKey)}
		if rotated.Load() {
			keys = append(keys, rsaToJWK("k2", &k2.PublicKey))
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": keys})
	}))
	defer srv.Close()

	jwksCfg := authjwt.JWKSConfig{
		Endpoint:           srv.URL + "/.well-known/jwks.json",
		Timeout:            2 * time.Second,
		CacheTTL:           5 * time.Minute,
		MinRefreshInterval: 0, // allow immediate rotation check in test
		MaxResponseBytes:   65536,
	}
	ks, err := authjwt.NewJWKSKeySet(jwksCfg, srv.Client())
	if err != nil {
		t.Fatalf("NewJWKSKeySet: %v", err)
	}
	v, err := authjwt.NewVerifier(authjwt.Config{
		Issuer:            "https://idp.synthetic.example",
		Audience:          "event-works-api",
		AllowedAlgorithms: []string{"RS256"},
		ClockSkew:         30 * time.Second,
	}, ks)
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}

	makeTok := func(kid string, key crypto.Signer) string {
		return signToken(t, jwt.SigningMethodRS256, key, map[string]any{"kid": kid}, jwt.MapClaims{
			"iss": "https://idp.synthetic.example",
			"aud": "event-works-api",
			"sub": "svc-1",
			"exp": time.Now().Add(5 * time.Minute).Unix(),
		})
	}

	// First token fetches JWKS and caches it.
	if _, err := v.Verify(context.Background(), makeTok("k1", k1)); err != nil {
		t.Fatalf("k1 verify failed: %v", err)
	}
	if _, err := v.Verify(context.Background(), makeTok("k1", k1)); err != nil {
		t.Fatalf("cached k1 verify failed: %v", err)
	}
	if got := fetchCount.Load(); got != 1 {
		t.Fatalf("expected 1 cached JWKS fetch, got %d", got)
	}

	// Key rotation: k2 triggers refresh and succeeds.
	rotated.Store(true)
	if _, err := v.Verify(context.Background(), makeTok("k2", k2)); err != nil {
		t.Fatalf("rotated k2 verify failed: %v", err)
	}
	if got := fetchCount.Load(); got != 2 {
		t.Fatalf("expected 2 JWKS fetches after rotation, got %d", got)
	}

	// Fail closed when remote JWKS fails on unknown key.
	failServer.Store(true)
	if _, err := v.Verify(context.Background(), makeTok("k3-unknown", k2)); !errors.Is(err, application.ErrUnauthenticated) {
		t.Fatalf("JWKS outage err = %v, want ErrUnauthenticated", err)
	}
}
