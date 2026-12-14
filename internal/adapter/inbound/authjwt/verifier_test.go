package authjwt_test

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

// signRawRS256 builds a real cryptographically valid RS256 JWS from exact raw header
// and payload JSON bytes (used to test duplicate JSON key rejection on valid signatures).
func signRawRS256(t *testing.T, key *rsa.PrivateKey, rawHeader, rawPayload string) string {
	t.Helper()
	h := base64.RawURLEncoding.EncodeToString([]byte(rawHeader))
	p := base64.RawURLEncoding.EncodeToString([]byte(rawPayload))
	signingInput := h + "." + p
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatalf("rsa.SignPKCS1v15: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestJWTVerifierAccessTokenPolicyAndSecurityMatrix(t *testing.T) {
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

	// F02: Missing or generic AllowedTypes policy MUST be rejected fail-closed at construction.
	for _, badTypes := range [][]string{nil, {}, {"JWT"}, {"jwt"}, {"id+jwt"}, {"application/jwt"}, {" "}} {
		_, err := authjwt.NewVerifier(authjwt.Config{
			Issuer:            "https://idp.synthetic.example",
			Audience:          "event-works-api",
			AllowedAlgorithms: []string{"RS256"},
			AllowedTypes:      badTypes,
			ClockSkew:         30 * time.Second,
		}, ks)
		if !errors.Is(err, application.ErrInvalidConfig) {
			t.Fatalf("NewVerifier(AllowedTypes=%v) err = %v, want ErrInvalidConfig", badTypes, err)
		}
	}

	cfg := authjwt.Config{
		Issuer:            "https://idp.synthetic.example",
		Audience:          "event-works-api",
		AllowedAlgorithms: []string{"RS256", "ES256", "EdDSA"},
		AllowedTypes:      []string{"at+jwt"},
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

	// Valid synthetic at+jwt access tokens across RS256, ES256, and EdDSA succeed.
	for _, tc := range []struct {
		name   string
		method jwt.SigningMethod
		key    any
		kid    string
	}{
		{"valid_rs256_at_jwt", jwt.SigningMethodRS256, rsaKey, "rsa-1"},
		{"valid_es256_at_jwt", jwt.SigningMethodES256, ecKey, "ec-1"},
		{"valid_eddsa_at_jwt", jwt.SigningMethodEdDSA, edPriv, "ed-1"},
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

	// F02: Valid cryptographic signatures with duplicate JSON members in header or claims MUST be rejected.
	dupHeaderTok := signRawRS256(
		t, rsaKey,
		`{"alg":"RS256","typ":"at+jwt","kid":"rsa-1","kid":"rsa-1"}`,
		`{"iss":"https://idp.synthetic.example","aud":"event-works-api","sub":"alice","exp":1797253200}`,
	)
	dupClaimTok := signRawRS256(
		t, rsaKey,
		`{"alg":"RS256","typ":"at+jwt","kid":"rsa-1"}`,
		`{"iss":"https://idp.synthetic.example","aud":"event-works-api","sub":"alice","sub":"admin","exp":1797253200}`,
	)

	// Security rejection matrix.
	badTokens := []struct {
		name  string
		token string
	}{
		{"empty_token", ""},
		{"malformed_token", "not.a.jwt"},
		{"invalid_signature_wrong_key", signToken(t, jwt.SigningMethodRS256, otherRSA, map[string]any{"kid": "rsa-1", "typ": "at+jwt"}, baseClaims())},
		{"alg_none_unsigned", signToken(t, jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, map[string]any{"kid": "rsa-1", "typ": "at+jwt"}, baseClaims())},
		{"alg_hs256_confusion", signToken(t, jwt.SigningMethodHS256, []byte("secret"), map[string]any{"kid": "rsa-1", "typ": "at+jwt"}, baseClaims())},
		{"generic_jwt_typ_rejected", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "JWT"}, baseClaims())},
		{"id_jwt_typ_rejected", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "id+jwt"}, baseClaims())},
		{"missing_typ_rejected", func() string {
			tok := jwt.NewWithClaims(jwt.SigningMethodRS256, baseClaims())
			delete(tok.Header, "typ")
			tok.Header["kid"] = "rsa-1"
			signed, _ := tok.SignedString(rsaKey)
			return signed
		}()},
		{"id_token_nonce_claim_rejected", func() string {
			c := baseClaims()
			c["nonce"] = "oidc-nonce-123"
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "at+jwt"}, c)
		}()},
		{"duplicate_header_key_rejected", dupHeaderTok},
		{"duplicate_claim_key_rejected", dupClaimTok},
		{"wrong_issuer", func() string {
			c := baseClaims()
			c["iss"] = "https://other.example"
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "at+jwt"}, c)
		}()},
		{"wrong_audience", func() string {
			c := baseClaims()
			c["aud"] = "other-api"
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "at+jwt"}, c)
		}()},
		{"missing_subject", func() string {
			c := baseClaims()
			delete(c, "sub")
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "at+jwt"}, c)
		}()},
		{"expired_token", func() string {
			c := baseClaims()
			c["exp"] = fixedNow.Add(-2 * time.Minute).Unix()
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "at+jwt"}, c)
		}()},
		{"future_nbf", func() string {
			c := baseClaims()
			c["nbf"] = fixedNow.Add(2 * time.Minute).Unix()
			return signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "at+jwt"}, c)
		}()},
		{"unknown_kid", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "unknown-kid", "typ": "at+jwt"}, baseClaims())},
		{"missing_kid", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"typ": "at+jwt"}, baseClaims())},
		{"forbidden_jku_header", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "at+jwt", "jku": "https://attacker.example/jwks.json"}, baseClaims())},
		{"forbidden_x5u_header", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "rsa-1", "typ": "at+jwt", "x5u": "https://attacker.example/cert.pem"}, baseClaims())},
		{"key_alg_mismatch", signToken(t, jwt.SigningMethodRS256, rsaKey, map[string]any{"kid": "ec-1", "typ": "at+jwt"}, baseClaims())},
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

func TestJWKSRedirectTrustBoundaryAndMalformedDocs(t *testing.T) {
	k1, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}

	// Reject insecure TLS skip verify on injected client.
	insecureClient := &http.Client{
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
	}
	if _, err := authjwt.NewJWKSKeySet(authjwt.JWKSConfig{
		Endpoint:           "https://idp.synthetic.example/.well-known/jwks.json",
		Timeout:            2 * time.Second,
		CacheTTL:           5 * time.Minute,
		MinRefreshInterval: 5 * time.Second,
		MaxResponseBytes:   65536,
	}, insecureClient); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("insecure TLS client err = %v, want ErrInvalidConfig", err)
	}

	// Destination servers that MUST NEVER be contacted when a redirect occurs.
	var httpsTargetHits atomic.Int32
	httpsTarget := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpsTargetHits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]any{rsaToJWK("k1", &k1.PublicKey)}})
	}))
	defer httpsTarget.Close()

	var httpTargetHits atomic.Int32
	httpTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpTargetHits.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]any{rsaToJWK("k1", &k1.PublicKey)}})
	}))
	defer httpTarget.Close()

	redirectCases := []struct {
		name     string
		location string
	}{
		{"same_host_https_redirect", "/other-jwks.json"},
		{"cross_host_https_redirect", httpsTarget.URL + "/jwks.json"},
		{"https_to_http_downgrade_redirect", httpTarget.URL + "/jwks.json"},
	}

	for _, tc := range redirectCases {
		t.Run(tc.name, func(t *testing.T) {
			var sameHostTargetHits atomic.Int32
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/other-jwks.json" {
					sameHostTargetHits.Add(1)
					_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]any{rsaToJWK("k1", &k1.PublicKey)}})
					return
				}
				http.Redirect(w, r, tc.location, http.StatusFound)
			}))
			defer srv.Close()

			// Caller-owned client with permissive redirect policy MUST NOT be trusted or mutated.
			callerClient := srv.Client()
			callerClient.CheckRedirect = func(*http.Request, []*http.Request) error { return nil }
			origCheckRedirect := callerClient.CheckRedirect

			ks, err := authjwt.NewJWKSKeySet(authjwt.JWKSConfig{
				Endpoint:           srv.URL + "/.well-known/jwks.json",
				Timeout:            2 * time.Second,
				CacheTTL:           5 * time.Minute,
				MinRefreshInterval: 5 * time.Second,
				MaxResponseBytes:   65536,
			}, callerClient)
			if err != nil {
				t.Fatalf("NewJWKSKeySet: %v", err)
			}
			// Verify callerClient was not mutated.
			if callerClient.CheckRedirect == nil || origCheckRedirect(nil, nil) != nil {
				t.Fatal("caller-owned http.Client CheckRedirect was mutated")
			}

			if _, err := ks.ResolveKey(context.Background(), "k1", "RS256"); !errors.Is(err, application.ErrUnauthenticated) {
				t.Fatalf("%s: err = %v, want ErrUnauthenticated", tc.name, err)
			}
			if sameHostTargetHits.Load() != 0 || httpsTargetHits.Load() != 0 || httpTargetHits.Load() != 0 {
				t.Fatalf("%s: redirect destination was contacted!", tc.name)
			}
		})
	}

	// Reject duplicate kid and private key parameters in JWKS documents.
	badDocs := []struct {
		name string
		body string
	}{
		{
			name: "duplicate_kid_rejected",
			body: func() string {
				j := rsaToJWK("dup-k", &k1.PublicKey)
				b, _ := json.Marshal(map[string]any{"keys": []any{j, j}})
				return string(b)
			}(),
		},
		{
			name: "private_key_d_param_rejected",
			body: func() string {
				j := rsaToJWK("priv-k", &k1.PublicKey)
				j["d"] = "SECRET_PRIVATE_EXPONENT"
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "unsafe_key_ops_sign_rejected",
			body: func() string {
				j := rsaToJWK("ops-k", &k1.PublicKey)
				j["key_ops"] = []string{"verify", "sign"}
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "f09_case_variant_keys_root_alias_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				b, _ := json.Marshal(map[string]any{"keys": []any{j}, "KEYS": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "f09_case_variant_kid_alias_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				j["KID"] = "other-k"
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "f09_case_variant_alg_alias_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				j["ALG"] = "RS512"
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "f09_case_variant_private_D_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				j["D"] = "UPPERCASE_PRIVATE_D"
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "f09_private_oth_array_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				j["oth"] = []map[string]string{{"r": "x", "d": "y", "t": "z"}}
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "f09_symmetric_k_param_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				j["k"] = "SYMMETRIC_SECRET"
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "f09_non_verify_key_ops_encrypt_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				j["key_ops"] = []string{"verify", "encrypt"}
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "r01_unicode_long_s_use_sig_alias_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				delete(j, "use")
				j["u\u017fe"] = "sig"
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "r01_unicode_long_s_key_ops_verify_alias_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				j["key_op\u017f"] = []string{"verify"}
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "r01_unicode_kelvin_kid_alias_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				delete(j, "kid")
				j["\u212aid"] = "alias-k"
				b, _ := json.Marshal(map[string]any{"keys": []any{j}})
				return string(b)
			}(),
		},
		{
			name: "r01_unicode_kelvin_keys_root_alias_rejected",
			body: func() string {
				j := rsaToJWK("alias-k", &k1.PublicKey)
				b, _ := json.Marshal(map[string]any{"keys": []any{j}, "\u212aeys": []any{j}})
				return string(b)
			}(),
		},
	}
	for _, tc := range badDocs {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			ks, err := authjwt.NewJWKSKeySet(authjwt.JWKSConfig{
				Endpoint:           srv.URL + "/.well-known/jwks.json",
				Timeout:            2 * time.Second,
				CacheTTL:           5 * time.Minute,
				MinRefreshInterval: 5 * time.Second,
				MaxResponseBytes:   65536,
			}, srv.Client())
			if err != nil {
				t.Fatalf("NewJWKSKeySet: %v", err)
			}
			if _, err := ks.ResolveKey(context.Background(), "alias-k", "RS256"); !errors.Is(err, application.ErrUnauthenticated) {
				t.Fatalf("%s: err = %v, want ErrUnauthenticated", tc.name, err)
			}
		})
	}

	// F09 positive: canonical JWK with legitimate non-ambiguous extension fields (e.g. x5t, x5t#S256, key_ops=["verify"]) succeeds.
	t.Run("f09_canonical_jwk_with_extension_fields_accepted", func(t *testing.T) {
		j := rsaToJWK("ext-k", &k1.PublicKey)
		j["key_ops"] = []string{"verify"}
		j["x5t"] = "demo-thumbprint"
		j["x5t#S256"] = "demo-sha256-thumbprint"
		j["custom_ext"] = "allowed"
		body, _ := json.Marshal(map[string]any{"keys": []any{j}})

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
		}))
		defer srv.Close()

		ks, err := authjwt.NewJWKSKeySet(authjwt.JWKSConfig{
			Endpoint:           srv.URL + "/.well-known/jwks.json",
			Timeout:            2 * time.Second,
			CacheTTL:           5 * time.Minute,
			MinRefreshInterval: 5 * time.Second,
			MaxResponseBytes:   65536,
		}, srv.Client())
		if err != nil {
			t.Fatalf("NewJWKSKeySet: %v", err)
		}
		if _, err := ks.ResolveKey(context.Background(), "ext-k", "RS256"); err != nil {
			t.Fatalf("canonical JWK with extension fields failed: %v", err)
		}
	})
}

func TestJWKSRefreshCoordinationCooldownCancellationAndExpiry(t *testing.T) {
	k1, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	currentTime := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return currentTime
	}
	advance := func(d time.Duration) {
		mu.Lock()
		currentTime = currentTime.Add(d)
		mu.Unlock()
	}

	var rotated atomic.Bool
	var failServer atomic.Bool
	var fetchCount atomic.Int32
	blockFetch := make(chan struct{})
	fetchStarted := make(chan struct{}, 16)
	var gateEnabled atomic.Bool

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetchCount.Add(1)
		if gateEnabled.Load() {
			fetchStarted <- struct{}{}
			<-blockFetch
		}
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

	// F03: Zero refresh interval MUST be rejected.
	if _, err := authjwt.NewJWKSKeySet(authjwt.JWKSConfig{
		Endpoint:           srv.URL + "/.well-known/jwks.json",
		Timeout:            2 * time.Second,
		CacheTTL:           5 * time.Minute,
		MinRefreshInterval: 0,
		MaxResponseBytes:   65536,
	}, srv.Client()); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("zero MinRefreshInterval err = %v, want ErrInvalidConfig", err)
	}

	ks, err := authjwt.NewJWKSKeySet(authjwt.JWKSConfig{
		Endpoint:           srv.URL + "/.well-known/jwks.json",
		Timeout:            2 * time.Second,
		CacheTTL:           5 * time.Minute,
		MinRefreshInterval: 15 * time.Second,
		MaxResponseBytes:   65536,
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewJWKSKeySet: %v", err)
	}
	ks.WithClock(nowFn)

	// 1. Concurrent cold-cache callers + waiting caller cancellation.
	gateEnabled.Store(true)
	const callers = 8
	var wg sync.WaitGroup
	errs := make([]error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = ks.ResolveKey(context.Background(), "k1", "RS256")
		}(i)
	}
	// Wait until the single refresh request reaches the server.
	<-fetchStarted

	// A waiting caller with a canceled context MUST unblock immediately while refresh is in flight.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancelDone := make(chan error, 1)
	go func() {
		_, err := ks.ResolveKey(cancelCtx, "k1", "RS256")
		cancelDone <- err
	}()
	cancel()
	if err := <-cancelDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting canceled caller err = %v, want context.Canceled", err)
	}

	// Release the single inflight fetch; all 8 cold-cache callers share 1 fetch.
	gateEnabled.Store(false)
	close(blockFetch)
	wg.Wait()
	for i, e := range errs {
		if e != nil {
			t.Fatalf("cold-cache caller %d failed: %v", i, e)
		}
	}
	if got := fetchCount.Load(); got != 1 {
		t.Fatalf("concurrent cold-cache fetchCount = %d, want 1", got)
	}

	// 2. Concurrent unknown-kid requests during cooldown trigger 0 extra fetches.
	var wgUnknown sync.WaitGroup
	for i := 0; i < 6; i++ {
		wgUnknown.Add(1)
		go func() {
			defer wgUnknown.Done()
			if _, err := ks.ResolveKey(context.Background(), "k2", "RS256"); !errors.Is(err, application.ErrUnauthenticated) {
				t.Errorf("unknown kid during cooldown err = %v, want ErrUnauthenticated", err)
			}
		}()
	}
	wgUnknown.Wait()
	if got := fetchCount.Load(); got != 1 {
		t.Fatalf("unknown kid during cooldown fetchCount = %d, want 1", got)
	}

	// 3. Advance past cooldown (15s) and rotate key: single refresh loads k2.
	rotated.Store(true)
	advance(16 * time.Second)
	var wgRotate sync.WaitGroup
	for i := 0; i < 6; i++ {
		wgRotate.Add(1)
		go func() {
			defer wgRotate.Done()
			if _, err := ks.ResolveKey(context.Background(), "k2", "RS256"); err != nil {
				t.Errorf("rotated k2 resolve failed: %v", err)
			}
		}()
	}
	wgRotate.Wait()
	if got := fetchCount.Load(); got != 2 {
		t.Fatalf("post-rotation fetchCount = %d, want 2", got)
	}

	// 4. Expire cache (>5m) while upstream fails: MUST fail closed (no stale k1 fallback)
	// AND failure cooldown MUST prevent repeated serial upstream hits.
	failServer.Store(true)
	advance(6 * time.Minute)
	if _, err := ks.ResolveKey(context.Background(), "k1", "RS256"); !errors.Is(err, application.ErrUnauthenticated) {
		t.Fatalf("expired cache + failed refresh err = %v, want ErrUnauthenticated", err)
	}
	if got := fetchCount.Load(); got != 3 {
		t.Fatalf("expired cache failed fetchCount = %d, want 3", got)
	}
	// Multiple immediate callers during failure cooldown MUST NOT trigger new fetches or return stale k1.
	for i := 0; i < 5; i++ {
		if _, err := ks.ResolveKey(context.Background(), "k1", "RS256"); !errors.Is(err, application.ErrUnauthenticated) {
			t.Fatalf("failure cooldown caller %d err = %v, want ErrUnauthenticated", i, err)
		}
	}
	if got := fetchCount.Load(); got != 3 {
		t.Fatalf("failure cooldown fetchCount = %d, want 3 (no retry storm)", got)
	}

	// 5. Upstream recovers and cooldown expires -> refresh succeeds and k1 resolves again.
	failServer.Store(false)
	advance(16 * time.Second)
	if _, err := ks.ResolveKey(context.Background(), "k1", "RS256"); err != nil {
		t.Fatalf("post-outage recovery failed: %v", err)
	}
	if got := fetchCount.Load(); got != 4 {
		t.Fatalf("post-recovery fetchCount = %d, want 4", got)
	}
}
