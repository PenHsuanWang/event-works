// Package authjwt implements EventWorks' JWT Bearer authentication adapter
// and bounded RFC 7517 JWKS key resolution, confining github.com/golang-jwt/jwt/v5
// inside this owning inbound adapter boundary.
package authjwt

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const minJWKSRefreshInterval = 1 * time.Second

var errJWKSRedirectForbidden = errors.New("jwks redirects are forbidden")

// KeySet resolves trusted public verification keys by key identifier (kid) and
// expected JWT signing algorithm.
type KeySet interface {
	ResolveKey(ctx context.Context, kid, alg string) (crypto.PublicKey, error)
}

// KeyEntry pairs a trusted public key with an optional pinned JWT algorithm.
type KeyEntry struct {
	Key crypto.PublicKey
	Alg string
}

// StaticKeySet is an immutable in-memory KeySet for pinned keys and isolated tests.
type StaticKeySet struct {
	keys map[string]KeyEntry
}

// NewStaticKeySet validates and freezes a StaticKeySet.
func NewStaticKeySet(keys map[string]KeyEntry) (*StaticKeySet, error) {
	if len(keys) == 0 {
		return nil, fmt.Errorf("static key set must not be empty: %w", application.ErrInvalidConfig)
	}
	copied := make(map[string]KeyEntry, len(keys))
	for kid, entry := range keys {
		if kid == "" || entry.Key == nil {
			return nil, fmt.Errorf("invalid static key entry %q: %w", kid, application.ErrInvalidConfig)
		}
		copied[kid] = entry
	}
	return &StaticKeySet{keys: copied}, nil
}

// NewStaticKeySetFromJWKSJSON parses a strict RFC 7517 public JWKS JSON document
// (enforcing duplicate-key, case-alias, and private-key rejection) into a StaticKeySet.
func NewStaticKeySetFromJWKSJSON(raw []byte) (*StaticKeySet, error) {
	keys, err := parseJWKS(raw)
	if err != nil {
		return nil, fmt.Errorf("parse static jwks: %v: %w", err, application.ErrInvalidConfig)
	}
	return NewStaticKeySet(keys)
}

// ResolveKey looks up a pinned public key by kid and checks algorithm compatibility.
func (s *StaticKeySet) ResolveKey(ctx context.Context, kid, alg string) (crypto.PublicKey, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if s == nil {
		return nil, application.ErrUnauthenticated
	}
	entry, ok := s.keys[kid]
	if !ok {
		return nil, fmt.Errorf("unknown key id: %w", application.ErrUnauthenticated)
	}
	if entry.Alg != "" && entry.Alg != alg {
		return nil, fmt.Errorf("key algorithm mismatch: %w", application.ErrUnauthenticated)
	}
	if err := verifyKeyMatchesAlg(entry.Key, alg); err != nil {
		return nil, err
	}
	return entry.Key, nil
}

// JWKSConfig holds module-local bounded HTTPS JWKS resolver settings.
// Bootstrap maps validated configuration values into this struct.
type JWKSConfig struct {
	Endpoint           string
	Timeout            time.Duration
	CacheTTL           time.Duration
	MinRefreshInterval time.Duration
	MaxResponseBytes   int64
}

// Validate enforces fail-closed HTTPS, safe non-zero cooldown, and bounded fetch/cache settings.
func (c JWKSConfig) Validate() error {
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("JWKSConfig.Endpoint must be a valid https URL")
	}
	if c.Timeout <= 0 || c.Timeout > 30*time.Second {
		return fmt.Errorf("JWKSConfig.Timeout must be between 1ns and 30s")
	}
	if c.CacheTTL <= 0 || c.CacheTTL > 24*time.Hour {
		return fmt.Errorf("JWKSConfig.CacheTTL must be between 1ns and 24h")
	}
	if c.MinRefreshInterval < minJWKSRefreshInterval || c.MinRefreshInterval > c.CacheTTL {
		return fmt.Errorf("JWKSConfig.MinRefreshInterval must be between %s and CacheTTL", minJWKSRefreshInterval)
	}
	if c.MaxResponseBytes < 1024 || c.MaxResponseBytes > 4<<20 {
		return fmt.Errorf("JWKSConfig.MaxResponseBytes must be between 1024 and 4MiB")
	}
	return nil
}

type jwksRefreshCall struct {
	done chan struct{}
	err  error
}

// JWKSKeySet fetches and caches trusted public keys from an approved HTTPS JWKS
// endpoint with:
//   - fail-closed redirect rejection (no redirects followed),
//   - verified TLS (InsecureSkipVerify rejected),
//   - bounded request timeout and response size,
//   - at most one active refresh (mutex never held across network I/O),
//   - cancellable waiting callers,
//   - separate lastSuccess vs lastAttempt cooldown tracking for both success and failure,
//   - fail-closed expiry (no indefinite stale-key fallback).
type JWKSKeySet struct {
	endpoint           string
	client             *http.Client
	timeout            time.Duration
	cacheTTL           time.Duration
	minRefreshInterval time.Duration
	maxResponseBytes   int64
	now                func() time.Time

	mu          sync.Mutex
	keys        map[string]KeyEntry
	lastSuccess time.Time
	lastAttempt time.Time
	inflight    *jwksRefreshCall
}

// NewJWKSKeySet constructs a bounded HTTPS JWKS key resolver from validated config.
// The caller's httpClient is shallow-copied (never mutated) and always wrapped with
// a fail-closed redirect policy rejecting all HTTP redirects.
func NewJWKSKeySet(cfg JWKSConfig, httpClient *http.Client) (*JWKSKeySet, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", application.ErrInvalidConfig, err)
	}

	var clientCopy http.Client
	if httpClient == nil {
		clientCopy = http.Client{
			Timeout: cfg.Timeout,
		}
	} else {
		if tr, ok := httpClient.Transport.(*http.Transport); ok && tr != nil && tr.TLSClientConfig != nil && tr.TLSClientConfig.InsecureSkipVerify {
			return nil, fmt.Errorf("insecure TLS skip verify is forbidden: %w", application.ErrInvalidConfig)
		}
		// Shallow-copy without mutating caller-owned *http.Client; enforce fail-closed redirect and timeout.
		clientCopy = *httpClient
		if clientCopy.Timeout <= 0 || clientCopy.Timeout > cfg.Timeout {
			clientCopy.Timeout = cfg.Timeout
		}
	}
	clientCopy.CheckRedirect = func(*http.Request, []*http.Request) error {
		return errJWKSRedirectForbidden
	}

	return &JWKSKeySet{
		endpoint:           cfg.Endpoint,
		client:             &clientCopy,
		timeout:            cfg.Timeout,
		cacheTTL:           cfg.CacheTTL,
		minRefreshInterval: cfg.MinRefreshInterval,
		maxResponseBytes:   cfg.MaxResponseBytes,
		now:                time.Now,
	}, nil
}

// WithClock overrides the clock used for cache TTL and refresh cooldown checks
// (primarily for deterministic testing without sleeps).
func (j *JWKSKeySet) WithClock(now func() time.Time) *JWKSKeySet {
	if j == nil || now == nil {
		return j
	}
	j.mu.Lock()
	j.now = now
	j.mu.Unlock()
	return j
}

// ResolveKey returns a cached public key or joins/initiates a single bounded refresh
// without holding the state mutex across network I/O. Waiting callers honor ctx cancellation.
func (j *JWKSKeySet) ResolveKey(ctx context.Context, kid, alg string) (crypto.PublicKey, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if j == nil || kid == "" {
		return nil, application.ErrUnauthenticated
	}

	j.mu.Lock()
	now := j.now()
	cacheFresh := !j.lastSuccess.IsZero() && now.Sub(j.lastSuccess) < j.cacheTTL

	if cacheFresh {
		if entry, ok := j.keys[kid]; ok {
			j.mu.Unlock()
			return validateResolvedEntry(entry, alg)
		}
		// Unknown kid while cache is fresh: allow refresh only if cooldown elapsed or refresh already inflight.
		if j.inflight == nil && !j.lastAttempt.IsZero() && now.Sub(j.lastAttempt) < j.minRefreshInterval {
			j.mu.Unlock()
			return nil, fmt.Errorf("unknown key id: %w", application.ErrUnauthenticated)
		}
	} else {
		// Cache cold or expired: never serve stale expired keys; respect failure cooldown.
		if j.inflight == nil && !j.lastAttempt.IsZero() && now.Sub(j.lastAttempt) < j.minRefreshInterval {
			j.mu.Unlock()
			return nil, fmt.Errorf("jwks refresh cooldown active: %w", application.ErrUnauthenticated)
		}
	}

	call := j.inflight
	if call == nil {
		call = &jwksRefreshCall{done: make(chan struct{})}
		j.inflight = call
		j.lastAttempt = now
		go j.runSingleRefresh(call)
	}
	j.mu.Unlock()

	// Wait for the single bounded refresh without holding j.mu; honor caller context cancellation.
	if ctx != nil {
		select {
		case <-call.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	} else {
		<-call.done
	}

	if call.err != nil {
		return nil, call.err
	}

	j.mu.Lock()
	afterNow := j.now()
	stillFresh := !j.lastSuccess.IsZero() && afterNow.Sub(j.lastSuccess) < j.cacheTTL
	entry, ok := j.keys[kid]
	j.mu.Unlock()

	if !stillFresh || !ok {
		return nil, fmt.Errorf("unknown key id: %w", application.ErrUnauthenticated)
	}
	return validateResolvedEntry(entry, alg)
}

func (j *JWKSKeySet) runSingleRefresh(call *jwksRefreshCall) {
	defer close(call.done)

	parsed, err := j.fetchAndParse()

	j.mu.Lock()
	completedAt := j.now()
	j.lastAttempt = completedAt
	if err == nil {
		j.keys = parsed
		j.lastSuccess = completedAt
	}
	call.err = err
	j.inflight = nil
	j.mu.Unlock()
}

func (j *JWKSKeySet) fetchAndParse() (map[string]KeyEntry, error) {
	reqCtx, cancel := context.WithTimeout(context.Background(), j.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, j.endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("jwks request build failed: %w", application.ErrUnauthenticated)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := j.client.Do(req)
	if err != nil {
		if errors.Is(err, errJWKSRedirectForbidden) {
			return nil, fmt.Errorf("jwks redirect rejected: %w", application.ErrUnauthenticated)
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("jwks fetch timeout/canceled: %w", application.ErrUnauthenticated)
		}
		return nil, fmt.Errorf("jwks fetch failed: %w", application.ErrUnauthenticated)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("jwks fetch unexpected status: %w", application.ErrUnauthenticated)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, j.maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("jwks read failed: %w", application.ErrUnauthenticated)
	}
	if int64(len(raw)) > j.maxResponseBytes {
		return nil, fmt.Errorf("jwks response exceeds max size: %w", application.ErrUnauthenticated)
	}

	parsed, err := parseJWKS(raw)
	if err != nil {
		return nil, fmt.Errorf("jwks parse failed: %w", application.ErrUnauthenticated)
	}
	return parsed, nil
}

func validateResolvedEntry(entry KeyEntry, alg string) (crypto.PublicKey, error) {
	if entry.Alg != "" && entry.Alg != alg {
		return nil, fmt.Errorf("key algorithm mismatch: %w", application.ErrUnauthenticated)
	}
	if err := verifyKeyMatchesAlg(entry.Key, alg); err != nil {
		return nil, err
	}
	return entry.Key, nil
}

// canonicalJWKSecurityFields lists RFC 7517/7518 lowercase security-relevant
// JWK parameter names whose ASCII/Unicode case-folded aliases (e.g. "KID",
// "u\u017fe", "key_op\u017f", "\u212aid") must be rejected.
var canonicalJWKSecurityFields = []string{
	"kty", "use", "key_ops", "kid", "alg",
	"n", "e", "crv", "x", "y",
	"d", "p", "q", "dp", "dq", "qi", "oth", "k",
}

// forbiddenPrivateJWKFields lists RFC 7518 private/symmetric key parameters that
// must never appear in a public JWKS document.
var forbiddenPrivateJWKFields = []string{
	"d", "p", "q", "dp", "dq", "qi", "oth", "k",
}

func matchesCaseFoldedAlias(field string, canonicals []string) (string, bool) {
	for _, c := range canonicals {
		if strings.EqualFold(field, c) {
			return c, true
		}
	}
	return "", false
}

func decodeExactStringField(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", fmt.Errorf("invalid string field %q", name)
	}
	return s, nil
}

func decodeExactStringSliceField(fields map[string]json.RawMessage, name string) ([]string, error) {
	raw, ok := fields[name]
	if !ok {
		return nil, nil
	}
	var out []string
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("invalid string slice field %q", name)
	}
	return out, nil
}

type jwkRaw struct {
	Kty    string
	Use    string
	KeyOps []string
	Kid    string
	Alg    string
	// RSA public parameters
	N string
	E string
	// EC / OKP public parameters
	Crv string
	X   string
	Y   string
}

func parseJWKS(raw []byte) (map[string]KeyEntry, error) {
	if err := application.ValidateJSONObject(context.Background(), raw); err != nil {
		return nil, errors.New("invalid jwks json object")
	}

	// Enforce exact lowercase "keys" root field; reject ASCII and Unicode case-folded aliases (e.g. "KEYS", "\u212aeys").
	var root map[string]json.RawMessage
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, err
	}
	for k := range root {
		if strings.EqualFold(k, "keys") && k != "keys" {
			return nil, errors.New("ambiguous case-folded keys field in jwks")
		}
	}
	rawKeys, ok := root["keys"]
	if !ok {
		return nil, errors.New("missing keys array in jwks")
	}
	var rawKeyItems []json.RawMessage
	if err := json.Unmarshal(rawKeys, &rawKeyItems); err != nil {
		return nil, err
	}
	if len(rawKeyItems) == 0 {
		return nil, errors.New("empty jwks key set")
	}

	out := make(map[string]KeyEntry, len(rawKeyItems))
	seenKids := make(map[string]struct{}, len(rawKeyItems))
	for _, item := range rawKeyItems {
		var rawFields map[string]json.RawMessage
		if err := json.Unmarshal(item, &rawFields); err != nil {
			return nil, errors.New("invalid jwk object")
		}
		for field := range rawFields {
			if canonical, matched := matchesCaseFoldedAlias(field, canonicalJWKSecurityFields); matched && field != canonical {
				return nil, fmt.Errorf("ambiguous case-folded jwk field %q", field)
			}
			if _, isForbidden := matchesCaseFoldedAlias(field, forbiddenPrivateJWKFields); isForbidden {
				return nil, fmt.Errorf("private or symmetric jwk parameter %q is forbidden in public jwks", field)
			}
		}

		// Extract canonical fields by exact key lookup (never struct-tag case-folded decoding).
		var k jwkRaw
		var err error
		if k.Kty, err = decodeExactStringField(rawFields, "kty"); err != nil {
			return nil, err
		}
		if k.Use, err = decodeExactStringField(rawFields, "use"); err != nil {
			return nil, err
		}
		if k.KeyOps, err = decodeExactStringSliceField(rawFields, "key_ops"); err != nil {
			return nil, err
		}
		if k.Kid, err = decodeExactStringField(rawFields, "kid"); err != nil {
			return nil, err
		}
		if k.Alg, err = decodeExactStringField(rawFields, "alg"); err != nil {
			return nil, err
		}
		if k.N, err = decodeExactStringField(rawFields, "n"); err != nil {
			return nil, err
		}
		if k.E, err = decodeExactStringField(rawFields, "e"); err != nil {
			return nil, err
		}
		if k.Crv, err = decodeExactStringField(rawFields, "crv"); err != nil {
			return nil, err
		}
		if k.X, err = decodeExactStringField(rawFields, "x"); err != nil {
			return nil, err
		}
		if k.Y, err = decodeExactStringField(rawFields, "y"); err != nil {
			return nil, err
		}

		if k.Kid == "" {
			continue
		}
		if _, dup := seenKids[k.Kid]; dup {
			return nil, errors.New("duplicate kid in jwks document")
		}
		seenKids[k.Kid] = struct{}{}

		if k.Use != "" && k.Use != "sig" {
			continue
		}
		if len(k.KeyOps) > 0 {
			// Public signing-key profile: key_ops may contain only "verify".
			if !slices.Contains(k.KeyOps, "verify") {
				continue
			}
			for _, op := range k.KeyOps {
				if op != "verify" {
					return nil, fmt.Errorf("non-verify key_ops %q forbidden in public signing jwks", op)
				}
			}
		}
		pub, err := parseJWKPublicKey(k)
		if err != nil {
			continue
		}
		if k.Alg != "" {
			if err := verifyKeyMatchesAlg(pub, k.Alg); err != nil {
				return nil, errors.New("jwk alg incompatible with key type")
			}
		}
		out[k.Kid] = KeyEntry{Key: pub, Alg: k.Alg}
	}
	if len(out) == 0 {
		return nil, errors.New("no usable signing keys in jwks")
	}
	return out, nil
}

func parseJWKPublicKey(k jwkRaw) (crypto.PublicKey, error) {
	switch k.Kty {
	case "RSA":
		nBytes, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil || len(nBytes) == 0 {
			return nil, errors.New("invalid rsa n")
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil || len(eBytes) == 0 || len(eBytes) > 8 {
			return nil, errors.New("invalid rsa e")
		}
		var e int
		for _, b := range eBytes {
			e = (e << 8) | int(b)
		}
		if e < 3 {
			return nil, errors.New("invalid rsa exponent")
		}
		pub := &rsa.PublicKey{
			N: new(big.Int).SetBytes(nBytes),
			E: e,
		}
		if pub.N.BitLen() < 2048 {
			return nil, errors.New("rsa key size too small")
		}
		return pub, nil

	case "EC":
		var curve elliptic.Curve
		switch k.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return nil, errors.New("unsupported ec curve")
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil || len(xBytes) == 0 {
			return nil, errors.New("invalid ec x")
		}
		yBytes, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil || len(yBytes) == 0 {
			return nil, errors.New("invalid ec y")
		}
		x := new(big.Int).SetBytes(xBytes)
		y := new(big.Int).SetBytes(yBytes)
		if !curve.IsOnCurve(x, y) {
			return nil, errors.New("ec point not on curve")
		}
		return &ecdsa.PublicKey{Curve: curve, X: x, Y: y}, nil

	case "OKP":
		if k.Crv != "Ed25519" {
			return nil, errors.New("unsupported okp curve")
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil || len(xBytes) != ed25519.PublicKeySize {
			return nil, errors.New("invalid ed25519 key")
		}
		return ed25519.PublicKey(xBytes), nil

	default:
		return nil, errors.New("unsupported jwk key type")
	}
}

func verifyKeyMatchesAlg(key crypto.PublicKey, alg string) error {
	switch alg {
	case "RS256", "RS384", "RS512":
		if _, ok := key.(*rsa.PublicKey); ok {
			return nil
		}
	case "ES256":
		if pub, ok := key.(*ecdsa.PublicKey); ok && pub.Curve == elliptic.P256() {
			return nil
		}
	case "ES384":
		if pub, ok := key.(*ecdsa.PublicKey); ok && pub.Curve == elliptic.P384() {
			return nil
		}
	case "ES512":
		if pub, ok := key.(*ecdsa.PublicKey); ok && pub.Curve == elliptic.P521() {
			return nil
		}
	case "EdDSA":
		if _, ok := key.(ed25519.PublicKey); ok {
			return nil
		}
	}
	return fmt.Errorf("public key incompatible with algorithm %q: %w", alg, application.ErrUnauthenticated)
}
