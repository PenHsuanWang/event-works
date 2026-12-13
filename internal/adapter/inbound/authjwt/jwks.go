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
	"sync"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
)

// JWKSConfig holds module-local bounded HTTPS JWKS resolver settings.
// Bootstrap maps validated configuration values into this struct.
type JWKSConfig struct {
	Endpoint           string
	Timeout            time.Duration
	CacheTTL           time.Duration
	MinRefreshInterval time.Duration
	MaxResponseBytes   int64
}

// Validate enforces fail-closed HTTPS and bounded fetch/cache settings.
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
	if c.MinRefreshInterval < 0 || c.MinRefreshInterval > c.CacheTTL {
		return fmt.Errorf("JWKSConfig.MinRefreshInterval must be between 0 and CacheTTL")
	}
	if c.MaxResponseBytes < 1024 || c.MaxResponseBytes > 4<<20 {
		return fmt.Errorf("JWKSConfig.MaxResponseBytes must be between 1024 and 4MiB")
	}
	return nil
}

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

// JWKSKeySet fetches and caches trusted public keys from an approved HTTPS JWKS
// endpoint with bounded timeout, bounded response size, TTL caching, and
// rate-limited unknown-kid refresh. It fails closed on fetch or parse errors.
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
	lastFetched time.Time
}

// NewJWKSKeySet constructs a bounded HTTPS JWKS key resolver from validated config.
// If httpClient is nil, a default TLS-verifying HTTP client with bounded timeout is used.
func NewJWKSKeySet(cfg JWKSConfig, httpClient *http.Client) (*JWKSKeySet, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", application.ErrInvalidConfig, err)
	}
	client := httpClient
	if client == nil {
		client = &http.Client{Timeout: cfg.Timeout}
	} else {
		if tr, ok := client.Transport.(*http.Transport); ok && tr != nil && tr.TLSClientConfig != nil && tr.TLSClientConfig.InsecureSkipVerify {
			return nil, fmt.Errorf("insecure TLS skip verify is forbidden: %w", application.ErrInvalidConfig)
		}
	}
	return &JWKSKeySet{
		endpoint:           cfg.Endpoint,
		client:             client,
		timeout:            cfg.Timeout,
		cacheTTL:           cfg.CacheTTL,
		minRefreshInterval: cfg.MinRefreshInterval,
		maxResponseBytes:   cfg.MaxResponseBytes,
		now:                time.Now,
	}, nil
}

// ResolveKey returns a cached public key or performs a bounded, mutex-coalesced
// refresh when cache is cold, expired, or an unknown kid arrives outside the
// minimum refresh cooldown window.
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
	defer j.mu.Unlock()

	now := j.now()
	cacheFresh := !j.lastFetched.IsZero() && now.Sub(j.lastFetched) < j.cacheTTL

	if cacheFresh {
		if entry, ok := j.keys[kid]; ok {
			if entry.Alg != "" && entry.Alg != alg {
				return nil, fmt.Errorf("key algorithm mismatch: %w", application.ErrUnauthenticated)
			}
			if err := verifyKeyMatchesAlg(entry.Key, alg); err != nil {
				return nil, err
			}
			return entry.Key, nil
		}
		// Unknown kid: allow bounded rotation refresh only if cooldown elapsed.
		if now.Sub(j.lastFetched) < j.minRefreshInterval {
			return nil, fmt.Errorf("unknown key id: %w", application.ErrUnauthenticated)
		}
	}

	if err := j.refreshLocked(ctx, now); err != nil {
		return nil, err
	}

	entry, ok := j.keys[kid]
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

func (j *JWKSKeySet) refreshLocked(ctx context.Context, now time.Time) error {
	reqCtx, cancel := context.WithTimeout(ctx, j.timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, j.endpoint, nil)
	if err != nil {
		return fmt.Errorf("jwks request build failed: %w", application.ErrUnauthenticated)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := j.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("jwks fetch timeout/canceled: %w", application.ErrUnauthenticated)
		}
		return fmt.Errorf("jwks fetch failed: %w", application.ErrUnauthenticated)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("jwks fetch unexpected status: %w", application.ErrUnauthenticated)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, j.maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("jwks read failed: %w", application.ErrUnauthenticated)
	}
	if int64(len(raw)) > j.maxResponseBytes {
		return fmt.Errorf("jwks response exceeds max size: %w", application.ErrUnauthenticated)
	}

	parsed, err := parseJWKS(raw)
	if err != nil {
		return fmt.Errorf("jwks parse failed: %w", application.ErrUnauthenticated)
	}

	j.keys = parsed
	j.lastFetched = now
	return nil
}

type jwksDocument struct {
	Keys []jwkRaw `json:"keys"`
}

type jwkRaw struct {
	Kty string `json:"kty"`
	Use string `json:"use"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	// RSA public parameters
	N string `json:"n"`
	E string `json:"e"`
	// EC / OKP public parameters
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func parseJWKS(raw []byte) (map[string]KeyEntry, error) {
	if !json.Valid(raw) {
		return nil, errors.New("invalid jwks json")
	}
	var doc jwksDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if len(doc.Keys) == 0 {
		return nil, errors.New("empty jwks key set")
	}
	out := make(map[string]KeyEntry, len(doc.Keys))
	for _, k := range doc.Keys {
		if k.Kid == "" {
			continue
		}
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		pub, err := parseJWKPublicKey(k)
		if err != nil {
			continue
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
