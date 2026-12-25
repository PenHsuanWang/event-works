package telemetry

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const (
	// MinDiagnosticTokenBytes enforces minimum entropy length for static diagnostic bearer tokens.
	MinDiagnosticTokenBytes = 32
	// MaxPprofSeconds caps CPU/trace/delta profiling duration on the protected diagnostic listener (Decision W / F06).
	MaxPprofSeconds = 30
	// MaxPprofDebug caps pprof debug verbosity level (0..2) on named profile handlers (F06).
	MaxPprofDebug = 2
)

// DiagnosticsServerConfig configures the separate protected diagnostic HTTP listener (Decision W).
// Never mounts /metrics or /debug/pprof/* on the public business listener or http.DefaultServeMux.
type DiagnosticsServerConfig struct {
	Addr                         string
	AllowUnauthenticatedLoopback bool
	AuthToken                    string
	TLSCertFile                  string
	TLSKeyFile                   string
	EnablePprof                  bool
	MetricsHandler               http.Handler
}

// Validate enforces Decision W transport and access-control invariants:
//   - Empty Addr means disabled.
//   - Non-loopback binds strictly require BOTH TLS cert/key AND a >= 32-byte AuthToken
//     (plaintext non-loopback HTTP is rejected even with a Bearer token).
//   - Loopback binds require either a >= 32-byte AuthToken or AllowUnauthenticatedLoopback=true.
//   - EnablePprof=true strictly requires a >= 32-byte AuthToken EVEN on loopback.
func (c DiagnosticsServerConfig) Validate() error {
	addr := strings.TrimSpace(c.Addr)
	if addr == "" {
		return nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("diagnostics.addr must be host:port: %w", application.ErrInvalidConfig)
	}
	loopback := isLoopbackHost(host)
	hasToken := len(c.AuthToken) > 0
	if hasToken && len(c.AuthToken) < MinDiagnosticTokenBytes {
		return fmt.Errorf("diagnostics auth token must be at least %d bytes: %w", MinDiagnosticTokenBytes, application.ErrInvalidConfig)
	}
	hasTLS := strings.TrimSpace(c.TLSCertFile) != "" || strings.TrimSpace(c.TLSKeyFile) != ""
	if hasTLS && (strings.TrimSpace(c.TLSCertFile) == "" || strings.TrimSpace(c.TLSKeyFile) == "") {
		return fmt.Errorf("diagnostics TLS requires both tls_cert_file and tls_key_file: %w", application.ErrInvalidConfig)
	}
	if !loopback {
		if !hasTLS || !hasToken {
			return fmt.Errorf("non-loopback diagnostics listener requires BOTH TLS and a >= %d-byte auth token: %w",
				MinDiagnosticTokenBytes, application.ErrInvalidConfig)
		}
		if c.AllowUnauthenticatedLoopback {
			return fmt.Errorf("allow_unauthenticated_loopback cannot be used with non-loopback diagnostics.addr: %w", application.ErrInvalidConfig)
		}
	} else {
		if !hasToken && !c.AllowUnauthenticatedLoopback {
			return fmt.Errorf("loopback diagnostics listener requires auth token or explicit allow_unauthenticated_loopback=true: %w", application.ErrInvalidConfig)
		}
	}
	if c.EnablePprof && !hasToken {
		return fmt.Errorf("diagnostics enable_pprof requires a >= %d-byte auth token even on loopback: %w",
			MinDiagnosticTokenBytes, application.ErrInvalidConfig)
	}
	if c.MetricsHandler == nil {
		return fmt.Errorf("diagnostics requires non-nil MetricsHandler: %w", application.ErrInvalidConfig)
	}
	return nil
}

// DiagnosticsServer wraps the dedicated protected diagnostics listener.
type DiagnosticsServer struct {
	server       *http.Server
	useTLS       bool
	hasAuthToken bool
}

type pprofParamPolicy struct {
	allowSeconds bool
	allowDebug   bool
}

// NewDiagnosticsServer validates configuration, eagerly loads and validates any
// configured TLS certificate/key pair BEFORE startup activation (F03), and builds
// a dedicated http.ServeMux with bounded timeouts, constant-time bearer auth, and
// strictly allowlisted concurrency/duration-capped pprof endpoints (F06).
func NewDiagnosticsServer(cfg DiagnosticsServerConfig) (*DiagnosticsServer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.Addr) == "" {
		return nil, nil
	}

	useTLS := strings.TrimSpace(cfg.TLSCertFile) != ""
	var tlsCfg *tls.Config
	if useTLS {
		pair, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("load diagnostics TLS key pair: %w", application.ErrInvalidConfig)
		}
		tlsCfg = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{pair},
		}
	}

	mux := http.NewServeMux()
	hasToken := len(cfg.AuthToken) > 0
	metricsHandler := cfg.MetricsHandler
	if hasToken {
		metricsHandler = requireStaticBearer(cfg.AuthToken, metricsHandler)
	}
	mux.Handle("GET /metrics", noStoreMiddleware(metricsHandler))

	if cfg.EnablePprof {
		pprofSem := make(chan struct{}, 1)
		wrapPprof := func(next http.Handler, policy pprofParamPolicy) http.Handler {
			return noStoreMiddleware(requireStaticBearer(cfg.AuthToken, boundPprof(pprofSem, policy, next)))
		}
		// F06: Exact root match "{$}" prevents subtree routing from bypassing restrictions
		// via pprof.Index dynamic runtime/pprof.Lookup dispatch. /debug/pprof/cmdline is
		// intentionally omitted to avoid disclosing process command-line flags/paths.
		mux.Handle("GET /debug/pprof/{$}", wrapPprof(http.HandlerFunc(pprof.Index), pprofParamPolicy{}))
		mux.Handle("GET /debug/pprof/profile", wrapPprof(http.HandlerFunc(pprof.Profile), pprofParamPolicy{allowSeconds: true}))
		mux.Handle("GET /debug/pprof/trace", wrapPprof(http.HandlerFunc(pprof.Trace), pprofParamPolicy{allowSeconds: true}))
		mux.Handle("GET /debug/pprof/symbol", wrapPprof(http.HandlerFunc(pprof.Symbol), pprofParamPolicy{}))
		for _, prof := range []string{"heap", "goroutine", "allocs", "block", "mutex", "threadcreate"} {
			mux.Handle("GET /debug/pprof/"+prof, wrapPprof(pprof.Handler(prof), pprofParamPolicy{
				allowSeconds: true,
				allowDebug:   true,
			}))
		}
	}

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      35 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	return &DiagnosticsServer{
		server:       srv,
		useTLS:       useTLS,
		hasAuthToken: hasToken,
	}, nil
}

// ValidateListener verifies that the actual effective bound listener satisfies the
// Decision W exposure policy (non-loopback or unspecified interfaces strictly require
// BOTH TLS and a >= 32-byte Bearer auth token) (F03).
func (d *DiagnosticsServer) ValidateListener(ln net.Listener) error {
	if d == nil || d.server == nil {
		return nil
	}
	if ln == nil || ln.Addr() == nil {
		return fmt.Errorf("diagnostics listener is nil: %w", application.ErrInvalidConfig)
	}
	var host string
	if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok && tcpAddr.IP != nil {
		if !tcpAddr.IP.IsLoopback() {
			if !d.useTLS || !d.hasAuthToken {
				return fmt.Errorf("effective non-loopback diagnostics listener requires BOTH TLS and auth token: %w", application.ErrInvalidConfig)
			}
		}
		return nil
	}
	var err error
	host, _, err = net.SplitHostPort(ln.Addr().String())
	if err != nil || !isLoopbackHost(host) {
		if !d.useTLS || !d.hasAuthToken {
			return fmt.Errorf("effective non-loopback diagnostics listener requires BOTH TLS and auth token: %w", application.ErrInvalidConfig)
		}
	}
	return nil
}

// Handler exposes the dedicated ServeMux for isolated unit tests.
func (d *DiagnosticsServer) Handler() http.Handler {
	if d == nil || d.server == nil {
		return nil
	}
	return d.server.Handler
}

// Serve verifies effective listener exposure policy and accepts connections until Shutdown.
func (d *DiagnosticsServer) Serve(ln net.Listener) error {
	if d == nil || d.server == nil {
		return nil
	}
	if err := d.ValidateListener(ln); err != nil {
		return err
	}
	if d.useTLS {
		// Certificate pair was eagerly validated and loaded into server.TLSConfig in NewDiagnosticsServer.
		return d.server.ServeTLS(ln, "", "")
	}
	return d.server.Serve(ln)
}

// Shutdown gracefully drains the diagnostics listener within ctx.
func (d *DiagnosticsServer) Shutdown(ctx context.Context) error {
	if d == nil || d.server == nil {
		return nil
	}
	return d.server.Shutdown(ctx)
}

// Close immediately closes the diagnostics listener and active connections as a bounded fallback.
func (d *DiagnosticsServer) Close() error {
	if d == nil || d.server == nil {
		return nil
	}
	return d.server.Close()
}

func noStoreMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func requireStaticBearer(expectedToken string, next http.Handler) http.Handler {
	expected := []byte(expectedToken)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vals := r.Header.Values("Authorization")
		if len(vals) != 1 || !strings.HasPrefix(vals[0], "Bearer ") {
			writeDiagError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "diagnostic authentication required")
			return
		}
		got := []byte(strings.TrimPrefix(vals[0], "Bearer "))
		if subtle.ConstantTimeCompare(got, expected) != 1 {
			writeDiagError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "invalid diagnostic credential")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func boundPprof(sem chan struct{}, policy pprofParamPolicy, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := validatePprofQuery(r.URL.Query(), policy); err != nil {
			writeDiagError(w, http.StatusBadRequest, "INVALID_QUERY", err.Error())
			return
		}
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		default:
			writeDiagError(w, http.StatusTooManyRequests, "DIAGNOSTICS_BUSY", "another profiling capture is already in progress")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func validatePprofQuery(vals map[string][]string, policy pprofParamPolicy) error {
	for k, v := range vals {
		if len(v) != 1 {
			return fmt.Errorf("duplicate pprof query parameter %q", k)
		}
		switch k {
		case "seconds":
			if !policy.allowSeconds {
				return fmt.Errorf("unsupported pprof query parameter %q", k)
			}
			secs, err := strconv.Atoi(v[0])
			if err != nil || secs < 1 || secs > MaxPprofSeconds {
				return fmt.Errorf("pprof seconds must be integer 1..%d", MaxPprofSeconds)
			}
		case "debug":
			if !policy.allowDebug {
				return fmt.Errorf("unsupported pprof query parameter %q", k)
			}
			dbg, err := strconv.Atoi(v[0])
			if err != nil || dbg < 0 || dbg > MaxPprofDebug {
				return fmt.Errorf("pprof debug must be integer 0..%d", MaxPprofDebug)
			}
		default:
			return fmt.Errorf("unsupported pprof query parameter %q", k)
		}
	}
	return nil
}

func writeDiagError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": msg})
}

func isLoopbackHost(host string) bool {
	h := strings.TrimSpace(strings.ToLower(host))
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}
