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
	// MaxPprofSeconds caps CPU/trace profiling duration on the protected diagnostic listener (Decision W).
	MaxPprofSeconds = 30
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
	server *http.Server
	useTLS bool
	cert   string
	key    string
}

// NewDiagnosticsServer validates configuration and builds a dedicated http.ServeMux
// with bounded timeouts, constant-time bearer auth, and concurrency/duration-capped pprof.
func NewDiagnosticsServer(cfg DiagnosticsServerConfig) (*DiagnosticsServer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.Addr) == "" {
		return nil, nil
	}

	mux := http.NewServeMux()
	requireAuthForMetrics := len(cfg.AuthToken) > 0
	metricsHandler := cfg.MetricsHandler
	if requireAuthForMetrics {
		metricsHandler = requireStaticBearer(cfg.AuthToken, metricsHandler)
	}
	mux.Handle("GET /metrics", noStoreMiddleware(metricsHandler))

	if cfg.EnablePprof {
		pprofSem := make(chan struct{}, 1)
		wrapPprof := func(next http.Handler, capSeconds bool) http.Handler {
			return noStoreMiddleware(requireStaticBearer(cfg.AuthToken, boundPprof(pprofSem, capSeconds, next)))
		}
		mux.Handle("GET /debug/pprof/", wrapPprof(http.HandlerFunc(pprof.Index), false))
		mux.Handle("GET /debug/pprof/cmdline", wrapPprof(http.HandlerFunc(pprof.Cmdline), false))
		mux.Handle("GET /debug/pprof/profile", wrapPprof(http.HandlerFunc(pprof.Profile), true))
		mux.Handle("GET /debug/pprof/symbol", wrapPprof(http.HandlerFunc(pprof.Symbol), false))
		mux.Handle("GET /debug/pprof/trace", wrapPprof(http.HandlerFunc(pprof.Trace), true))
		for _, prof := range []string{"heap", "goroutine", "allocs", "block", "mutex", "threadcreate"} {
			mux.Handle("GET /debug/pprof/"+prof, wrapPprof(pprof.Handler(prof), false))
		}
	}

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      35 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	useTLS := strings.TrimSpace(cfg.TLSCertFile) != ""
	if useTLS {
		srv.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return &DiagnosticsServer{
		server: srv,
		useTLS: useTLS,
		cert:   cfg.TLSCertFile,
		key:    cfg.TLSKeyFile,
	}, nil
}

// Handler exposes the dedicated ServeMux for isolated unit tests.
func (d *DiagnosticsServer) Handler() http.Handler {
	if d == nil || d.server == nil {
		return nil
	}
	return d.server.Handler
}

// Serve accepts connections on listener ln until Shutdown is called.
func (d *DiagnosticsServer) Serve(ln net.Listener) error {
	if d == nil || d.server == nil {
		return nil
	}
	if d.useTLS {
		return d.server.ServeTLS(ln, d.cert, d.key)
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

func boundPprof(sem chan struct{}, capSeconds bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if capSeconds && r.URL.Query().Has("seconds") {
			secs, err := strconv.Atoi(r.URL.Query().Get("seconds"))
			if err != nil || secs < 1 || secs > MaxPprofSeconds {
				writeDiagError(w, http.StatusBadRequest, "INVALID_QUERY", fmt.Sprintf("pprof seconds must be 1..%d", MaxPprofSeconds))
				return
			}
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
