// Package httpapi exposes the Foundation health endpoints by default and mounts
// authenticated business and operations endpoints only when explicitly composed.
// Metrics and pprof diagnostics are NEVER mounted on the public business router.
package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
)

// New constructs the default Foundation health-only HTTP router.
// No business, operations, metrics, or pprof routes are registered.
func New(ready *atomic.Bool) http.Handler {
	mux := http.NewServeMux()
	registerHealthRoutes(mux, ready)
	return mux
}

// NewWithBusiness constructs the explicitly activated business HTTP router
// exposing /healthz, /readyz, POST /api/v1/jobs, and minimal GET /api/v1/jobs/{id}.
func NewWithBusiness(ready *atomic.Bool, admitHandler, queryHandler http.Handler) (http.Handler, error) {
	if ready == nil {
		return nil, fmt.Errorf("NewWithBusiness requires non-nil ready: %w", application.ErrInvalidConfig)
	}
	return NewWithBusinessReadiness(func(_ context.Context) bool { return ready.Load() }, admitHandler, queryHandler)
}

// NewWithBusinessReadiness constructs the explicitly activated business HTTP
// router with a custom bounded admission readiness checker (F02).
// /healthz remains independent of external dependency health.
func NewWithBusinessReadiness(readyCheck func(context.Context) bool, admitHandler, queryHandler http.Handler) (http.Handler, error) {
	if readyCheck == nil || admitHandler == nil || queryHandler == nil {
		return nil, fmt.Errorf("NewWithBusinessReadiness requires non-nil readyCheck, admitHandler, and queryHandler: %w", application.ErrInvalidConfig)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { write(w, http.StatusOK, "ok") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !readyCheck(r.Context()) {
			write(w, http.StatusServiceUnavailable, "not_ready")
			return
		}
		write(w, http.StatusOK, "ready")
	})
	mux.Handle("POST /api/v1/jobs", admitHandler)
	mux.Handle("GET /api/v1/jobs/{id}", queryHandler)
	return mux, nil
}

// OperationsRouterConfig configures the full PR06 authenticated business + operations router.
type OperationsRouterConfig struct {
	ReadyCheck   func(context.Context) bool
	AdmitHandler http.Handler
	QueryHandler http.Handler
	Ops          *OperationsHandlers
	Metrics      application.MetricsRecorder
}

// NewWithOperations mounts the explicitly activated PR05+PR06 business & operations
// endpoints with bounded route-template HTTP metrics. Never exposes /metrics or /debug/pprof.
func NewWithOperations(cfg OperationsRouterConfig) (http.Handler, error) {
	if cfg.ReadyCheck == nil || cfg.AdmitHandler == nil || cfg.QueryHandler == nil || cfg.Ops == nil {
		return nil, fmt.Errorf("NewWithOperations requires non-nil ReadyCheck, AdmitHandler, QueryHandler, and Ops: %w", application.ErrInvalidConfig)
	}
	metrics := cfg.Metrics
	if metrics == nil {
		metrics = application.NopMetricsRecorder{}
	}
	mux := http.NewServeMux()
	mount := func(pattern, template string, h http.Handler) {
		mux.Handle(pattern, instrumentRoute(template, metrics, h))
	}

	mount("GET /healthz", "/healthz", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		write(w, http.StatusOK, "ok")
	}))
	mount("GET /readyz", "/readyz", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !cfg.ReadyCheck(r.Context()) {
			write(w, http.StatusServiceUnavailable, "not_ready")
			return
		}
		write(w, http.StatusOK, "ready")
	}))

	mount("POST /api/v1/jobs", "/api/v1/jobs", cfg.AdmitHandler)
	mount("GET /api/v1/jobs", "/api/v1/jobs", http.HandlerFunc(cfg.Ops.ListJobs))
	mount("GET /api/v1/jobs/{id}", "/api/v1/jobs/{id}", cfg.QueryHandler)
	mount("GET /api/v1/jobs/{id}/input", "/api/v1/jobs/{id}/input", http.HandlerFunc(cfg.Ops.GetJobInput))
	mount("GET /api/v1/jobs/{id}/result", "/api/v1/jobs/{id}/result", http.HandlerFunc(cfg.Ops.GetJobResult))
	mount("GET /api/v1/jobs/{id}/events", "/api/v1/jobs/{id}/events", http.HandlerFunc(cfg.Ops.ListJobEvents))
	mount("POST /api/v1/jobs/{id}/retry", "/api/v1/jobs/{id}/retry", http.HandlerFunc(cfg.Ops.RetryProcessing))
	mount("GET /api/v1/pipelines", "/api/v1/pipelines", http.HandlerFunc(cfg.Ops.ListPipelines))
	mount("GET /api/v1/publications", "/api/v1/publications", http.HandlerFunc(cfg.Ops.ListPublications))
	mount("GET /api/v1/publications/{id}", "/api/v1/publications/{id}", http.HandlerFunc(cfg.Ops.GetPublication))
	mount("POST /api/v1/publications/{id}/retry", "/api/v1/publications/{id}/retry", http.HandlerFunc(cfg.Ops.RetryPublication))
	mount("GET /api/v1/overview", "/api/v1/overview", http.HandlerFunc(cfg.Ops.GetOverview))
	mount("GET /api/v1/runtime/status", "/api/v1/runtime/status", http.HandlerFunc(cfg.Ops.GetRuntimeStatus))

	return mux, nil
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func instrumentRoute(routeTemplate string, metrics application.MetricsRecorder, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sr := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sr, r)
		metrics.ObserveHTTPRequest(routeTemplate, r.Method, sr.status, time.Since(start))
	})
}

func registerHealthRoutes(mux *http.ServeMux, ready *atomic.Bool) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { write(w, http.StatusOK, "ok") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			write(w, http.StatusServiceUnavailable, "not_ready")
			return
		}
		write(w, http.StatusOK, "ready")
	})
}

func write(w http.ResponseWriter, status int, state string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": state})
}
