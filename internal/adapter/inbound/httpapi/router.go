// Package httpapi exposes the Foundation health endpoints by default and mounts
// the minimal authenticated business endpoints (POST /api/v1/jobs and
// GET /api/v1/jobs/{id}) only when explicitly composed via NewWithBusiness.
package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"

	"github.com/PenHsuanWang/event-works/internal/application"
)

// New constructs the default Foundation health-only HTTP router.
// No business routes are registered.
func New(ready *atomic.Bool) http.Handler {
	mux := http.NewServeMux()
	registerHealthRoutes(mux, ready)
	return mux
}

// NewWithBusiness constructs the explicitly activated business HTTP router
// exposing /healthz, /readyz, POST /api/v1/jobs, and minimal GET /api/v1/jobs/{id}.
// Operator, list, and payload routes remain intentionally unexposed in PR05.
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
