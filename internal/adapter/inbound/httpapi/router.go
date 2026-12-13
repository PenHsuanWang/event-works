// Package httpapi exposes only foundation health endpoints. No jobs are admitted yet.
package httpapi

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
)

func New(ready *atomic.Bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { write(w, http.StatusOK, "ok") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			write(w, http.StatusServiceUnavailable, "not_ready")
			return
		}
		write(w, http.StatusOK, "ready")
	})
	return mux
}

func write(w http.ResponseWriter, status int, state string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": state})
}
