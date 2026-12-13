package httpapi

import (
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestRoutes(t *testing.T) {
	var ready atomic.Bool
	h := New(&ready)
	for _, tc := range []struct {
		method, path string
		ready        bool
		code         int
		body         string
	}{
		{"GET", "/healthz", false, 200, "{\"status\":\"ok\"}\n"},
		{"GET", "/readyz", false, 503, "{\"status\":\"not_ready\"}\n"},
		{"GET", "/readyz", true, 200, "{\"status\":\"ready\"}\n"},
		{"POST", "/healthz", true, 405, ""},
		{"POST", "/api/v1/jobs", true, 404, ""},
	} {
		ready.Store(tc.ready)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != tc.code || (tc.body != "" && rec.Body.String() != tc.body) {
			t.Errorf("%s %s: %d %s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}
}
