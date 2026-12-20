package telemetry_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/telemetry"
	"github.com/PenHsuanWang/event-works/internal/application"
)

func TestPrometheusMetricsCardinalityAndInventory(t *testing.T) {
	// Configure 40 pipelines to verify fixed 32-bucket cap + "other" fallback.
	var pipes []string
	for i := 0; i < 40; i++ {
		pipes = append(pipes, fmt.Sprintf("pipe-%02d", i))
	}
	m := telemetry.NewPrometheusMetrics(telemetry.MetricsConfig{
		BuildVersion:         "v0.6.0-test",
		ConfiguredPipelines:  pipes,
		ConfiguredProcessors: []string{"passthrough", "transform"},
		PoolStats: func() telemetry.PoolStatsSnapshot {
			return telemetry.PoolStatsSnapshot{AcquiredConns: 2, IdleConns: 4, TotalConns: 6, MaxConns: 12}
		},
	})

	// Record valid allowlisted values AND malicious/high-cardinality attempts.
	m.ObserveHTTPRequest("/api/v1/jobs", "POST", 202, 25*time.Millisecond)
	m.ObserveHTTPRequest("/api/v1/jobs/job_secret_12345?token=evil", "BADMETHOD", 999, 10*time.Millisecond)
	m.IncJobAccepted("pipe-00")
	m.IncJobAccepted("pipe-39") // Beyond 32-bucket cap -> "other"
	m.IncJobAccepted("attacker_job_id_99999")
	m.IncJobStateTransition("admission", "accepted")
	m.IncJobStateTransition("evil_phase", "raw_sql_error_message_secret")
	m.ObserveProcessingDuration("transform", "processed", 15*time.Millisecond)
	m.ObserveProcessingDuration("unknown_proc_secret", "other", 15*time.Millisecond)
	m.ObservePublicationDuration("completed", 20*time.Millisecond)
	m.ObserveJobEndToEndDuration("pipe-00", "completed", 100*time.Millisecond)
	m.SetActiveWorkers(2)
	m.SetActivePublishers(1)
	m.IncRetry("processing", "operator_retry")
	m.IncLeaseLost("publication", "lease_expired")
	now := time.Now().UTC()
	m.SetDependencyUp("postgresql", true, now)
	m.SetDependencyUp("kafka", false, now)
	m.SetBacklogSnapshot(application.BacklogSnapshot{
		ObservedAt:                      now,
		ProcessingBacklog:               3,
		PublicationBacklog:              1,
		OldestPendingProcessingSeconds:  4.5,
		OldestPendingPublicationSeconds: 2.0,
	}, true)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()

	requiredMetrics := []string{
		"eventworks_http_requests_total",
		"eventworks_http_request_duration_seconds",
		"eventworks_jobs_accepted_total",
		"eventworks_job_state_transitions_total",
		"eventworks_processing_duration_seconds",
		"eventworks_publication_duration_seconds",
		"eventworks_job_end_to_end_duration_seconds",
		"eventworks_backlog_jobs",
		"eventworks_oldest_pending_seconds",
		"eventworks_backlog_scrape_success",
		"eventworks_active_workers",
		"eventworks_active_publishers",
		"eventworks_retries_total",
		"eventworks_lease_lost_total",
		"eventworks_dependency_up",
		"eventworks_build_info",
		"eventworks_db_pool_acquired_conns",
		"go_goroutines",
	}
	for _, name := range requiredMetrics {
		if !strings.Contains(body, name) {
			t.Fatalf("missing required metric %q in /metrics scrape", name)
		}
	}
	// Verify malicious/high-cardinality/overflow values NEVER appear as metric labels!
	forbiddenStrings := []string{
		"job_secret_12345",
		"token=evil",
		"BADMETHOD",
		"pipe-39",
		"attacker_job_id_99999",
		"evil_phase",
		"raw_sql_error_message_secret",
		"unknown_proc_secret",
	}
	for _, bad := range forbiddenStrings {
		if strings.Contains(body, bad) {
			t.Fatalf("high-cardinality/unnormalized label %q leaked into Prometheus output!", bad)
		}
	}
}

func TestOTelTracerRealProtocolFailureIsolationAndBoundedShutdown(t *testing.T) {
	// 1. Validate TLS & credential endpoint rejections.
	for _, badCfg := range []telemetry.TracingConfig{
		{Endpoint: "http://collector.internal:4318", RequireTLS: true},
		{Endpoint: "https://user:secret@collector.internal:4318", RequireTLS: true},
		{Endpoint: "https://collector.internal:4318", RequireTLS: true, AllowInsecureTestMode: true},
		{Endpoint: "ftp://collector.internal:4318", RequireTLS: true},
		{SampleRatio: 1.5},
	} {
		if err := badCfg.Validate(); err == nil {
			t.Fatalf("invalid TracingConfig %+v unexpectedly accepted", badCfg)
		}
	}

	// 2. Real OTLP/HTTP export against isolated local collector endpoint + async span links.
	var received atomic.Int32
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		received.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	tr, err := telemetry.NewOTelTracer(context.Background(), telemetry.TracingConfig{
		ServiceName:           "event-works-test",
		ServiceVersion:        "test",
		Endpoint:              collector.URL + "/v1/traces",
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		SampleRatio:           1.0,
		MaxQueueSize:          64,
		MaxExportBatchSize:    16,
		ExportTimeout:         time.Second,
	})
	if err != nil {
		t.Fatalf("NewOTelTracer: %v", err)
	}
	incoming, _ := application.ParseTraceParent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	_, httpSpan, serverTP := tr.StartHTTPSpan(context.Background(), "POST /api/v1/jobs", incoming)
	if serverTP.IsZero() {
		t.Fatal("expected valid server-generated traceparent")
	}
	httpSpan.End()

	_, asyncSpan, _ := tr.StartAsyncSpan(context.Background(), "process_job", application.SpanLink{TraceParent: serverTP}, "processing")
	asyncSpan.End()

	shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tr.Shutdown(shutCtx); err != nil {
		t.Fatalf("OTelTracer.Shutdown: %v", err)
	}
	if received.Load() < 1 {
		t.Fatalf("expected OTLP HTTP collector to receive >= 1 export request, got %d", received.Load())
	}
	obs := tr.DependencyObservation(time.Minute)
	if obs.Status != application.DependencyHealthy || obs.ObservedAt == nil {
		t.Fatalf("telemetry observation after successful export = %+v, want healthy with timestamp", obs)
	}

	// 3. Slow/failing collector: nonblocking queue saturation + bounded shutdown never hangs business work.
	slowCollector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(5 * time.Second):
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer slowCollector.Close()

	trSlow, err := telemetry.NewOTelTracer(context.Background(), telemetry.TracingConfig{
		Endpoint:              slowCollector.URL + "/v1/traces",
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		SampleRatio:           1.0,
		MaxQueueSize:          8,
		MaxExportBatchSize:    4,
		ExportTimeout:         150 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Flood > MaxQueueSize spans synchronously: MUST return immediately (nonblocking drop).
	floodStart := time.Now()
	for i := 0; i < 100; i++ {
		_, sp, _ := trSlow.StartHTTPSpan(context.Background(), "flood", "")
		sp.End()
	}
	if elapsed := time.Since(floodStart); elapsed > 500*time.Millisecond {
		t.Fatalf("full telemetry queue blocked caller for %v", elapsed)
	}
	shutSlowCtx, cancelSlow := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancelSlow()
	shutStart := time.Now()
	_ = trSlow.Shutdown(shutSlowCtx)
	if elapsed := time.Since(shutStart); elapsed > 1*time.Second {
		t.Fatalf("slow exporter shutdown exceeded bound: %v", elapsed)
	}
}

func TestProtectedDiagnosticsServerPolicy(t *testing.T) {
	m := telemetry.NewPrometheusMetrics(telemetry.MetricsConfig{BuildVersion: "test"})
	goodToken := strings.Repeat("a", 32)

	// Non-loopback plaintext rejected even with valid bearer token (Decision W).
	if _, err := telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
		Addr:           "0.0.0.0:9090",
		AuthToken:      goodToken,
		MetricsHandler: m.Handler(),
	}); err == nil {
		t.Fatal("non-loopback plaintext diagnostics server must be rejected even with Bearer token")
	}

	// Loopback without auth token AND without explicit AllowUnauthenticatedLoopback rejected.
	if _, err := telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
		Addr:           "127.0.0.1:9090",
		MetricsHandler: m.Handler(),
	}); err == nil {
		t.Fatal("unauthenticated loopback diagnostics without explicit opt-in must be rejected")
	}

	// EnablePprof on loopback without AuthToken rejected (Decision W).
	if _, err := telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
		Addr:                         "127.0.0.1:9090",
		AllowUnauthenticatedLoopback: true,
		EnablePprof:                  true,
		MetricsHandler:               m.Handler(),
	}); err == nil {
		t.Fatal("enable_pprof without auth token must be rejected even on loopback")
	}

	// Loopback with AuthToken + EnablePprof=false -> /metrics requires token, /debug/pprof/ returns 404.
	srv, err := telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
		Addr:           "127.0.0.1:0",
		AuthToken:      goodToken,
		EnablePprof:    false,
		MetricsHandler: m.Handler(),
	})
	if err != nil {
		t.Fatalf("valid loopback diagnostics server rejected: %v", err)
	}

	// Unauthenticated /metrics -> 401.
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /metrics status = %d, want 401", rec.Code)
	}
	// Authenticated /metrics -> 200.
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req2.Header.Set("Authorization", "Bearer "+goodToken)
	srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "eventworks_build_info") {
		t.Fatalf("authenticated /metrics status=%d", rec2.Code)
	}
	// pprof disabled by default -> 404.
	rec3 := httptest.NewRecorder()
	req3 := httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil)
	req3.Header.Set("Authorization", "Bearer "+goodToken)
	srv.Handler().ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusNotFound {
		t.Fatalf("disabled pprof status = %d, want 404", rec3.Code)
	}

	// pprof explicitly enabled with auth token: rejects unauth (401) and excessive seconds (400).
	srvPprof, err := telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
		Addr:           "127.0.0.1:0",
		AuthToken:      goodToken,
		EnablePprof:    true,
		MetricsHandler: m.Handler(),
	})
	if err != nil {
		t.Fatalf("pprof diagnostics server: %v", err)
	}
	recUnauth := httptest.NewRecorder()
	srvPprof.Handler().ServeHTTP(recUnauth, httptest.NewRequest(http.MethodGet, "/debug/pprof/cmdline", nil))
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated pprof status = %d, want 401", recUnauth.Code)
	}
	recBadSec := httptest.NewRecorder()
	reqBadSec := httptest.NewRequest(http.MethodGet, "/debug/pprof/profile?seconds=999", nil)
	reqBadSec.Header.Set("Authorization", "Bearer "+goodToken)
	srvPprof.Handler().ServeHTTP(recBadSec, reqBadSec)
	if recBadSec.Code != http.StatusBadRequest {
		t.Fatalf("pprof seconds=999 status = %d, want 400", recBadSec.Code)
	}
}
