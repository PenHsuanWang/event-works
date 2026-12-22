package telemetry_test

import (
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	otlpcoltracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/telemetry"
	"github.com/PenHsuanWang/event-works/internal/application"
)

func TestPrometheusMetricsCardinalityConcurrencyAndSeriesBudget(t *testing.T) {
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
	m.ObservePublicationDuration("ambiguous", 30*time.Millisecond)
	m.ObserveJobEndToEndDuration("pipe-00", "completed", 100*time.Millisecond)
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

	// F04: Concurrent active-slot gauge increments/decrements under concurrent scrapes (race-free).
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				m.AddActiveWorkers(1)
				m.AddActivePublishers(1)
				if i%10 == 0 {
					rec := httptest.NewRecorder()
					m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
				}
				m.AddActiveWorkers(-1)
				m.AddActivePublishers(-1)
			}
		}()
	}
	wg.Wait()

	// Verify active gauges returned cleanly to exact 0 after balanced concurrent updates!
	fams, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	totalAppSeries := 0
	for _, fam := range fams {
		if strings.HasPrefix(fam.GetName(), "eventworks_") {
			for _, met := range fam.GetMetric() {
				if h := met.GetHistogram(); h != nil {
					totalAppSeries += len(h.GetBucket()) + 2 // buckets + sum + count
				} else {
					totalAppSeries++
				}
			}
		}
		if fam.GetName() == "eventworks_active_workers" || fam.GetName() == "eventworks_active_publishers" {
			if got := fam.GetMetric()[0].GetGauge().GetValue(); got != 0 {
				t.Fatalf("%s after balanced concurrent inc/dec = %v, want 0", fam.GetName(), got)
			}
		}
	}
	if totalAppSeries == 0 || totalAppSeries > telemetry.MaxApplicationMetricSeries {
		t.Fatalf("total application metric series = %d, want 1..%d", totalAppSeries, telemetry.MaxApplicationMetricSeries)
	}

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

// TestF04BExactMaximumApplicationMetricSeriesBudget exhaustively populates the FULL
// Cartesian product of every allowed label value + fallback across all 22 EventWorks
// application-defined metric families (including every explicit histogram bucket,
// +Inf bucket, _sum, and _count) and proves the exact theoretical maximum equals
// telemetry.MaxApplicationMetricSeries (14,532) (F04-B).
func TestF04BExactMaximumApplicationMetricSeriesBudget(t *testing.T) {
	// Configure > MaxPipelineMetricBuckets & > MaxProcessorMetricBuckets so both 32 allowed + "other" = 33 are populated.
	pipes := make([]string, 35)
	for i := range pipes {
		pipes[i] = fmt.Sprintf("pipe-%02d", i)
	}
	procs := make([]string, 35)
	for i := range procs {
		procs[i] = fmt.Sprintf("proc-%02d", i)
	}
	m := telemetry.NewPrometheusMetrics(telemetry.MetricsConfig{
		BuildVersion:         "v0.6.0-maxcard",
		ConfiguredPipelines:  pipes,
		ConfiguredProcessors: procs,
		PoolStats: func() telemetry.PoolStatsSnapshot {
			return telemetry.PoolStatsSnapshot{AcquiredConns: 1, IdleConns: 2, TotalConns: 3, MaxConns: 10}
		},
	})

	routes := []string{
		"/healthz", "/readyz",
		"/api/v1/jobs", "/api/v1/jobs/{id}", "/api/v1/jobs/{id}/input",
		"/api/v1/jobs/{id}/result", "/api/v1/jobs/{id}/events", "/api/v1/jobs/{id}/retry",
		"/api/v1/pipelines", "/api/v1/publications", "/api/v1/publications/{id}",
		"/api/v1/publications/{id}/retry", "/api/v1/overview", "/api/v1/runtime/status",
		"/unmatched/unknown", // -> "other"
	}
	methods := []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodOptions, "CUSTOM"}
	statusCodes := []int{200, 302, 404, 503, 999}
	for _, r := range routes {
		for _, meth := range methods {
			for _, sc := range statusCodes {
				m.ObserveHTTPRequest(r, meth, sc, 10*time.Millisecond)
			}
		}
	}

	allPipesPlusOther := append(pipes[:telemetry.MaxPipelineMetricBuckets], "overflow-pipe")
	for _, p := range allPipesPlusOther {
		m.IncJobAccepted(p)
		for _, eo := range []string{"completed", "permanent_failure", "unknown_e2e_outcome"} {
			m.ObserveJobEndToEndDuration(p, eo, time.Second)
		}
	}

	allProcsPlusOther := append(procs[:telemetry.MaxProcessorMetricBuckets], "overflow-proc")
	procOutcomes := []string{"processed", "retryable_failure", "permanent_failure", "timeout", "canceled", "ambiguous", "stale_lease", "unknown_proc"}
	for _, pr := range allProcsPlusOther {
		for _, po := range procOutcomes {
			m.ObserveProcessingDuration(pr, po, 10*time.Millisecond)
		}
	}

	pubOutcomes := []string{"completed", "retryable_failure", "permanent_failure", "timeout", "canceled", "ambiguous", "stale_lease", "unknown_pub"}
	for _, po := range pubOutcomes {
		m.ObservePublicationDuration(po, 10*time.Millisecond)
	}

	phases := []string{"admission", "processing", "publication", "reaper", "unknown_phase"}
	allOutcomes := []string{
		"accepted", "replayed", "processed", "completed",
		"retryable_failure", "permanent_failure", "timeout",
		"canceled", "ambiguous", "stale_lease", "operator_requeued",
		"reaped_recovered", "reaped_failed", "corrupt_isolated", "unknown_outcome",
	}
	reasons := []string{
		"transient_error", "broker_timeout", "broker_unavailable",
		"broker_ambiguous", "lease_expired", "operator_retry",
		"attempt_timeout", "reaper_recovery", "stale_fence", "deadline_exhausted", "unknown_reason",
	}
	for _, ph := range phases {
		for _, oc := range allOutcomes {
			m.IncJobStateTransition(ph, oc)
		}
		for _, rs := range reasons {
			m.IncRetry(ph, rs)
			m.IncLeaseLost(ph, rs)
		}
	}

	now := time.Now().UTC()
	for _, dep := range []string{"postgresql", "kafka", "telemetry", "unknown_dep"} {
		m.SetDependencyUp(dep, true, now)
	}
	m.SetBacklogSnapshot(application.BacklogSnapshot{
		ObservedAt:                      now,
		ProcessingBacklog:               1,
		PublicationBacklog:              2,
		OldestPendingProcessingSeconds:  3,
		OldestPendingPublicationSeconds: 4,
	}, true)
	m.AddActiveWorkers(1)
	m.AddActivePublishers(1)

	fams, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	totalSeries := 0
	familyCount := 0
	for _, fam := range fams {
		if !strings.HasPrefix(fam.GetName(), "eventworks_") {
			continue
		}
		familyCount++
		for _, met := range fam.GetMetric() {
			if h := met.GetHistogram(); h != nil {
				// Explicit buckets + 1 (+Inf bucket) + 1 (_sum) + 1 (_count).
				totalSeries += len(h.GetBucket()) + 3
			} else {
				totalSeries++
			}
		}
	}
	if familyCount != 22 {
		t.Fatalf("application metric family count = %d, want 22", familyCount)
	}
	if totalSeries != telemetry.MaxApplicationMetricSeries {
		t.Fatalf("F04-B full Cartesian maximum application series = %d, want exact MaxApplicationMetricSeries=%d",
			totalSeries, telemetry.MaxApplicationMetricSeries)
	}
}

func TestOTelTracerDecodedSpansLinksAttributesGovernedTLSAndFailureIsolation(t *testing.T) {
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

	// 2. Real OTLP/HTTP export: decode actual protobuf ExportTraceServiceRequest and verify
	//    exact span names, span links, attributes, resource metadata, and secret redaction (F02/F07).
	var (
		mu       sync.Mutex
		requests []*otlpcoltracev1.ExportTraceServiceRequest
		rawDump  strings.Builder
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var bodyReader io.Reader = r.Body
		if strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			defer gz.Close()
			bodyReader = gz
		}
		raw, err := io.ReadAll(bodyReader)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var reqMsg otlpcoltracev1.ExportTraceServiceRequest
		if err := proto.Unmarshal(raw, &reqMsg); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		requests = append(requests, &reqMsg)
		rawDump.Write(raw)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	tr, err := telemetry.NewOTelTracer(context.Background(), telemetry.TracingConfig{
		ServiceName:           "event-works-test",
		ServiceVersion:        "v0.6.0-fix",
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
	// Inject a secret-bearing error string into SetStatusError -> MUST normalize to "other", never leak!
	httpSpan.SetStatusError("postgres://user:SENTINEL_TRACE_SECRET_999@db.internal/prod")
	httpSpan.End()

	_, asyncSpan, _ := tr.StartAsyncSpan(context.Background(), "worker.process_job", application.SpanLink{TraceParent: serverTP}, "processing")
	asyncSpan.End()

	shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tr.Shutdown(shutCtx); err != nil {
		t.Fatalf("OTelTracer.Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(requests) == 0 {
		t.Fatal("expected decoded OTLP ExportTraceServiceRequest")
	}
	if strings.Contains(rawDump.String(), "SENTINEL_TRACE_SECRET_999") {
		t.Fatal("secret leaked into exported OTLP protobuf payload!")
	}
	foundHTTP := false
	foundAsync := false
	for _, req := range requests {
		for _, rs := range req.GetResourceSpans() {
			for _, ss := range rs.GetScopeSpans() {
				for _, sp := range ss.GetSpans() {
					switch sp.GetName() {
					case "POST /api/v1/jobs":
						foundHTTP = true
						if len(sp.GetLinks()) != 1 || fmt.Sprintf("%x", sp.GetLinks()[0].GetTraceId()) != incoming.TraceID() {
							t.Fatalf("HTTP span missing expected incoming trace link: %+v", sp.GetLinks())
						}
						if strings.Contains(sp.GetStatus().GetMessage(), "SENTINEL_TRACE_SECRET_999") {
							t.Fatalf("HTTP span status leaked secret: %q", sp.GetStatus().GetMessage())
						}
					case "worker.process_job":
						foundAsync = true
						if len(sp.GetLinks()) != 1 || fmt.Sprintf("%x", sp.GetLinks()[0].GetTraceId()) != serverTP.TraceID() {
							t.Fatalf("async span missing expected server traceparent link: %+v", sp.GetLinks())
						}
						hasPhaseAttr := false
						for _, attr := range sp.GetAttributes() {
							if attr.GetKey() == "eventworks.phase" && attr.GetValue().GetStringValue() == "processing" {
								hasPhaseAttr = true
							}
						}
						if !hasPhaseAttr {
							t.Fatalf("async span missing eventworks.phase=processing attribute: %+v", sp.GetAttributes())
						}
					}
				}
			}
		}
	}
	if !foundHTTP || !foundAsync {
		t.Fatalf("decoded spans missing expected entries: foundHTTP=%v foundAsync=%v", foundHTTP, foundAsync)
	}
	obs := tr.DependencyObservation(time.Minute)
	if obs.Status != application.DependencyHealthy || obs.ObservedAt == nil {
		t.Fatalf("telemetry observation after successful export = %+v, want healthy with timestamp", obs)
	}

	// 3. Server-governed sampling: SampleRatio=0.0 MUST ignore untrusted remote sampled flag "-01".
	var unsampledReqs atomic.Int32
	unsampledCol := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		unsampledReqs.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer unsampledCol.Close()
	trZero, err := telemetry.NewOTelTracer(context.Background(), telemetry.TracingConfig{
		Endpoint:              unsampledCol.URL + "/v1/traces",
		AllowInsecureTestMode: true,
		SampleRatio:           0.0,
		ExportTimeout:         time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, spZero, _ := trZero.StartHTTPSpan(context.Background(), "POST /api/v1/jobs", incoming)
	spZero.End()
	_ = trZero.Shutdown(context.Background())
	if unsampledReqs.Load() != 0 {
		t.Fatalf("SampleRatio=0.0 exported %d batches despite server-governed sampling policy", unsampledReqs.Load())
	}

	// 4. Governed TLS verification: RequireTLS=true against untrusted self-signed HTTPS collector
	//    MUST fail TLS verification (never skip cert check) and report DependencyUnavailable without blocking.
	untrustedTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer untrustedTLS.Close()
	trTLS, err := telemetry.NewOTelTracer(context.Background(), telemetry.TracingConfig{
		Endpoint:           untrustedTLS.URL + "/v1/traces",
		RequireTLS:         true,
		SampleRatio:        1.0,
		MaxQueueSize:       16,
		MaxExportBatchSize: 4,
		ExportTimeout:      500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewOTelTracer governed TLS: %v", err)
	}
	_, spTLS, _ := trTLS.StartHTTPSpan(context.Background(), "POST /api/v1/jobs", "")
	spTLS.End()
	_ = trTLS.Shutdown(context.Background())
	if obsTLS := trTLS.DependencyObservation(time.Minute); obsTLS.Status != application.DependencyUnavailable {
		t.Fatalf("untrusted self-signed TLS OTLP collector observation = %+v, want unavailable (strict TLS verify)", obsTLS)
	}

	// 5. Slow/failing collector: nonblocking queue saturation + bounded shutdown never hangs business work.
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

func TestProtectedDiagnosticsServerPolicyTLSAndCompletePprofBounds(t *testing.T) {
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

	// F03: Eager TLS certificate/key loading rejects missing, malformed, and mismatched pairs BEFORE Serve!
	tmpDir := t.TempDir()
	cert1, key1, caPool1 := writeSelfSignedTestCert(t, tmpDir, "pair1")
	_, key2, _ := writeSelfSignedTestCert(t, tmpDir, "pair2")
	badFile := filepath.Join(tmpDir, "malformed.pem")
	_ = os.WriteFile(badFile, []byte("not-a-valid-pem"), 0o600)

	for _, tc := range []struct {
		name string
		cert string
		key  string
	}{
		{"missing_files", filepath.Join(tmpDir, "missing.crt"), filepath.Join(tmpDir, "missing.key")},
		{"malformed_pem", badFile, badFile},
		{"mismatched_keypair", cert1, key2},
	} {
		if _, err := telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
			Addr:           "127.0.0.1:0",
			AuthToken:      goodToken,
			TLSCertFile:    tc.cert,
			TLSKeyFile:     tc.key,
			MetricsHandler: m.Handler(),
		}); err == nil {
			t.Fatalf("F03 %s: invalid TLS key pair must fail eagerly in NewDiagnosticsServer", tc.name)
		}
	}

	// F03: Effective listener validation rejects non-loopback listener on plaintext server.
	plainSrv, err := telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
		Addr:           "127.0.0.1:0",
		AuthToken:      goodToken,
		MetricsHandler: m.Handler(),
	})
	if err != nil {
		t.Fatalf("valid loopback diagnostics server rejected: %v", err)
	}
	if err := plainSrv.ValidateListener(fakeAddrListener{addr: &net.TCPAddr{IP: net.ParseIP("0.0.0.0"), Port: 9090}}); err == nil {
		t.Fatal("F03 ValidateListener must reject non-loopback effective listener when TLS is disabled")
	}

	// F03: Real TLS diagnostics listener serves /metrics over HTTPS with Bearer auth and drains cleanly.
	tlsSrv, err := telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
		Addr:           "127.0.0.1:0",
		AuthToken:      goodToken,
		TLSCertFile:    cert1,
		TLSKeyFile:     key1,
		EnablePprof:    true,
		MetricsHandler: m.Handler(),
	})
	if err != nil {
		t.Fatalf("valid TLS diagnostics server rejected: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- tlsSrv.Serve(ln) }()

	tlsClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: caPool1, MinVersion: tls.VersionTLS12},
		},
		Timeout: 5 * time.Second,
	}
	baseURL := "https://" + ln.Addr().String()

	// Unauthenticated TLS /metrics -> 401.
	resp, err := tlsClient.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("TLS GET /metrics unauth: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated TLS /metrics = %d, want 401", resp.StatusCode)
	}
	// Authenticated TLS /metrics -> 200.
	req, _ := http.NewRequest(http.MethodGet, baseURL+"/metrics", nil)
	req.Header.Set("Authorization", "Bearer "+goodToken)
	resp2, err := tlsClient.Do(req)
	if err != nil {
		t.Fatalf("TLS GET /metrics auth: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(body2), "eventworks_build_info") {
		t.Fatalf("authenticated TLS /metrics = %d", resp2.StatusCode)
	}

	// F06: Complete pprof resource bounds, exact allowlist, and subtree bypass rejection.
	doAuthed := func(path string) int {
		r, _ := http.NewRequest(http.MethodGet, baseURL+path, nil)
		r.Header.Set("Authorization", "Bearer "+goodToken)
		res, err := tlsClient.Do(r)
		if err != nil {
			t.Fatalf("TLS GET %s: %v", path, err)
		}
		_, _ = io.ReadAll(res.Body)
		res.Body.Close()
		return res.StatusCode
	}
	// /debug/pprof/cmdline omitted (404), arbitrary subtree bypass rejected (404).
	if code := doAuthed("/debug/pprof/cmdline"); code != http.StatusNotFound {
		t.Fatalf("F06 /debug/pprof/cmdline status = %d, want 404 (no cmdline disclosure)", code)
	}
	if code := doAuthed("/debug/pprof/custom_subtree_bypass?seconds=99999"); code != http.StatusNotFound {
		t.Fatalf("F06 subtree bypass status = %d, want 404", code)
	}
	// Unauthenticated allowed pprof endpoint -> 401.
	respUnauth, err := tlsClient.Get(baseURL + "/debug/pprof/goroutine")
	if err != nil {
		t.Fatal(err)
	}
	respUnauth.Body.Close()
	if respUnauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated pprof goroutine = %d, want 401", respUnauth.StatusCode)
	}
	// Parameter bounds enforced on ALL profiling endpoints (heap, goroutine, allocs, block, mutex, threadcreate, profile, trace, index, symbol).
	badPprofPaths := []string{
		"/debug/pprof/profile?seconds=999",
		"/debug/pprof/profile?seconds=0",
		"/debug/pprof/profile?seconds=1&seconds=2",
		"/debug/pprof/trace?seconds=31",
		"/debug/pprof/heap?seconds=999",
		"/debug/pprof/heap?gc=1",
		"/debug/pprof/goroutine?seconds=31",
		"/debug/pprof/goroutine?debug=9",
		"/debug/pprof/allocs?unknown=1",
		"/debug/pprof/block?seconds=-1",
		"/debug/pprof/mutex?debug=1&debug=2",
		"/debug/pprof/?seconds=1",
		"/debug/pprof/symbol?foo=1",
	}
	for _, p := range badPprofPaths {
		if code := doAuthed(p); code != http.StatusBadRequest {
			t.Fatalf("F06 invalid pprof %s status = %d, want 400", p, code)
		}
	}
	// Valid bounded goroutine capture -> 200.
	if code := doAuthed("/debug/pprof/goroutine?debug=0"); code != http.StatusOK {
		t.Fatalf("F06 valid /debug/pprof/goroutine?debug=0 status = %d, want 200", code)
	}

	// F06: Active profiling capture blocks concurrent capture (429) AND drains cleanly on Shutdown!
	traceStarted := make(chan struct{})
	traceDone := make(chan int, 1)
	go func() {
		r, _ := http.NewRequest(http.MethodGet, baseURL+"/debug/pprof/trace?seconds=1", nil)
		r.Header.Set("Authorization", "Bearer "+goodToken)
		close(traceStarted)
		res, err := tlsClient.Do(r)
		if err != nil {
			traceDone <- -1
			return
		}
		_, _ = io.ReadAll(res.Body)
		res.Body.Close()
		traceDone <- res.StatusCode
	}()
	<-traceStarted
	time.Sleep(100 * time.Millisecond)
	if busyCode := doAuthed("/debug/pprof/goroutine?debug=0"); busyCode != http.StatusTooManyRequests {
		t.Fatalf("F06 concurrent pprof capture while trace active = %d, want 429", busyCode)
	}

	// Initiate graceful Shutdown while active 1s trace is still running -> MUST drain cleanly!
	shutCtx, cancelShut := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelShut()
	if err := tlsSrv.Shutdown(shutCtx); err != nil {
		t.Fatalf("F06 TLS diagnostics Shutdown while active pprof running: %v", err)
	}
	if code := <-traceDone; code != http.StatusOK {
		t.Fatalf("F06 active pprof request during graceful Shutdown = %d, want 200", code)
	}
	if err := <-serveDone; err != nil && err != http.ErrServerClosed {
		t.Fatalf("TLS diagnostics Serve exit error: %v", err)
	}
}

type fakeAddrListener struct {
	net.Listener
	addr net.Addr
}

func (f fakeAddrListener) Addr() net.Addr { return f.addr }

func writeSelfSignedTestCert(t *testing.T, dir, prefix string) (certPath, keyPath string, caPool *x509.CertPool) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	certPath = filepath.Join(dir, prefix+".crt")
	keyPath = filepath.Join(dir, prefix+".key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	return certPath, keyPath, pool
}
