package telemetry

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const (
	DefaultMaxQueueSize       = 2048
	DefaultMaxExportBatchSize = 512
	DefaultExportTimeout      = 3 * time.Second
	DefaultSampleRatio        = 0.1
)

// TracingConfig configures the bounded, failure-isolated OpenTelemetry OTLP/HTTP tracer (Decision V).
type TracingConfig struct {
	ServiceName           string
	ServiceVersion        string
	Endpoint              string
	RequireTLS            bool
	AllowInsecureTestMode bool
	SampleRatio           float64
	MaxQueueSize          int
	MaxExportBatchSize    int
	ExportTimeout         time.Duration
}

// Validate enforces TLS verification, no embedded credentials, and bounded queues/timeouts.
func (c TracingConfig) Validate() error {
	if c.SampleRatio < 0 || c.SampleRatio > 1 {
		return fmt.Errorf("telemetry sample_ratio must be 0.0..1.0: %w", application.ErrInvalidConfig)
	}
	if c.MaxQueueSize < 0 || c.MaxQueueSize > 65536 {
		return fmt.Errorf("telemetry max_queue_size must be 0..65536: %w", application.ErrInvalidConfig)
	}
	if c.MaxExportBatchSize < 0 || (c.MaxQueueSize > 0 && c.MaxExportBatchSize > c.MaxQueueSize) {
		return fmt.Errorf("telemetry max_export_batch_size out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.ExportTimeout < 0 || c.ExportTimeout > 30*time.Second {
		return fmt.Errorf("telemetry export_timeout must be 0..30s: %w", application.ErrInvalidConfig)
	}
	ep := strings.TrimSpace(c.Endpoint)
	if ep == "" {
		return nil
	}
	if c.RequireTLS && c.AllowInsecureTestMode {
		return fmt.Errorf("telemetry cannot set both require_tls and allow_insecure_test_mode: %w", application.ErrInvalidConfig)
	}
	u, err := url.Parse(ep)
	if err != nil || u.Host == "" {
		return fmt.Errorf("telemetry endpoint must be a valid URL: %w", application.ErrInvalidConfig)
	}
	if u.User != nil {
		return fmt.Errorf("telemetry endpoint must not contain embedded credentials: %w", application.ErrInvalidConfig)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		// Always permitted.
	case "http":
		if c.RequireTLS || !c.AllowInsecureTestMode {
			return fmt.Errorf("insecure http:// telemetry endpoint requires explicit allow_insecure_test_mode with require_tls=false: %w", application.ErrInvalidConfig)
		}
	default:
		return fmt.Errorf("telemetry endpoint scheme must be https (or http in isolated test mode): %w", application.ErrInvalidConfig)
	}
	return nil
}

// OTelTracer implements application.Tracer using bounded non-blocking OTLP/HTTP export
// and server-governed sampling (remote sampling flags never bypass local policy).
type OTelTracer struct {
	configured bool
	provider   *sdktrace.TracerProvider
	tracer     trace.Tracer
	exporter   *observedExporter
}

var _ application.Tracer = (*OTelTracer)(nil)

var initOTelErrHandlerOnce sync.Once

// NewOTelTracer validates config and constructs an OTelTracer.
// When Endpoint is empty, returns a disabled/no-op OTelTracer with zero background goroutines.
func NewOTelTracer(ctx context.Context, cfg TracingConfig) (*OTelTracer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	ep := strings.TrimSpace(cfg.Endpoint)
	if ep == "" {
		return &OTelTracer{configured: false}, nil
	}
	// Suppress raw OTel internal error handler output to prevent collector URL/header leakage.
	initOTelErrHandlerOnce.Do(func() {
		otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {}))
	})
	if cfg.MaxQueueSize == 0 {
		cfg.MaxQueueSize = DefaultMaxQueueSize
	}
	if cfg.MaxExportBatchSize == 0 {
		cfg.MaxExportBatchSize = min(DefaultMaxExportBatchSize, cfg.MaxQueueSize)
	}
	if cfg.ExportTimeout == 0 {
		cfg.ExportTimeout = DefaultExportTimeout
	}
	svcName := strings.TrimSpace(cfg.ServiceName)
	if svcName == "" {
		svcName = "event-works"
	}
	svcVer := strings.TrimSpace(cfg.ServiceVersion)
	if svcVer == "" {
		svcVer = "dev"
	}

	u, _ := url.Parse(ep)
	opts := []otlptracehttp.Option{
		otlptracehttp.WithEndpoint(u.Host),
		otlptracehttp.WithTimeout(cfg.ExportTimeout),
		otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: false}),
	}
	if u.Path != "" && u.Path != "/" {
		opts = append(opts, otlptracehttp.WithURLPath(u.Path))
	}
	if strings.EqualFold(u.Scheme, "http") {
		opts = append(opts, otlptracehttp.WithInsecure())
	} else {
		opts = append(opts, otlptracehttp.WithTLSClientConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}

	rawExp, err := otlptracehttp.New(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("build OTLP HTTP trace exporter: %w", err)
	}
	obsExp := &observedExporter{inner: rawExp}

	res := resource.NewSchemaless(
		attribute.String("service.name", svcName),
		attribute.String("service.version", svcVer),
	)
	// Server-governed sampling ONLY: TraceIDRatioBased directly ignores untrusted remote sampled flags.
	// Non-blocking BatchSpanProcessor drops spans when queue is full rather than blocking business work.
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.TraceIDRatioBased(cfg.SampleRatio)),
		sdktrace.WithRawSpanLimits(sdktrace.SpanLimits{
			AttributeCountLimit:       32,
			AttributeValueLengthLimit: 256,
			EventCountLimit:           16,
			LinkCountLimit:            8,
		}),
		sdktrace.WithBatcher(
			obsExp,
			sdktrace.WithMaxQueueSize(cfg.MaxQueueSize),
			sdktrace.WithMaxExportBatchSize(cfg.MaxExportBatchSize),
			sdktrace.WithExportTimeout(cfg.ExportTimeout),
		),
	)

	return &OTelTracer{
		configured: true,
		provider:   tp,
		tracer:     tp.Tracer("github.com/PenHsuanWang/event-works"),
		exporter:   obsExp,
	}, nil
}

// StartHTTPSpan begins a server-governed HTTP root span, optionally linking a validated
// incoming W3C traceparent without letting untrusted remote flags bypass local sampling.
func (t *OTelTracer) StartHTTPSpan(ctx context.Context, name string, incoming application.TraceParent) (context.Context, application.Span, application.TraceParent) {
	if t == nil || !t.configured || t.tracer == nil {
		return ctx, nopOTelSpan{}, incoming
	}
	var opts []trace.SpanStartOption
	opts = append(opts, trace.WithSpanKind(trace.SpanKindServer))
	if sc, ok := spanContextFromTraceParent(incoming); ok {
		opts = append(opts, trace.WithLinks(trace.Link{SpanContext: sc}))
	}
	// Start as a fresh server-governed root context so remote sampled flag cannot override local sampler.
	rootCtx := trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	spanCtx, span := t.tracer.Start(rootCtx, name, opts...)
	return spanCtx, &otelSpanWrapper{span: span}, traceParentFromSpanContext(span.SpanContext())
}

// StartAsyncSpan begins an independent worker or relay span linked to the immutable
// persisted TraceParent via OpenTelemetry span links (never holding an HTTP span open).
func (t *OTelTracer) StartAsyncSpan(ctx context.Context, name string, link application.SpanLink, phase string) (context.Context, application.Span, application.TraceParent) {
	if t == nil || !t.configured || t.tracer == nil {
		return ctx, nopOTelSpan{}, link.TraceParent
	}
	var opts []trace.SpanStartOption
	opts = append(opts, trace.WithSpanKind(trace.SpanKindInternal))
	if phase != "" {
		opts = append(opts, trace.WithAttributes(attribute.String("eventworks.phase", normalizePhase(phase))))
	}
	if sc, ok := spanContextFromTraceParent(link.TraceParent); ok {
		opts = append(opts, trace.WithLinks(trace.Link{SpanContext: sc}))
	}
	rootCtx := trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	spanCtx, span := t.tracer.Start(rootCtx, name, opts...)
	return spanCtx, &otelSpanWrapper{span: span}, traceParentFromSpanContext(span.SpanContext())
}

// Shutdown flushes and closes the tracer provider strictly within ctx deadline.
func (t *OTelTracer) Shutdown(ctx context.Context) error {
	if t == nil || !t.configured || t.provider == nil {
		return nil
	}
	return t.provider.Shutdown(ctx)
}

// DependencyObservation reports honest cached telemetry exporter health for /api/v1/runtime/status.
func (t *OTelTracer) DependencyObservation(staleAfter time.Duration) application.DependencyObservation {
	if t == nil || !t.configured || t.exporter == nil {
		return application.DependencyObservation{
			Name:   "telemetry",
			Status: application.DependencyNotConfigured,
		}
	}
	return t.exporter.observation(staleAfter)
}

type otelSpanWrapper struct {
	span trace.Span
}

func (w *otelSpanWrapper) SetStatusError(code string) {
	if w == nil || w.span == nil {
		return
	}
	w.span.SetStatus(codes.Error, normalizeReason(code))
}

func (w *otelSpanWrapper) End() {
	if w == nil || w.span == nil {
		return
	}
	w.span.End()
}

type nopOTelSpan struct{}

func (nopOTelSpan) SetStatusError(string) {}
func (nopOTelSpan) End()                  {}

func spanContextFromTraceParent(tp application.TraceParent) (trace.SpanContext, bool) {
	if tp.IsZero() {
		return trace.SpanContext{}, false
	}
	tid, err := trace.TraceIDFromHex(tp.TraceID())
	if err != nil || !tid.IsValid() {
		return trace.SpanContext{}, false
	}
	sid, err := trace.SpanIDFromHex(tp.SpanID())
	if err != nil || !sid.IsValid() {
		return trace.SpanContext{}, false
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: 0, // Do not honor untrusted remote sampling flags.
		Remote:     true,
	}), true
}

func traceParentFromSpanContext(sc trace.SpanContext) application.TraceParent {
	if !sc.IsValid() {
		return ""
	}
	flags := "00"
	if sc.IsSampled() {
		flags = "01"
	}
	raw := fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), flags)
	tp, err := application.ParseTraceParent(raw)
	if err != nil {
		return ""
	}
	return tp
}

type observedExporter struct {
	inner      sdktrace.SpanExporter
	mu         sync.Mutex
	hasRun     bool
	lastOK     bool
	lastAt     time.Time
	exportFail uint64
}

func (e *observedExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	err := e.inner.ExportSpans(ctx, spans)
	e.mu.Lock()
	e.hasRun = true
	e.lastOK = err == nil
	e.lastAt = time.Now().UTC()
	if err != nil {
		e.exportFail++
	}
	e.mu.Unlock()
	return err
}

func (e *observedExporter) Shutdown(ctx context.Context) error {
	return e.inner.Shutdown(ctx)
}

func (e *observedExporter) observation(staleAfter time.Duration) application.DependencyObservation {
	e.mu.Lock()
	hasRun := e.hasRun
	lastOK := e.lastOK
	lastAt := e.lastAt
	e.mu.Unlock()
	if !hasRun {
		return application.DependencyObservation{
			Name:       "telemetry",
			Status:     application.DependencyUnknown,
			StaleAfter: staleAfter,
		}
	}
	ts := lastAt
	if staleAfter > 0 && time.Since(lastAt) > staleAfter {
		return application.DependencyObservation{
			Name:       "telemetry",
			Status:     application.DependencyStale,
			ObservedAt: &ts,
			StaleAfter: staleAfter,
		}
	}
	status := application.DependencyUnavailable
	if lastOK {
		status = application.DependencyHealthy
	}
	return application.DependencyObservation{
		Name:       "telemetry",
		Status:     status,
		ObservedAt: &ts,
		StaleAfter: staleAfter,
	}
}
