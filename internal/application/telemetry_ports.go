package application

import (
	"context"
	"time"
)

// DependencyHealthState classifies bounded dependency observations (Decision W).
type DependencyHealthState string

const (
	DependencyHealthy       DependencyHealthState = "healthy"
	DependencyUnavailable   DependencyHealthState = "unavailable"
	DependencyStale         DependencyHealthState = "stale"
	DependencyUnknown       DependencyHealthState = "unknown"
	DependencyNotConfigured DependencyHealthState = "not_configured"
)

// DependencyObservation captures a bounded, cached dependency probe with explicit timestamp.
type DependencyObservation struct {
	Name       string
	Status     DependencyHealthState
	ObservedAt *time.Time
	StaleAfter time.Duration
}

// SafeRuntimeLimits exposes only non-secret configured runtime bounds for GET /api/v1/runtime/status.
type SafeRuntimeLimits struct {
	WorkerSlots      int
	RelaySlots       int
	MaxActiveJobs    int64
	MaxLogicalBytes  int64
	MaxBodyBytes     int64
	MaxPayloadBytes  int64
	DefaultPageLimit int
	MaxPageLimit     int
}

// RuntimeStatusSnapshot carries safe runtime and dependency diagnostics (Decision W).
// Never includes credentials, DSNs, internal hosts, or raw secret-bearing configuration.
type RuntimeStatusSnapshot struct {
	ObservedAt       time.Time
	BuildVersion     string
	Profile          string
	BusinessEnabled  bool
	Ready            bool
	ConfigGeneration int64
	IntegrityBlocked bool
	ActiveWorkers    int
	ActivePublishers int
	Limits           SafeRuntimeLimits
	Dependencies     []DependencyObservation
}

// RuntimeStatusProvider supplies live cached runtime and dependency observations to OperationsService.
type RuntimeStatusProvider interface {
	RuntimeStatusSnapshot(ctx context.Context) RuntimeStatusSnapshot
}

// MetricsRecorder is the narrow consumer-owned instrumentation port for bounded
// Prometheus-compatible metrics (Decision V). Domain and application packages never
// import concrete telemetry SDKs.
type MetricsRecorder interface {
	ObserveHTTPRequest(routeTemplate, method string, statusCode int, dur time.Duration)
	IncJobAccepted(pipeline string)
	IncJobStateTransition(phase, outcome string)
	ObserveProcessingDuration(processorID, outcome string, dur time.Duration)
	ObservePublicationDuration(outcome string, dur time.Duration)
	ObserveJobEndToEndDuration(pipeline, outcome string, dur time.Duration)
	AddActiveWorkers(delta int)
	AddActivePublishers(delta int)
	IncRetry(phase, reason string)
	IncLeaseLost(phase, reason string)
	SetDependencyUp(dependency string, up bool, observedAt time.Time)
	SetBacklogSnapshot(snap BacklogSnapshot, ok bool)
}

// Span is a narrow application-owned handle for a single trace span.
type Span interface {
	SetStatusError(code string)
	End()
}

// SpanLink references an upstream asynchronous W3C traceparent without holding
// an HTTP span open across durable worker or relay execution (Decision V).
type SpanLink struct {
	TraceParent TraceParent
}

// Tracer is the narrow consumer-owned trace linkage port (Decision V).
type Tracer interface {
	// StartHTTPSpan begins a server-governed HTTP span, optionally linking/continuing
	// from a validated incoming W3C traceparent without letting remote sampling flags
	// override local sampling policy. Returns the updated context, span handle, and
	// the server-generated canonical W3C traceparent (empty if tracing disabled/unsampled).
	StartHTTPSpan(ctx context.Context, name string, incoming TraceParent) (context.Context, Span, TraceParent)
	// StartAsyncSpan begins a worker or relay attempt span linked to the immutable
	// persisted TraceParent via OpenTelemetry span links.
	StartAsyncSpan(ctx context.Context, name string, link SpanLink, phase string) (context.Context, Span, TraceParent)
}

// NopMetricsRecorder is a zero-allocation no-op MetricsRecorder default.
type NopMetricsRecorder struct{}

func (NopMetricsRecorder) ObserveHTTPRequest(string, string, int, time.Duration)    {}
func (NopMetricsRecorder) IncJobAccepted(string)                                    {}
func (NopMetricsRecorder) IncJobStateTransition(string, string)                     {}
func (NopMetricsRecorder) ObserveProcessingDuration(string, string, time.Duration)  {}
func (NopMetricsRecorder) ObservePublicationDuration(string, time.Duration)         {}
func (NopMetricsRecorder) ObserveJobEndToEndDuration(string, string, time.Duration) {}
func (NopMetricsRecorder) AddActiveWorkers(int)                                     {}
func (NopMetricsRecorder) AddActivePublishers(int)                                  {}
func (NopMetricsRecorder) IncRetry(string, string)                                  {}
func (NopMetricsRecorder) IncLeaseLost(string, string)                              {}
func (NopMetricsRecorder) SetDependencyUp(string, bool, time.Time)                  {}
func (NopMetricsRecorder) SetBacklogSnapshot(BacklogSnapshot, bool)                 {}

// NopTracer is a zero-allocation no-op Tracer default.
type NopTracer struct{}

type nopSpan struct{}

func (nopSpan) SetStatusError(string) {}
func (nopSpan) End()                  {}

func (NopTracer) StartHTTPSpan(ctx context.Context, _ string, incoming TraceParent) (context.Context, Span, TraceParent) {
	return ctx, nopSpan{}, incoming
}

func (NopTracer) StartAsyncSpan(ctx context.Context, _ string, link SpanLink, _ string) (context.Context, Span, TraceParent) {
	return ctx, nopSpan{}, link.TraceParent
}
