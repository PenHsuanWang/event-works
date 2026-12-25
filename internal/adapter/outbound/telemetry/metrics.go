// Package telemetry implements the outbound Prometheus metrics collector,
// OpenTelemetry trace linkage adapter, and protected diagnostic HTTP listener
// for EventWorks (Decisions V & W).
//
// It is the sole production owner of github.com/prometheus/client_golang and
// go.opentelemetry.io/otel modules.
package telemetry

import (
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const (
	// MaxPipelineMetricBuckets caps distinct pipeline metric label values; overflow maps to "other" (Decision V).
	MaxPipelineMetricBuckets = 32
	// MaxProcessorMetricBuckets caps distinct processor metric label values; overflow maps to "other".
	MaxProcessorMetricBuckets = 32
	// MaxApplicationMetricSeries is the exact conservative theoretical maximum total
	// Prometheus time series across all 22 EventWorks application-defined metric families
	// under full permitted label Cartesian products, including every configured histogram
	// bucket, the +Inf bucket, _sum, and _count (F04-B):
	//
	//   - eventworks_http_requests_total:              15 routes * 8 methods * 5 status_classes          =    600
	//   - eventworks_http_request_duration_seconds:    15 * 8 * 5 * (11 buckets + +Inf + sum + count=14) =  8,400
	//   - eventworks_jobs_accepted_total:              33 pipelines (32 + "other")                       =     33
	//   - eventworks_job_state_transitions_total:      5 phases * 15 outcomes                            =     75
	//   - eventworks_processing_duration_seconds:      33 processors * 8 proc_outcomes * 14              =  3,696
	//   - eventworks_publication_duration_seconds:     8 pub_outcomes * 14                               =    112
	//   - eventworks_job_end_to_end_duration_seconds:  33 pipelines * 3 e2e_outcomes * (12+3=15)         =  1,485
	//   - eventworks_backlog_jobs:                     2 backlog phases                                  =      2
	//   - eventworks_oldest_pending_seconds:           2 backlog phases                                  =      2
	//   - eventworks_backlog_scrape_success:           1                                                 =      1
	//   - eventworks_backlog_observation_timestamp_s:  1                                                 =      1
	//   - eventworks_active_workers:                   1                                                 =      1
	//   - eventworks_active_publishers:                1                                                 =      1
	//   - eventworks_retries_total:                    5 phases * 11 reasons                             =     55
	//   - eventworks_lease_lost_total:                 5 phases * 11 reasons                             =     55
	//   - eventworks_dependency_up:                    4 dependencies (3 + "other")                      =      4
	//   - eventworks_dependency_observation_ts:        4 dependencies                                    =      4
	//   - eventworks_build_info:                       1 fixed build version                             =      1
	//   - eventworks_db_pool_{acquired,idle,total,max}:4                                                 =      4
	//   TOTAL EXACT MAXIMUM = 14,532 series (verified deterministically in telemetry_test.go).
	MaxApplicationMetricSeries = 14532
)

// PoolStatsSnapshot carries bounded PostgreSQL pool counters without importing pgxpool.
type PoolStatsSnapshot struct {
	AcquiredConns int32
	IdleConns     int32
	TotalConns    int32
	MaxConns      int32
}

// MetricsConfig configures the dedicated non-global Prometheus registry and bounded label allowlists.
type MetricsConfig struct {
	BuildVersion         string
	ConfiguredPipelines  []string
	ConfiguredProcessors []string
	PoolStats            func() PoolStatsSnapshot
}

// PrometheusMetrics implements application.MetricsRecorder using a dedicated
// non-global prometheus.Registry with strictly allowlisted, finite-cardinality labels.
type PrometheusMetrics struct {
	registry        *prometheus.Registry
	allowedPipes    map[string]struct{}
	allowedProcs    map[string]struct{}
	httpRequests    *prometheus.CounterVec
	httpDuration    *prometheus.HistogramVec
	jobsAccepted    *prometheus.CounterVec
	transitions     *prometheus.CounterVec
	procDuration    *prometheus.HistogramVec
	pubDuration     *prometheus.HistogramVec
	e2eDuration     *prometheus.HistogramVec
	backlogJobs     *prometheus.GaugeVec
	oldestPending   *prometheus.GaugeVec
	backlogScrapeOK prometheus.Gauge
	backlogObsTS    prometheus.Gauge
	activeWorkers   prometheus.Gauge
	activePubs      prometheus.Gauge
	retries         *prometheus.CounterVec
	leaseLost       *prometheus.CounterVec
	dependencyUp    *prometheus.GaugeVec
	dependencyObsTS *prometheus.GaugeVec
	buildInfo       *prometheus.GaugeVec
}

var _ application.MetricsRecorder = (*PrometheusMetrics)(nil)

// NewPrometheusMetrics constructs an isolated Prometheus registry containing the
// canonical eventworks_* metrics, Go runtime/process collectors, and bounded DB pool stats.
func NewPrometheusMetrics(cfg MetricsConfig) *PrometheusMetrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	if cfg.PoolStats != nil {
		reg.MustRegister(&pgPoolCollector{stats: cfg.PoolStats})
	}

	buildVer := strings.TrimSpace(cfg.BuildVersion)
	if buildVer == "" || len(buildVer) > 64 {
		buildVer = "dev"
	}

	m := &PrometheusMetrics{
		registry:     reg,
		allowedPipes: buildBoundedSet(cfg.ConfiguredPipelines, MaxPipelineMetricBuckets),
		allowedProcs: buildBoundedSet(cfg.ConfiguredProcessors, MaxProcessorMetricBuckets),
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "eventworks_http_requests_total",
			Help: "Total HTTP requests observed by allowlisted route template, method, and status class.",
		}, []string{"route", "method", "status_class"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "eventworks_http_request_duration_seconds",
			Help:    "HTTP request handling latency in seconds (candidate buckets, not SLO).",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"route", "method", "status_class"}),
		jobsAccepted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "eventworks_jobs_accepted_total",
			Help: "Total newly committed durable jobs (excludes replays and unresolved T1 commits).",
		}, []string{"pipeline"}),
		transitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "eventworks_job_state_transitions_total",
			Help: "Observed durable job lifecycle transitions by phase and normalized outcome.",
		}, []string{"phase", "outcome"}),
		procDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "eventworks_processing_duration_seconds",
			Help:    "Processing attempt duration in seconds by bounded processor ID and outcome.",
			Buckets: []float64{0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"processor", "outcome"}),
		pubDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "eventworks_publication_duration_seconds",
			Help:    "Publication attempt duration in seconds by normalized outcome.",
			Buckets: []float64{0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"outcome"}),
		e2eDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "eventworks_job_end_to_end_duration_seconds",
			Help:    "End-to-end duration from durable admission to confirmed T7 COMPLETED transition timestamp (durable transition-time proxy) in seconds.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300},
		}, []string{"pipeline", "outcome"}),
		backlogJobs: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "eventworks_backlog_jobs",
			Help: "Cached global DB-derived backlog jobs by phase (do NOT sum across replicas; take max/single collector).",
		}, []string{"phase"}),
		oldestPending: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "eventworks_oldest_pending_seconds",
			Help: "Cached global DB-derived oldest pending job age in seconds by phase (do NOT sum across replicas).",
		}, []string{"phase"}),
		backlogScrapeOK: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "eventworks_backlog_scrape_success",
			Help: "1 if the last cached DB backlog observation succeeded, 0 if failed.",
		}),
		backlogObsTS: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "eventworks_backlog_observation_timestamp_seconds",
			Help: "Unix timestamp of the last successful cached DB backlog observation.",
		}),
		activeWorkers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "eventworks_active_workers",
			Help: "Current number of occupied processing worker slots on this instance.",
		}),
		activePubs: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "eventworks_active_publishers",
			Help: "Current number of occupied publication relay slots on this instance.",
		}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "eventworks_retries_total",
			Help: "Total durable retries scheduled or triggered by phase and normalized reason.",
		}, []string{"phase", "reason"}),
		leaseLost: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "eventworks_lease_lost_total",
			Help: "Total lost/expired worker or relay leases observed by phase and normalized reason.",
		}, []string{"phase", "reason"}),
		dependencyUp: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "eventworks_dependency_up",
			Help: "1 if the last bounded dependency probe succeeded, 0 otherwise.",
		}, []string{"dependency"}),
		dependencyObsTS: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "eventworks_dependency_observation_timestamp_seconds",
			Help: "Unix timestamp of the last bounded dependency observation.",
		}, []string{"dependency"}),
		buildInfo: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "eventworks_build_info",
			Help: "Static build identity metric (always 1).",
		}, []string{"version"}),
	}

	reg.MustRegister(
		m.httpRequests,
		m.httpDuration,
		m.jobsAccepted,
		m.transitions,
		m.procDuration,
		m.pubDuration,
		m.e2eDuration,
		m.backlogJobs,
		m.oldestPending,
		m.backlogScrapeOK,
		m.backlogObsTS,
		m.activeWorkers,
		m.activePubs,
		m.retries,
		m.leaseLost,
		m.dependencyUp,
		m.dependencyObsTS,
		m.buildInfo,
	)
	m.buildInfo.WithLabelValues(buildVer).Set(1)
	return m
}

// Registry returns the dedicated non-global Prometheus registry for testing or scraping.
func (m *PrometheusMetrics) Registry() *prometheus.Registry {
	return m.registry
}

// Handler returns the HTTP scrape handler bound exclusively to this dedicated registry.
func (m *PrometheusMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *PrometheusMetrics) ObserveHTTPRequest(routeTemplate, method string, statusCode int, dur time.Duration) {
	route := normalizeRoute(routeTemplate)
	meth := normalizeMethod(method)
	sc := normalizeStatusClass(statusCode)
	m.httpRequests.WithLabelValues(route, meth, sc).Inc()
	m.httpDuration.WithLabelValues(route, meth, sc).Observe(nonNegSeconds(dur))
}

func (m *PrometheusMetrics) IncJobAccepted(pipeline string) {
	m.jobsAccepted.WithLabelValues(m.normalizePipeline(pipeline)).Inc()
}

func (m *PrometheusMetrics) IncJobStateTransition(phase, outcome string) {
	m.transitions.WithLabelValues(normalizePhase(phase), normalizeOutcome(outcome)).Inc()
}

func (m *PrometheusMetrics) ObserveProcessingDuration(processorID, outcome string, dur time.Duration) {
	m.procDuration.WithLabelValues(m.normalizeProcessor(processorID), normalizeProcessingOutcome(outcome)).Observe(nonNegSeconds(dur))
}

func (m *PrometheusMetrics) ObservePublicationDuration(outcome string, dur time.Duration) {
	m.pubDuration.WithLabelValues(normalizePublicationOutcome(outcome)).Observe(nonNegSeconds(dur))
}

func (m *PrometheusMetrics) ObserveJobEndToEndDuration(pipeline, outcome string, dur time.Duration) {
	m.e2eDuration.WithLabelValues(m.normalizePipeline(pipeline), normalizeE2EOutcome(outcome)).Observe(nonNegSeconds(dur))
}

func (m *PrometheusMetrics) AddActiveWorkers(delta int) {
	m.activeWorkers.Add(float64(delta))
}

func (m *PrometheusMetrics) AddActivePublishers(delta int) {
	m.activePubs.Add(float64(delta))
}

func (m *PrometheusMetrics) IncRetry(phase, reason string) {
	m.retries.WithLabelValues(normalizePhase(phase), normalizeReason(reason)).Inc()
}

func (m *PrometheusMetrics) IncLeaseLost(phase, reason string) {
	m.leaseLost.WithLabelValues(normalizePhase(phase), normalizeReason(reason)).Inc()
}

func (m *PrometheusMetrics) SetDependencyUp(dependency string, up bool, observedAt time.Time) {
	dep := normalizeDependency(dependency)
	if up {
		m.dependencyUp.WithLabelValues(dep).Set(1)
	} else {
		m.dependencyUp.WithLabelValues(dep).Set(0)
	}
	if !observedAt.IsZero() {
		m.dependencyObsTS.WithLabelValues(dep).Set(float64(observedAt.UTC().Unix()))
	}
}

func (m *PrometheusMetrics) SetBacklogSnapshot(snap application.BacklogSnapshot, ok bool) {
	if !ok {
		m.backlogScrapeOK.Set(0)
		return
	}
	m.backlogScrapeOK.Set(1)
	m.backlogJobs.WithLabelValues("processing").Set(float64(snap.ProcessingBacklog))
	m.backlogJobs.WithLabelValues("publication").Set(float64(snap.PublicationBacklog))
	m.oldestPending.WithLabelValues("processing").Set(snap.OldestPendingProcessingSeconds)
	m.oldestPending.WithLabelValues("publication").Set(snap.OldestPendingPublicationSeconds)
	if !snap.ObservedAt.IsZero() {
		m.backlogObsTS.Set(float64(snap.ObservedAt.UTC().Unix()))
	}
}

func (m *PrometheusMetrics) normalizePipeline(p string) string {
	if _, ok := m.allowedPipes[p]; ok {
		return p
	}
	return "other"
}

func (m *PrometheusMetrics) normalizeProcessor(p string) string {
	if _, ok := m.allowedProcs[p]; ok {
		return p
	}
	return "other"
}

func buildBoundedSet(items []string, maxSize int) map[string]struct{} {
	cp := slices.Clone(items)
	slices.Sort(cp)
	out := make(map[string]struct{}, min(len(cp), maxSize))
	for _, s := range cp {
		s = strings.TrimSpace(s)
		if s == "" || len(out) >= maxSize {
			continue
		}
		out[s] = struct{}{}
	}
	return out
}

func normalizeRoute(r string) string {
	switch r {
	case "/healthz", "/readyz",
		"/api/v1/jobs",
		"/api/v1/jobs/{id}",
		"/api/v1/jobs/{id}/input",
		"/api/v1/jobs/{id}/result",
		"/api/v1/jobs/{id}/events",
		"/api/v1/jobs/{id}/retry",
		"/api/v1/pipelines",
		"/api/v1/publications",
		"/api/v1/publications/{id}",
		"/api/v1/publications/{id}/retry",
		"/api/v1/overview",
		"/api/v1/runtime/status":
		return r
	default:
		return "other"
	}
}

func normalizeMethod(m string) string {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodOptions:
		return m
	default:
		return "OTHER"
	}
}

func normalizeStatusClass(code int) string {
	switch {
	case code >= 200 && code < 300:
		return "2xx"
	case code >= 300 && code < 400:
		return "3xx"
	case code >= 400 && code < 500:
		return "4xx"
	case code >= 500 && code < 600:
		return "5xx"
	default:
		return "other"
	}
}

func normalizePhase(p string) string {
	switch p {
	case "admission", "processing", "publication", "reaper":
		return p
	default:
		return "other"
	}
}

func normalizeOutcome(o string) string {
	switch o {
	case "accepted", "replayed", "processed", "completed",
		"retryable_failure", "permanent_failure", "timeout",
		"canceled", "ambiguous", "stale_lease", "operator_requeued",
		"reaped_recovered", "reaped_failed", "corrupt_isolated":
		return o
	default:
		return "other"
	}
}

func normalizeProcessingOutcome(o string) string {
	switch o {
	case "processed", "retryable_failure", "permanent_failure",
		"timeout", "canceled", "ambiguous", "stale_lease":
		return o
	default:
		return "other"
	}
}

func normalizePublicationOutcome(o string) string {
	switch o {
	case "completed", "retryable_failure", "permanent_failure",
		"timeout", "canceled", "ambiguous", "stale_lease":
		return o
	default:
		return "other"
	}
}

func normalizeE2EOutcome(o string) string {
	switch o {
	case "completed", "permanent_failure":
		return o
	default:
		return "other"
	}
}

func normalizeReason(r string) string {
	switch r {
	case "transient_error", "broker_timeout", "broker_unavailable",
		"broker_ambiguous", "lease_expired", "operator_retry",
		"attempt_timeout", "reaper_recovery", "stale_fence", "deadline_exhausted":
		return r
	default:
		return "other"
	}
}

func normalizeDependency(d string) string {
	switch d {
	case "postgresql", "kafka", "telemetry":
		return d
	default:
		return "other"
	}
}

func nonNegSeconds(d time.Duration) float64 {
	if d < 0 {
		return 0
	}
	return d.Seconds()
}

type pgPoolCollector struct {
	stats func() PoolStatsSnapshot
}

var (
	descPoolAcquired = prometheus.NewDesc("eventworks_db_pool_acquired_conns", "Currently acquired PostgreSQL pool connections.", nil, nil)
	descPoolIdle     = prometheus.NewDesc("eventworks_db_pool_idle_conns", "Currently idle PostgreSQL pool connections.", nil, nil)
	descPoolTotal    = prometheus.NewDesc("eventworks_db_pool_total_conns", "Total open PostgreSQL pool connections.", nil, nil)
	descPoolMax      = prometheus.NewDesc("eventworks_db_pool_max_conns", "Configured maximum PostgreSQL pool connections.", nil, nil)
)

func (c *pgPoolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- descPoolAcquired
	ch <- descPoolIdle
	ch <- descPoolTotal
	ch <- descPoolMax
}

func (c *pgPoolCollector) Collect(ch chan<- prometheus.Metric) {
	st := c.stats()
	ch <- prometheus.MustNewConstMetric(descPoolAcquired, prometheus.GaugeValue, float64(st.AcquiredConns))
	ch <- prometheus.MustNewConstMetric(descPoolIdle, prometheus.GaugeValue, float64(st.IdleConns))
	ch <- prometheus.MustNewConstMetric(descPoolTotal, prometheus.GaugeValue, float64(st.TotalConns))
	ch <- prometheus.MustNewConstMetric(descPoolMax, prometheus.GaugeValue, float64(st.MaxConns))
}
