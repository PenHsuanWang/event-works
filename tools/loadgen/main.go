// Command loadgen is a standard-library-only synthetic load and soak harness
// for EW-PR07 capacity and resilience qualification (Decisions AA & Z-1; F01, F04, F05).
//
// Safety and correctness boundaries:
//   - Produces exact canonical EventWorks admission envelopes (`pipeline`,
//     `payload`, `metadata.correlation_id`) matching httpapi.ParseAdmissionEnvelope.
//   - Defaults to loopback http://127.0.0.1:8080; rejects redirects, URL userinfo/
//     query/fragments, placeholder hosts (*.example.invalid), production-named hosts,
//     and unconfirmed external targets.
//   - Generates a unique crypto-random run identity per execution by default so
//     independent workload repetitions never accidentally collide on Idempotency-Key.
//   - Uses overflow-safe Z-1 no-purge logical & physical storage estimation
//     accounting for retained bytes and durable active-job reservations.
//   - Handles canonical HTTP error codes (429 CAPACITY_EXCEEDED, 503 CAPACITY_UNAVAILABLE,
//     503 DEPENDENCY_UNAVAILABLE), strictly validates 200/202 JobResponse DTOs,
//     preserves unknown outcomes until authoritative 200/202 reconciliation,
//     evaluates mandatory stop conditions during warm-up and measured stages,
//     separates cohorts & measurement windows, and reads authoritative COMPLETED
//     history timestamps from GET /api/v1/jobs/{id}/events.
//   - Never reads bearer tokens from CLI flags or logs secret-bearing values.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	maxResponseBodyBytes  int64 = 262144
	maxEnvelopeBodyBytes        = 262144
	maxAllowedPayload           = 131072
	minAllowedPayload           = 128
	maxAllowedRPS               = 500.0
	maxAllowedConcurrency       = 64
	// Supports the approved 2-hour soak protocol plus up to 15m warm-up (F05).
	maxAllowedRunDuration  = 2*time.Hour + 15*time.Minute
	maxReconcileTimeout    = 30 * time.Minute
	maxReconcileWorkers    = 16
	maxTimelinePagesPerJob = 10
)

// Config governs one bounded synthetic qualification stage.
type Config struct {
	TargetURL                string
	AllowAuthorizedTarget    bool
	ConfirmTargetHost        string
	AllowInsecureTestHTTP    bool
	PipelineID               string
	ProcessorProfile         string // "transform" or "passthrough"
	PayloadBytes             int
	RateRPS                  float64
	Concurrency              int
	Warmup                   time.Duration
	Duration                 time.Duration
	RequestTimeout           time.Duration
	ReconcileTimeout         time.Duration
	RunID                    string // Empty generates a unique crypto-random run ID per execution.
	BearerTokenEnv           string
	MaxUnexpected5xxRatio    float64
	MinSamplesForAbort       int
	LogicalStorageBudget     int64
	PhysicalStorageBudget    int64 // Optional explicit physical DB/WAL ceiling (0 = advisory 3x estimate only).
	CurrentRetainedBytes     int64
	MaxResultBytes           int64
	MaxEventValueBytes       int64
	MaxActiveJobs            int
	ExpectPositiveAdmissions bool // Default true: zero measured valid admissions fails qualification.
	AllowHistoricalReplays   bool // Default false: unexpected first-attempt 200 replays fail qualification.
	StageIndex               int
	TotalStages              int
	DryRunEstimateOnly       bool
	SkipCompletionTracking   bool
}

// DefaultConfig returns safe local loopback defaults for a 1 KiB @ 10 req/s stage.
func DefaultConfig() Config {
	return Config{
		TargetURL:                "http://127.0.0.1:8080",
		PipelineID:               "transform-demo",
		ProcessorProfile:         "transform",
		PayloadBytes:             1024,
		RateRPS:                  10,
		Concurrency:              4,
		Warmup:                   5 * time.Second,
		Duration:                 30 * time.Second,
		RequestTimeout:           10 * time.Second,
		ReconcileTimeout:         30 * time.Second,
		RunID:                    "",
		BearerTokenEnv:           "EVENTWORKS_LOADGEN_BEARER_TOKEN",
		MaxUnexpected5xxRatio:    0.01,
		MinSamplesForAbort:       20,
		LogicalStorageBudget:     268435456, // 256 MiB dev default ceiling
		PhysicalStorageBudget:    0,
		CurrentRetainedBytes:     0,
		MaxResultBytes:           131072,
		MaxEventValueBytes:       262144,
		MaxActiveJobs:            1000,
		ExpectPositiveAdmissions: true,
		AllowHistoricalReplays:   false,
		StageIndex:               1,
		TotalStages:              1,
	}
}

// StorageEstimate records overflow-safe pre-flight Z-1 no-purge logical and
// physical storage sizing, including durable active-job reservations (F05).
type StorageEstimate struct {
	TotalPlannedRequests       int64 `json:"total_planned_requests"`
	PerJobInputBytes           int64 `json:"per_job_input_bytes"`
	PerJobEstimatedResult      int64 `json:"per_job_estimated_result_bytes"`
	PerJobEstimatedEvent       int64 `json:"per_job_estimated_event_bytes"`
	PerJobReservationBytes     int64 `json:"per_job_reservation_bytes"`
	DurableReservationJobs     int64 `json:"durable_reservation_jobs"`
	CurrentRetainedBytes       int64 `json:"current_retained_bytes"`
	ProjectedCommittedBytes    int64 `json:"projected_committed_bytes"`
	ProjectedPeakLogicalBytes  int64 `json:"projected_peak_logical_bytes"`
	EstimatedPhysicalWALBytes  int64 `json:"estimated_physical_wal_bytes"`
	LogicalStorageBudgetBytes  int64 `json:"logical_storage_budget_bytes"`
	PhysicalStorageBudgetBytes int64 `json:"physical_storage_budget_bytes,omitempty"`
	LogicalHeadroomBytes       int64 `json:"logical_headroom_bytes"`
	PhysicalHeadroomBytes      int64 `json:"physical_headroom_bytes,omitempty"`
	WithinLogicalBudget        bool  `json:"within_logical_budget"`
	WithinPhysicalBudget       bool  `json:"within_physical_budget"`
	WithinBudget               bool  `json:"within_budget"`
}

// LatencySummary summarizes observed latencies in milliseconds with explicit timestamp basis.
type LatencySummary struct {
	TimestampBasis string  `json:"timestamp_basis,omitempty"`
	Count          int     `json:"count"`
	P50Ms          float64 `json:"p50_ms"`
	P95Ms          float64 `json:"p95_ms"`
	P99Ms          float64 `json:"p99_ms"`
	MaxMs          float64 `json:"max_ms"`
}

// CohortMetrics separates scheduled, offered, admission, rejection, unknown, and
// reconciliation outcomes strictly per cohort (warm-up vs measured; F05).
type CohortMetrics struct {
	ScheduledRequests          int `json:"scheduled_requests"`
	OfferedRequests            int `json:"offered_requests"`
	AcceptedNew                int `json:"accepted_new"`
	HistoricalReplay           int `json:"historical_replay"`
	ReconciledAccepted         int `json:"reconciled_accepted"`
	QuotaRejected              int `json:"quota_rejected"`
	ClientRejected             int `json:"client_rejected"`
	RedirectRejected           int `json:"redirect_rejected"`
	Unexpected5xx              int `json:"unexpected_5xx"`
	MalformedSuccessResponses  int `json:"malformed_success_responses"`
	UnknownInitialOutcomes     int `json:"unknown_initial_outcomes"`
	UnresolvedUnknownOutcomes  int `json:"unresolved_unknown_outcomes"`
	TrackedAcceptedJobs        int `json:"tracked_accepted_jobs"`
	ConfirmedCompleted         int `json:"confirmed_completed"`
	ConfirmedCompletedInWindow int `json:"confirmed_completed_in_window"`
	PostWindowDrainCompleted   int `json:"post_window_drain_completed"`
	TerminalFailed             int `json:"terminal_failed"`
	StillActive                int `json:"still_active"`
	Unaccounted                int `json:"unaccounted"`
}

// StopConditionSummary separates harness-automated abort conditions from
// externally operator-monitored infrastructure stop conditions (F05).
type StopConditionSummary struct {
	AutomaticTriggered     bool     `json:"automatic_triggered"`
	AutomaticReason        string   `json:"automatic_reason,omitempty"`
	AutomaticPhase         string   `json:"automatic_phase,omitempty"`
	AutomaticChecks        []string `json:"automatic_checks"`
	OperatorMonitoredNotes []string `json:"operator_monitored_stop_conditions"`
}

// Report contains sanitized execution metrics, separate harness vs qualification
// status, strict cohort separation, and zero secret material (F04 & F05).
type Report struct {
	HarnessStatus                  string               `json:"harness_status"`
	QualificationStatus            string               `json:"qualification_status"`
	QualificationFailures          []string             `json:"qualification_failures,omitempty"`
	RunID                          string               `json:"run_id"`
	StageIndex                     int                  `json:"stage_index"`
	TotalStages                    int                  `json:"total_stages"`
	TargetHost                     string               `json:"target_host"`
	PipelineID                     string               `json:"pipeline_id"`
	ProcessorProfile               string               `json:"processor_profile"`
	PayloadBytes                   int                  `json:"payload_bytes"`
	OfferedRateRPS                 float64              `json:"offered_rate_rps"`
	Concurrency                    int                  `json:"concurrency"`
	WindowStartRFC3339             string               `json:"window_start_rfc3339,omitempty"`
	WindowEndRFC3339               string               `json:"window_end_rfc3339,omitempty"`
	MeasuredDurationSec            float64              `json:"measured_duration_sec"`
	StorageEstimate                StorageEstimate      `json:"storage_estimate"`
	IntegrityGateTripped           bool                 `json:"integrity_gate_tripped"`
	StopConditions                 StopConditionSummary `json:"stop_conditions"`
	WarmupCohort                   CohortMetrics        `json:"warmup_cohort"`
	MeasuredCohort                 CohortMetrics        `json:"measured_cohort"`
	AcceptedThroughputRPS          float64              `json:"accepted_throughput_rps"`
	InWindowDeliveredThroughputRPS float64              `json:"in_window_delivered_throughput_rps"`
	AdmissionLatency               LatencySummary       `json:"admission_latency"`
	DurableT7E2ELatency            LatencySummary       `json:"durable_t7_e2e_latency"`
	JobUpdatedAtProxyLatency       LatencySummary       `json:"job_updated_at_proxy_latency"`
}

// GenerateUniqueRunID produces a crypto-random canonical run identifier so
// independent workload repetitions never reuse Idempotency-Key values (F04).
func GenerateUniqueRunID() (string, error) {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate unique run id: %w", err)
	}
	return "ew-" + hex.EncodeToString(b[:]), nil
}

// ValidateRunID enforces strict canonical characters and bounded length so
// generated Idempotency-Key and correlation_id values stay within API limits.
func ValidateRunID(runID string) error {
	if len(runID) < 1 || len(runID) > 40 {
		return fmt.Errorf("run-id length must be between 1 and 40 characters")
	}
	for i := 0; i < len(runID); i++ {
		c := runID[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.'
		if !ok {
			return fmt.Errorf("run-id contains unsupported character %q", c)
		}
	}
	return nil
}

// ValidateTargetSafety enforces isolated loopback defaults and rejects URL
// userinfo, queries, fragments, non-root paths, placeholders, production-named
// hosts, and unconfirmed non-loopback targets (F04).
func ValidateTargetSafety(cfg Config) (*url.URL, error) {
	raw := strings.TrimSpace(cfg.TargetURL)
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("target URL must be a valid http:// or https:// origin")
	}
	if u.User != nil {
		return nil, fmt.Errorf("target URL must not contain embedded userinfo credentials")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("target URL must not contain query parameters or fragments")
	}
	if u.Path != "" && u.Path != "/" {
		return nil, fmt.Errorf("target URL must be a base origin without path prefix (got %q)", u.Path)
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" {
		return nil, fmt.Errorf("target URL missing hostname")
	}
	if strings.HasSuffix(host, ".example.invalid") || host == "example.invalid" {
		return nil, fmt.Errorf("refusing placeholder target host %q", host)
	}
	for _, prodToken := range []string{"prod.", ".prod.", "-prod", "production"} {
		if strings.Contains(host, prodToken) {
			return nil, fmt.Errorf("refusing production-named target host %q", host)
		}
	}

	if isLoopbackHost(host) {
		return u, nil
	}

	if !cfg.AllowAuthorizedTarget {
		return nil, fmt.Errorf("non-loopback target %q requires explicit --allow-authorized-target and --confirm-target-host", host)
	}
	if !strings.EqualFold(strings.TrimSpace(cfg.ConfirmTargetHost), host) {
		return nil, fmt.Errorf("--confirm-target-host (%q) does not match target host (%q)", cfg.ConfirmTargetHost, host)
	}
	if u.Scheme != "https" && !cfg.AllowInsecureTestHTTP {
		return nil, fmt.Errorf("non-loopback HTTP target %q requires https:// or explicit --allow-insecure-test-http for isolated tests", host)
	}
	return u, nil
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// ValidateConfig checks all numeric bounds, duration arithmetic, overflow,
// target safety, run ID bounds, and logical/physical storage budgets (F04 & F05).
func ValidateConfig(cfg Config) (*url.URL, StorageEstimate, error) {
	u, err := ValidateTargetSafety(cfg)
	if err != nil {
		return nil, StorageEstimate{}, err
	}
	if !isCanonicalID(cfg.PipelineID, 128) {
		return nil, StorageEstimate{}, fmt.Errorf("pipeline ID must be a valid canonical identifier (1..128 chars)")
	}
	if cfg.ProcessorProfile != "transform" && cfg.ProcessorProfile != "passthrough" {
		return nil, StorageEstimate{}, fmt.Errorf("processor profile must be \"transform\" or \"passthrough\"")
	}
	if cfg.PayloadBytes < minAllowedPayload || cfg.PayloadBytes > maxAllowedPayload {
		return nil, StorageEstimate{}, fmt.Errorf("payload size must be between %d and %d bytes", minAllowedPayload, maxAllowedPayload)
	}
	if cfg.RateRPS <= 0 || cfg.RateRPS > maxAllowedRPS || math.IsNaN(cfg.RateRPS) || math.IsInf(cfg.RateRPS, 0) {
		return nil, StorageEstimate{}, fmt.Errorf("rate must be > 0 and <= %.0f req/s", maxAllowedRPS)
	}
	if cfg.Concurrency < 1 || cfg.Concurrency > maxAllowedConcurrency {
		return nil, StorageEstimate{}, fmt.Errorf("concurrency must be between 1 and %d", maxAllowedConcurrency)
	}
	if cfg.Warmup < 0 || cfg.Duration <= 0 {
		return nil, StorageEstimate{}, fmt.Errorf("warmup must be >= 0 and duration must be > 0")
	}
	totalDur, ok := checkedAddDuration(cfg.Warmup, cfg.Duration)
	if !ok || totalDur <= 0 || totalDur > maxAllowedRunDuration {
		return nil, StorageEstimate{}, fmt.Errorf("warmup + duration must be > 0 and <= %s (2h soak + 15m warmup max)", maxAllowedRunDuration)
	}
	if cfg.RequestTimeout < 100*time.Millisecond || cfg.RequestTimeout > 30*time.Second {
		return nil, StorageEstimate{}, fmt.Errorf("request timeout must be between 100ms and 30s")
	}
	if cfg.ReconcileTimeout < 100*time.Millisecond || cfg.ReconcileTimeout > maxReconcileTimeout {
		return nil, StorageEstimate{}, fmt.Errorf("reconcile timeout must be between 100ms and %s", maxReconcileTimeout)
	}
	if cfg.RunID != "" {
		if err := ValidateRunID(cfg.RunID); err != nil {
			return nil, StorageEstimate{}, err
		}
	}
	if cfg.MaxUnexpected5xxRatio <= 0 || cfg.MaxUnexpected5xxRatio > 1 || math.IsNaN(cfg.MaxUnexpected5xxRatio) {
		return nil, StorageEstimate{}, fmt.Errorf("max 5xx abort threshold must be in (0, 1]")
	}
	if cfg.MinSamplesForAbort < 1 || cfg.MinSamplesForAbort > 100000 {
		return nil, StorageEstimate{}, fmt.Errorf("min samples for abort must be in [1, 100000]")
	}
	if cfg.LogicalStorageBudget <= 0 || cfg.CurrentRetainedBytes < 0 || cfg.PhysicalStorageBudget < 0 {
		return nil, StorageEstimate{}, fmt.Errorf("storage budgets must be valid non-negative integers with positive logical budget")
	}
	if cfg.MaxResultBytes <= 0 || cfg.MaxEventValueBytes <= 0 || cfg.MaxActiveJobs < 1 {
		return nil, StorageEstimate{}, fmt.Errorf("max result bytes, max event value bytes, and max active jobs must be positive")
	}
	if cfg.StageIndex < 1 || cfg.TotalStages < 1 || cfg.StageIndex > cfg.TotalStages {
		return nil, StorageEstimate{}, fmt.Errorf("stage index/total stages invalid (%d/%d)", cfg.StageIndex, cfg.TotalStages)
	}

	est, err := EstimateStorageBudget(cfg)
	if err != nil {
		return nil, StorageEstimate{}, err
	}
	if !est.WithinBudget {
		return nil, est, fmt.Errorf("projected storage exceeds configured Z-1 no-purge budget (peak_logical=%d/%d B, est_physical=%d/%d B)",
			est.ProjectedPeakLogicalBytes, est.LogicalStorageBudgetBytes, est.EstimatedPhysicalWALBytes, est.PhysicalStorageBudgetBytes)
	}
	return u, est, nil
}

// EstimateStorageBudget calculates overflow-safe Z-1 (no automatic purge)
// logical and physical storage consumption before executing a load stage,
// accounting for retained bytes and durable active-job reservations (F05).
func EstimateStorageBudget(cfg Config) (StorageEstimate, error) {
	totalDur, ok := checkedAddDuration(cfg.Warmup, cfg.Duration)
	if !ok || totalDur <= 0 {
		return StorageEstimate{}, fmt.Errorf("duration overflow in storage estimator")
	}
	plannedFloat := math.Ceil(cfg.RateRPS * totalDur.Seconds())
	if math.IsNaN(plannedFloat) || math.IsInf(plannedFloat, 0) || plannedFloat > float64(math.MaxInt64/2) {
		return StorageEstimate{}, fmt.Errorf("planned request count overflow")
	}
	planned := int64(plannedFloat)
	if planned < 1 {
		planned = 1
	}

	inputBytes := int64(cfg.PayloadBytes)
	estResult := inputBytes + 64
	if estResult > cfg.MaxResultBytes {
		estResult = cfg.MaxResultBytes
	}
	estEvent := estResult + 512
	if estEvent > cfg.MaxEventValueBytes {
		estEvent = cfg.MaxEventValueBytes
	}

	perJobRes, err := checkedAddInt64(cfg.MaxResultBytes, cfg.MaxEventValueBytes)
	if err != nil {
		return StorageEstimate{}, fmt.Errorf("per-job reservation overflow: %w", err)
	}
	// Account for durable active-job reservations up to min(planned, MaxActiveJobs),
	// NOT merely HTTP client concurrency (F05).
	durableResJobs := planned
	if int64(cfg.MaxActiveJobs) < durableResJobs {
		durableResJobs = int64(cfg.MaxActiveJobs)
	}
	if int64(cfg.Concurrency) > durableResJobs {
		durableResJobs = int64(cfg.Concurrency)
	}
	totalReserve, err := checkedMulInt64(durableResJobs, perJobRes)
	if err != nil {
		return StorageEstimate{}, fmt.Errorf("total reservation overflow: %w", err)
	}

	perJobCommitted, err := checkedAddInt64(inputBytes, estResult)
	if err != nil {
		return StorageEstimate{}, err
	}
	perJobCommitted, err = checkedAddInt64(perJobCommitted, estEvent)
	if err != nil {
		return StorageEstimate{}, err
	}
	stageCommitted, err := checkedMulInt64(planned, perJobCommitted)
	if err != nil {
		return StorageEstimate{}, fmt.Errorf("stage committed bytes overflow: %w", err)
	}
	committed, err := checkedAddInt64(cfg.CurrentRetainedBytes, stageCommitted)
	if err != nil {
		return StorageEstimate{}, fmt.Errorf("total committed bytes overflow: %w", err)
	}
	peak, err := checkedAddInt64(committed, totalReserve)
	if err != nil {
		return StorageEstimate{}, fmt.Errorf("peak logical bytes overflow: %w", err)
	}
	// Conservative 3x physical DB heap, indexes, and WAL factor.
	physicalWAL, err := checkedMulInt64(committed, 3)
	if err != nil {
		return StorageEstimate{}, fmt.Errorf("estimated physical WAL bytes overflow: %w", err)
	}

	logicalHeadroom := cfg.LogicalStorageBudget - peak
	withinLogical := peak <= cfg.LogicalStorageBudget && cfg.CurrentRetainedBytes < cfg.LogicalStorageBudget

	withinPhysical := true
	var physicalHeadroom int64
	if cfg.PhysicalStorageBudget > 0 {
		physicalHeadroom = cfg.PhysicalStorageBudget - physicalWAL
		withinPhysical = physicalWAL <= cfg.PhysicalStorageBudget
	}

	return StorageEstimate{
		TotalPlannedRequests:       planned,
		PerJobInputBytes:           inputBytes,
		PerJobEstimatedResult:      estResult,
		PerJobEstimatedEvent:       estEvent,
		PerJobReservationBytes:     perJobRes,
		DurableReservationJobs:     durableResJobs,
		CurrentRetainedBytes:       cfg.CurrentRetainedBytes,
		ProjectedCommittedBytes:    committed,
		ProjectedPeakLogicalBytes:  peak,
		EstimatedPhysicalWALBytes:  physicalWAL,
		LogicalStorageBudgetBytes:  cfg.LogicalStorageBudget,
		PhysicalStorageBudgetBytes: cfg.PhysicalStorageBudget,
		LogicalHeadroomBytes:       logicalHeadroom,
		PhysicalHeadroomBytes:      physicalHeadroom,
		WithinLogicalBudget:        withinLogical,
		WithinPhysicalBudget:       withinPhysical,
		WithinBudget:               withinLogical && withinPhysical,
	}, nil
}

// BuildSyntheticRequestBody constructs an exact canonical EventWorks admission
// envelope (`pipeline`, `payload`, `metadata.correlation_id`) conforming to
// httpapi.ParseAdmissionEnvelope and schemas/input-v1.schema.json (F01).
//
// The inner `payload` object is padded deterministically to exact targetPayloadBytes
// bytes (for 1 KiB, 10 KiB, 100 KiB, or any bounded size within [128, 131072]).
func BuildSyntheticRequestBody(pipelineID, profile, runID string, seq int64, targetPayloadBytes int) ([]byte, string, error) {
	if !isCanonicalID(pipelineID, 128) {
		return nil, "", fmt.Errorf("invalid pipeline ID %q", pipelineID)
	}
	if profile != "transform" && profile != "passthrough" {
		return nil, "", fmt.Errorf("unsupported processor profile %q", profile)
	}
	if err := ValidateRunID(runID); err != nil {
		return nil, "", err
	}
	if seq < 1 {
		return nil, "", fmt.Errorf("sequence must be >= 1")
	}
	if targetPayloadBytes < minAllowedPayload || targetPayloadBytes > maxAllowedPayload {
		return nil, "", fmt.Errorf("target payload bytes out of bounds: %d", targetPayloadBytes)
	}

	entityID := fmt.Sprintf("ent-%s-%08d", runID, seq)
	corrID := fmt.Sprintf("corr-%s-%08d", runID, seq)
	idemKey := fmt.Sprintf("ewlg-%s-%08d", runID, seq)
	if len(entityID) > 128 || len(corrID) > 128 || len(idemKey) > 128 {
		return nil, "", fmt.Errorf("generated identifiers exceed 128-char limit")
	}

	// Deterministic struct layout matching schemas/input-v1.schema.json:
	// required: entity_id (string), value (number); forbidden: processed_value.
	type syntheticPayload struct {
		EntityID string `json:"entity_id"`
		Value    int64  `json:"value"`
		Profile  string `json:"profile"`
		Pad      string `json:"pad"`
	}
	type syntheticMetadata struct {
		CorrelationID string `json:"correlation_id"`
	}
	type syntheticEnvelope struct {
		Pipeline string            `json:"pipeline"`
		Payload  json.RawMessage   `json:"payload"`
		Metadata syntheticMetadata `json:"metadata"`
	}

	p := syntheticPayload{
		EntityID: entityID,
		Value:    seq,
		Profile:  profile,
		Pad:      "",
	}
	basePayload, err := json.Marshal(p)
	if err != nil {
		return nil, "", err
	}
	if len(basePayload) > targetPayloadBytes {
		return nil, "", fmt.Errorf("base payload (%d B) exceeds requested targetPayloadBytes (%d B)", len(basePayload), targetPayloadBytes)
	}
	p.Pad = strings.Repeat("a", targetPayloadBytes-len(basePayload))
	exactPayload, err := json.Marshal(p)
	if err != nil {
		return nil, "", err
	}
	if len(exactPayload) != targetPayloadBytes {
		return nil, "", fmt.Errorf("payload sizing invariant failed: got %d B, want %d B", len(exactPayload), targetPayloadBytes)
	}

	env := syntheticEnvelope{
		Pipeline: pipelineID,
		Payload:  json.RawMessage(exactPayload),
		Metadata: syntheticMetadata{CorrelationID: corrID},
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, "", err
	}
	if len(raw) > maxEnvelopeBodyBytes {
		return nil, "", fmt.Errorf("envelope exceeds %d byte body cap (%d B)", maxEnvelopeBodyBytes, len(raw))
	}
	return raw, idemKey, nil
}

type admissionOutcomeKind int

const (
	outcomeAcceptedNew admissionOutcomeKind = iota
	outcomeHistoricalReplay
	outcomeReconciledAccepted
	outcomeQuotaRejected
	outcomeClientRejected
	outcomeRedirectRejected
	outcomeUnexpected5xx
	outcomeMalformedSuccess
	outcomeIntegrityBlocked
	outcomeUnresolvedUnknown
)

type admissionResult struct {
	kind           admissionOutcomeKind
	jobID          string
	latency        time.Duration
	hadUnknown     bool
	integrityLatch bool
}

type jobResponseDTO struct {
	JobID     string `json:"job_id"`
	Status    string `json:"status"`
	StatusURL string `json:"status_url"`
	Pipeline  string `json:"pipeline"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
}

type errorResponseDTO struct {
	Code          string `json:"code"`
	Message       string `json:"message"`
	CorrelationID string `json:"correlation_id"`
}

type timelineEntryDTO struct {
	SeqID      int64  `json:"seq_id"`
	Transition string `json:"transition"`
	At         string `json:"at"`
}

type timelinePageDTO struct {
	Items      []timelineEntryDTO `json:"items"`
	NextCursor *string            `json:"next_cursor"`
}

var validCanonicalJobStates = map[string]struct{}{
	"ACCEPTED":          {},
	"PROCESSING":        {},
	"PROCESS_RETRYING":  {},
	"PROCESSING_FAILED": {},
	"PUBLISH_PENDING":   {},
	"PUBLISH_RETRYING":  {},
	"PUBLISH_FAILED":    {},
	"COMPLETED":         {},
}

// validateAdmissionSuccessResponse enforces F04 strict response DTO validation
// before any HTTP 200/202 can be recorded as confirmed acceptance.
func validateAdmissionSuccessResponse(status int, locationHeader string, raw []byte, expectedPipeline string) (jobResponseDTO, error) {
	if status != http.StatusOK && status != http.StatusAccepted {
		return jobResponseDTO{}, fmt.Errorf("non-success status %d", status)
	}
	var dto jobResponseDTO
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&dto); err != nil {
		return jobResponseDTO{}, fmt.Errorf("malformed JSON success body: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return jobResponseDTO{}, fmt.Errorf("trailing tokens in success body")
	}
	if !isCanonicalJobID(dto.JobID) {
		return jobResponseDTO{}, fmt.Errorf("invalid canonical job_id %q", dto.JobID)
	}
	if _, ok := validCanonicalJobStates[dto.Status]; !ok {
		return jobResponseDTO{}, fmt.Errorf("invalid job status %q", dto.Status)
	}
	if status == http.StatusAccepted && dto.Status != "ACCEPTED" {
		return jobResponseDTO{}, fmt.Errorf("HTTP 202 response must carry status ACCEPTED (got %q)", dto.Status)
	}
	expectedURL := "/api/v1/jobs/" + dto.JobID
	if dto.StatusURL != expectedURL {
		return jobResponseDTO{}, fmt.Errorf("non-canonical status_url %q (want %q)", dto.StatusURL, expectedURL)
	}
	if locationHeader != "" && locationHeader != expectedURL {
		return jobResponseDTO{}, fmt.Errorf("mismatched Location header %q (want %q)", locationHeader, expectedURL)
	}
	if dto.Pipeline != "" && dto.Pipeline != expectedPipeline {
		return jobResponseDTO{}, fmt.Errorf("mismatched response pipeline %q (want %q)", dto.Pipeline, expectedPipeline)
	}
	return dto, nil
}

func isCanonicalJobID(id string) bool {
	if !isCanonicalID(id, 128) {
		return false
	}
	return id != "." && id != ".."
}

func isCanonicalID(id string, maxLen int) bool {
	if len(id) == 0 || len(id) > maxLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == ':'
		if !ok {
			return false
		}
	}
	return true
}

// buildNoRedirectClient wraps or creates an HTTP client that unconditionally
// refuses HTTP redirects so requests never escape the approved target origin (F04).
func buildNoRedirectClient(cfg Config, base *http.Client) *http.Client {
	rejectRedirect := func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	if base != nil {
		cp := *base
		cp.CheckRedirect = rejectRedirect
		if cp.Timeout <= 0 || cp.Timeout > cfg.RequestTimeout {
			cp.Timeout = cfg.RequestTimeout
		}
		return &cp
	}
	return &http.Client{
		Timeout:       cfg.RequestTimeout,
		CheckRedirect: rejectRedirect,
		Transport: &http.Transport{
			MaxIdleConns:        cfg.Concurrency,
			MaxIdleConnsPerHost: cfg.Concurrency,
			MaxConnsPerHost:     cfg.Concurrency,
			IdleConnTimeout:     30 * time.Second,
		},
	}
}

type scheduledRequest struct {
	seq      int64
	isWarmup bool
}

// Run executes one bounded synthetic qualification stage with strict cohort
// separation, warm-up & measured stop conditions, unknown outcome preservation,
// and authoritative durable T7 completion accounting.
func Run(ctx context.Context, cfg Config, bearerToken string, baseClient *http.Client) (Report, error) {
	if cfg.RunID == "" {
		genID, err := GenerateUniqueRunID()
		if err != nil {
			return Report{}, err
		}
		cfg.RunID = genID
	}

	u, est, err := ValidateConfig(cfg)
	if err != nil {
		return Report{}, err
	}

	rep := Report{
		HarnessStatus:       "COMPLETED",
		QualificationStatus: "ESTIMATE_ONLY",
		RunID:               cfg.RunID,
		StageIndex:          cfg.StageIndex,
		TotalStages:         cfg.TotalStages,
		TargetHost:          u.Host,
		PipelineID:          cfg.PipelineID,
		ProcessorProfile:    cfg.ProcessorProfile,
		PayloadBytes:        cfg.PayloadBytes,
		OfferedRateRPS:      cfg.RateRPS,
		Concurrency:         cfg.Concurrency,
		StorageEstimate:     est,
		StopConditions: StopConditionSummary{
			AutomaticChecks: []string{
				"capacity_integrity_gate_503_CAPACITY_UNAVAILABLE",
				fmt.Sprintf("unexpected_5xx_ratio_gt_%.4f_after_%d_samples", cfg.MaxUnexpected5xxRatio, cfg.MinSamplesForAbort),
				"http_redirect_escape_rejected",
				"z1_logical_and_physical_storage_preflight",
			},
			OperatorMonitoredNotes: []string{
				"postgresql_pool_exhaustion_or_lock_contention",
				"unbounded_rss_cpu_or_goroutine_growth",
				"physical_db_and_wal_disk_saturation",
				"kafka_broker_quota_or_isr_degradation",
			},
		},
	}
	if cfg.DryRunEstimateOnly {
		return rep, nil
	}

	client := buildNoRedirectClient(cfg, baseClient)

	totalDur, _ := checkedAddDuration(cfg.Warmup, cfg.Duration)
	stageCtx, cancel := context.WithTimeout(ctx, totalDur+cfg.RequestTimeout)
	defer cancel()

	windowStart := time.Now().UTC().Add(cfg.Warmup)
	windowEnd := windowStart.Add(cfg.Duration)
	rep.WindowStartRFC3339 = windowStart.Format(time.RFC3339Nano)
	rep.WindowEndRFC3339 = windowEnd.Format(time.RFC3339Nano)

	interval := time.Duration(float64(time.Second) / cfg.RateRPS)
	if interval < time.Millisecond {
		interval = time.Millisecond
	}

	jobsCh := make(chan scheduledRequest, cfg.Concurrency*2)
	var (
		mu             sync.Mutex
		admitLatencies []float64
		warmupJobIDs   = make(map[string]struct{})
		measuredJobIDs = make(map[string]struct{})
		stopTriggered  bool
		stopReason     string
		stopPhase      string
		seqCounter     int64
	)

	triggerStop := func(phase, reason string) {
		mu.Lock()
		if !stopTriggered {
			stopTriggered = true
			stopReason = reason
			stopPhase = phase
			cancel()
		}
		mu.Unlock()
	}

	recordCohortOutcome := func(c *CohortMetrics, jobSet map[string]struct{}, phase string, res admissionResult, collectLatency bool) {
		c.OfferedRequests++
		if res.hadUnknown {
			c.UnknownInitialOutcomes++
		}
		if res.integrityLatch {
			rep.IntegrityGateTripped = true
		}
		switch res.kind {
		case outcomeAcceptedNew:
			c.AcceptedNew++
			if collectLatency {
				admitLatencies = append(admitLatencies, float64(res.latency.Microseconds())/1000.0)
			}
			if res.jobID != "" {
				jobSet[res.jobID] = struct{}{}
			}
		case outcomeHistoricalReplay:
			c.HistoricalReplay++
			if res.jobID != "" {
				jobSet[res.jobID] = struct{}{}
			}
		case outcomeReconciledAccepted:
			c.ReconciledAccepted++
			if collectLatency {
				admitLatencies = append(admitLatencies, float64(res.latency.Microseconds())/1000.0)
			}
			if res.jobID != "" {
				jobSet[res.jobID] = struct{}{}
			}
		case outcomeQuotaRejected:
			c.QuotaRejected++
		case outcomeClientRejected:
			c.ClientRejected++
		case outcomeRedirectRejected:
			c.RedirectRejected++
		case outcomeUnexpected5xx:
			c.Unexpected5xx++
		case outcomeMalformedSuccess:
			c.MalformedSuccessResponses++
		case outcomeIntegrityBlocked:
			rep.IntegrityGateTripped = true
			c.Unexpected5xx++
		case outcomeUnresolvedUnknown:
			c.UnresolvedUnknownOutcomes++
		}

		// Evaluate mandatory stop conditions during BOTH warm-up AND measured stages (F04).
		if rep.IntegrityGateTripped {
			if !stopTriggered {
				stopTriggered = true
				stopReason = "capacity_integrity_gate_tripped_CAPACITY_UNAVAILABLE"
				stopPhase = phase
				cancel()
			}
			return
		}
		if c.RedirectRejected > 0 {
			if !stopTriggered {
				stopTriggered = true
				stopReason = "unexpected_http_redirect_rejected"
				stopPhase = phase
				cancel()
			}
			return
		}
		totalErr := c.Unexpected5xx + c.MalformedSuccessResponses
		if c.OfferedRequests >= cfg.MinSamplesForAbort {
			ratio := float64(totalErr) / float64(c.OfferedRequests)
			if ratio > cfg.MaxUnexpected5xxRatio {
				if !stopTriggered {
					stopTriggered = true
					stopReason = fmt.Sprintf("unexpected_5xx_or_malformed_ratio_exceeded_%.4f", ratio)
					stopPhase = phase
					cancel()
				}
			}
		}
	}

	var wg sync.WaitGroup
	for w := 0; w < cfg.Concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for item := range jobsCh {
				if stageCtx.Err() != nil {
					return
				}
				res := executeAdmissionWithReconcile(stageCtx, client, u.String(), bearerToken, cfg, item.seq)
				mu.Lock()
				if item.isWarmup {
					recordCohortOutcome(&rep.WarmupCohort, warmupJobIDs, "warmup", res, false)
				} else {
					recordCohortOutcome(&rep.MeasuredCohort, measuredJobIDs, "measured", res, true)
				}
				mu.Unlock()
			}
		}()
	}

	ticker := time.NewTicker(interval)
dispatchLoop:
	for {
		now := time.Now().UTC()
		if now.After(windowEnd) {
			break dispatchLoop
		}
		select {
		case <-stageCtx.Done():
			break dispatchLoop
		case <-ticker.C:
			tickNow := time.Now().UTC()
			if tickNow.After(windowEnd) {
				break dispatchLoop
			}
			seqCounter++
			isWarmup := tickNow.Before(windowStart)
			mu.Lock()
			if isWarmup {
				rep.WarmupCohort.ScheduledRequests++
			} else {
				rep.MeasuredCohort.ScheduledRequests++
			}
			mu.Unlock()
			select {
			case jobsCh <- scheduledRequest{seq: seqCounter, isWarmup: isWarmup}:
			case <-stageCtx.Done():
				break dispatchLoop
			}
		}
	}
	ticker.Stop()
	close(jobsCh)
	wg.Wait()
	_ = triggerStop

	actualWindowEnd := time.Now().UTC()
	if actualWindowEnd.Before(windowEnd) && actualWindowEnd.After(windowStart) {
		windowEnd = actualWindowEnd
		rep.WindowEndRFC3339 = windowEnd.Format(time.RFC3339Nano)
	}
	measuredSec := windowEnd.Sub(windowStart).Seconds()
	if measuredSec <= 0 {
		measuredSec = cfg.Duration.Seconds()
	}
	rep.MeasuredDurationSec = measuredSec

	rep.StopConditions.AutomaticTriggered = stopTriggered
	rep.StopConditions.AutomaticReason = stopReason
	rep.StopConditions.AutomaticPhase = stopPhase
	if stopTriggered {
		rep.HarnessStatus = "STOPPED_EARLY"
	}

	// Accepted throughput strictly counts ONLY measured-cohort new & reconciled
	// durable admissions (excluding warm-up and historical replays; F04 & F05).
	measuredAccepted := rep.MeasuredCohort.AcceptedNew + rep.MeasuredCohort.ReconciledAccepted
	if measuredSec > 0 {
		rep.AcceptedThroughputRPS = float64(measuredAccepted) / measuredSec
	}
	rep.AdmissionLatency = summarizeLatencies("http_admission_round_trip", admitLatencies)
	rep.WarmupCohort.TrackedAcceptedJobs = len(warmupJobIDs)
	rep.MeasuredCohort.TrackedAcceptedJobs = len(measuredJobIDs)

	// Reconcile BOTH warm-up AND measured accepted jobs even when stopped early (F04 & F05).
	if !cfg.SkipCompletionTracking && (len(warmupJobIDs) > 0 || len(measuredJobIDs) > 0) {
		reconcileCtx, recCancel := context.WithTimeout(context.Background(), cfg.ReconcileTimeout)
		defer recCancel()

		if len(warmupJobIDs) > 0 {
			reconcileCohortJobs(reconcileCtx, client, u.String(), bearerToken, cfg.Concurrency, warmupJobIDs, windowStart, windowEnd, &rep.WarmupCohort)
		}
		if len(measuredJobIDs) > 0 {
			t7Lat, proxyLat := reconcileCohortJobs(reconcileCtx, client, u.String(), bearerToken, cfg.Concurrency, measuredJobIDs, windowStart, windowEnd, &rep.MeasuredCohort)
			rep.DurableT7E2ELatency = summarizeLatencies("authoritative_t7_completed_history_at", t7Lat)
			rep.JobUpdatedAtProxyLatency = summarizeLatencies("fallback_job_updated_at_proxy_less_precise", proxyLat)
			if measuredSec > 0 {
				// Strictly divide ONLY in-window measured-cohort completions by measuredSec (F05).
				rep.InWindowDeliveredThroughputRPS = float64(rep.MeasuredCohort.ConfirmedCompletedInWindow) / measuredSec
			}
		}
	}

	// Evaluate QualificationStatus separately from HarnessStatus (F04).
	evaluateQualificationStatus(cfg, &rep)
	return rep, nil
}

func evaluateQualificationStatus(cfg Config, rep *Report) {
	var failures []string
	if rep.StopConditions.AutomaticTriggered {
		failures = append(failures, fmt.Sprintf("automatic_stop_condition:%s(%s)", rep.StopConditions.AutomaticReason, rep.StopConditions.AutomaticPhase))
	}
	if rep.IntegrityGateTripped {
		failures = append(failures, "capacity_integrity_gate_tripped")
	}
	if rep.WarmupCohort.UnresolvedUnknownOutcomes > 0 {
		failures = append(failures, fmt.Sprintf("warmup_unresolved_unknown_outcomes:%d", rep.WarmupCohort.UnresolvedUnknownOutcomes))
	}
	if rep.MeasuredCohort.UnresolvedUnknownOutcomes > 0 {
		failures = append(failures, fmt.Sprintf("measured_unresolved_unknown_outcomes:%d", rep.MeasuredCohort.UnresolvedUnknownOutcomes))
	}
	if rep.WarmupCohort.MalformedSuccessResponses > 0 || rep.MeasuredCohort.MalformedSuccessResponses > 0 {
		failures = append(failures, fmt.Sprintf("malformed_success_responses:%d", rep.WarmupCohort.MalformedSuccessResponses+rep.MeasuredCohort.MalformedSuccessResponses))
	}
	if rep.WarmupCohort.RedirectRejected > 0 || rep.MeasuredCohort.RedirectRejected > 0 {
		failures = append(failures, fmt.Sprintf("http_redirects_rejected:%d", rep.WarmupCohort.RedirectRejected+rep.MeasuredCohort.RedirectRejected))
	}
	if rep.WarmupCohort.Unaccounted > 0 || rep.MeasuredCohort.Unaccounted > 0 {
		failures = append(failures, fmt.Sprintf("incomplete_durable_accounting:%d", rep.WarmupCohort.Unaccounted+rep.MeasuredCohort.Unaccounted))
	}
	if cfg.ExpectPositiveAdmissions && (rep.MeasuredCohort.AcceptedNew+rep.MeasuredCohort.ReconciledAccepted) == 0 {
		failures = append(failures, "zero_valid_measured_admissions")
	}
	if !cfg.AllowHistoricalReplays && (rep.WarmupCohort.HistoricalReplay > 0 || rep.MeasuredCohort.HistoricalReplay > 0) {
		failures = append(failures, fmt.Sprintf("unexpected_historical_replays:%d", rep.WarmupCohort.HistoricalReplay+rep.MeasuredCohort.HistoricalReplay))
	}

	if len(failures) > 0 {
		rep.QualificationStatus = "QUALIFICATION_FAIL"
		rep.QualificationFailures = failures
	} else {
		rep.QualificationStatus = "QUALIFICATION_PASS"
	}
}

// executeAdmissionWithReconcile sends POST /api/v1/jobs with the exact canonical
// admission envelope and, whenever transport failure or 503 DEPENDENCY_UNAVAILABLE
// leaves the commit outcome unknown, replays the exact original Idempotency-Key
// and byte-identical body. Subsequent non-success responses never downgrade an
// unknown outcome to proven non-commit (F04).
func executeAdmissionWithReconcile(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	bearerToken string,
	cfg Config,
	seq int64,
) admissionResult {
	body, idemKey, err := BuildSyntheticRequestBody(cfg.PipelineID, cfg.ProcessorProfile, cfg.RunID, seq, cfg.PayloadBytes)
	if err != nil {
		return admissionResult{kind: outcomeClientRejected}
	}
	immutableBody := bytes.Clone(body)

	endpoint := strings.TrimRight(baseURL, "/") + "/api/v1/jobs"
	start := time.Now()
	status, loc, raw, reqErr := sendAdmissionOnce(ctx, client, endpoint, bearerToken, idemKey, immutableBody)
	lat := time.Since(start)

	if reqErr == nil {
		// Reject 3xx redirects unconditionally (F04).
		if status >= 300 && status < 400 {
			return admissionResult{kind: outcomeRedirectRejected, latency: lat}
		}
		if status == http.StatusAccepted {
			dto, valErr := validateAdmissionSuccessResponse(status, loc, raw, cfg.PipelineID)
			if valErr != nil {
				return admissionResult{kind: outcomeMalformedSuccess, latency: lat}
			}
			return admissionResult{kind: outcomeAcceptedNew, jobID: dto.JobID, latency: lat}
		}
		if status == http.StatusOK {
			dto, valErr := validateAdmissionSuccessResponse(status, loc, raw, cfg.PipelineID)
			if valErr != nil {
				return admissionResult{kind: outcomeMalformedSuccess, latency: lat}
			}
			// Initial HTTP 200 without prior unknown outcome is a historical replay,
			// NEVER counted as new accepted throughput (F04).
			return admissionResult{kind: outcomeHistoricalReplay, jobID: dto.JobID, latency: lat}
		}
		var errDTO errorResponseDTO
		_ = json.Unmarshal(raw, &errDTO)
		code := strings.ToUpper(strings.TrimSpace(errDTO.Code))
		if status == http.StatusTooManyRequests && code == "CAPACITY_EXCEEDED" {
			return admissionResult{kind: outcomeQuotaRejected, latency: lat}
		}
		if status == http.StatusServiceUnavailable && code == "CAPACITY_UNAVAILABLE" {
			return admissionResult{kind: outcomeIntegrityBlocked, latency: lat, integrityLatch: true}
		}
		if status >= 400 && status < 500 {
			return admissionResult{kind: outcomeClientRejected, latency: lat}
		}
		// 503 DEPENDENCY_UNAVAILABLE (canonical mapping for ErrAmbiguousCommit and
		// transient DB uncertainty) enters unknown-outcome reconciliation below.
		if status != http.StatusServiceUnavailable {
			return admissionResult{kind: outcomeUnexpected5xx, latency: lat}
		}
	}

	// Unknown outcome path (transport error, timeout, or 503 DEPENDENCY_UNAVAILABLE):
	// replay exact original Idempotency-Key and byte-identical body.
	// A subsequent non-success response does NOT prove the original request did not
	// commit, so keep the outcome as UnresolvedUnknown unless authoritative 200/202 succeeds (F04).
	integrityLatch := false
	for attempt := 0; attempt < 2; attempt++ {
		if ctx.Err() != nil {
			break
		}
		rStatus, rLoc, rRaw, rErr := sendAdmissionOnce(ctx, client, endpoint, bearerToken, idemKey, immutableBody)
		if rErr != nil {
			continue
		}
		if rStatus >= 300 && rStatus < 400 {
			return admissionResult{kind: outcomeRedirectRejected, latency: time.Since(start), hadUnknown: true}
		}
		if rStatus == http.StatusOK || rStatus == http.StatusAccepted {
			dto, valErr := validateAdmissionSuccessResponse(rStatus, rLoc, rRaw, cfg.PipelineID)
			if valErr != nil {
				return admissionResult{kind: outcomeMalformedSuccess, latency: time.Since(start), hadUnknown: true}
			}
			return admissionResult{
				kind:       outcomeReconciledAccepted,
				jobID:      dto.JobID,
				latency:    time.Since(start),
				hadUnknown: true,
			}
		}
		var rErrDTO errorResponseDTO
		_ = json.Unmarshal(rRaw, &rErrDTO)
		if rStatus == http.StatusServiceUnavailable && strings.EqualFold(strings.TrimSpace(rErrDTO.Code), "CAPACITY_UNAVAILABLE") {
			integrityLatch = true
			break
		}
	}
	return admissionResult{
		kind:           outcomeUnresolvedUnknown,
		latency:        time.Since(start),
		hadUnknown:     true,
		integrityLatch: integrityLatch,
	}
}

func sendAdmissionOnce(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	bearerToken string,
	idemKey string,
	body []byte,
) (int, string, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, "", nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", idemKey)
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if err != nil {
		return resp.StatusCode, resp.Header.Get("Location"), nil, err
	}
	return resp.StatusCode, resp.Header.Get("Location"), raw, nil
}

// reconcileCohortJobs queries GET /api/v1/jobs/{id} (and GET /api/v1/jobs/{id}/events
// for COMPLETED jobs to obtain authoritative T7 COMPLETED history timestamps) using
// a bounded concurrent worker pool (F05).
func reconcileCohortJobs(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	bearerToken string,
	concurrency int,
	jobIDs map[string]struct{},
	windowStart time.Time,
	windowEnd time.Time,
	cohort *CohortMetrics,
) (t7LatenciesMs []float64, updatedAtProxyMs []float64) {
	workers := concurrency
	if workers < 1 {
		workers = 1
	}
	if workers > maxReconcileWorkers {
		workers = maxReconcileWorkers
	}

	idCh := make(chan string, len(jobIDs))
	for id := range jobIDs {
		idCh <- id
	}
	close(idCh)

	base := strings.TrimRight(baseURL, "/")
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range idCh {
				if ctx.Err() != nil {
					mu.Lock()
					cohort.Unaccounted++
					mu.Unlock()
					continue
				}
				detail, ok := fetchJobDetail(ctx, client, base, bearerToken, id)
				if !ok {
					mu.Lock()
					cohort.Unaccounted++
					mu.Unlock()
					continue
				}

				switch detail.Status {
				case "COMPLETED":
					t7At, hasT7 := fetchAuthoritativeCompletedAt(ctx, client, base, bearerToken, id)
					createdAt, hasCreated := parseTimestamp(detail.CreatedAt)
					updatedAt, hasUpdated := parseTimestamp(detail.UpdatedAt)

					var completionAt time.Time
					var hasCompletionAt bool
					if hasT7 {
						completionAt = t7At
						hasCompletionAt = true
					} else if hasUpdated {
						completionAt = updatedAt
						hasCompletionAt = true
					}

					mu.Lock()
					cohort.ConfirmedCompleted++
					if hasCompletionAt && !completionAt.Before(windowStart) && !completionAt.After(windowEnd) {
						cohort.ConfirmedCompletedInWindow++
					} else {
						cohort.PostWindowDrainCompleted++
					}
					if hasCreated && hasT7 && !t7At.Before(createdAt) {
						t7LatenciesMs = append(t7LatenciesMs, float64(t7At.Sub(createdAt).Microseconds())/1000.0)
					} else if hasCreated && hasUpdated && !updatedAt.Before(createdAt) {
						updatedAtProxyMs = append(updatedAtProxyMs, float64(updatedAt.Sub(createdAt).Microseconds())/1000.0)
					}
					mu.Unlock()

				case "PROCESSING_FAILED", "PUBLISH_FAILED":
					mu.Lock()
					cohort.TerminalFailed++
					mu.Unlock()

				case "ACCEPTED", "PROCESSING", "PROCESS_RETRYING", "PUBLISH_PENDING", "PUBLISH_RETRYING":
					mu.Lock()
					cohort.StillActive++
					mu.Unlock()

				default:
					mu.Lock()
					cohort.Unaccounted++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	return t7LatenciesMs, updatedAtProxyMs
}

func fetchJobDetail(ctx context.Context, client *http.Client, base, bearerToken, id string) (jobResponseDTO, bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/jobs/"+url.PathEscape(id), nil)
	if err != nil {
		return jobResponseDTO{}, false
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	resp, err := client.Do(req)
	if err != nil {
		return jobResponseDTO{}, false
	}
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	resp.Body.Close()
	if readErr != nil || resp.StatusCode != http.StatusOK {
		return jobResponseDTO{}, false
	}
	var detail jobResponseDTO
	if err := json.Unmarshal(raw, &detail); err != nil {
		return jobResponseDTO{}, false
	}
	if detail.JobID != id {
		return jobResponseDTO{}, false
	}
	return detail, true
}

// fetchAuthoritativeCompletedAt queries GET /api/v1/jobs/{id}/events (bounded
// pagination) to retrieve the authoritative durable T7 COMPLETED job_history.at
// timestamp (PR06 F04-A / PR07 F05).
func fetchAuthoritativeCompletedAt(ctx context.Context, client *http.Client, base, bearerToken, id string) (time.Time, bool) {
	cursor := ""
	for page := 0; page < maxTimelinePagesPerJob; page++ {
		if ctx.Err() != nil {
			return time.Time{}, false
		}
		endpoint := base + "/api/v1/jobs/" + url.PathEscape(id) + "/events?limit=200"
		if cursor != "" {
			endpoint += "&cursor=" + url.QueryEscape(cursor)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return time.Time{}, false
		}
		if bearerToken != "" {
			req.Header.Set("Authorization", "Bearer "+bearerToken)
		}
		resp, err := client.Do(req)
		if err != nil {
			return time.Time{}, false
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
		resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			return time.Time{}, false
		}
		var pageDTO timelinePageDTO
		if err := json.Unmarshal(raw, &pageDTO); err != nil {
			return time.Time{}, false
		}
		for _, entry := range pageDTO.Items {
			if entry.Transition == "COMPLETED" {
				if ts, ok := parseTimestamp(entry.At); ok {
					return ts, true
				}
			}
		}
		if pageDTO.NextCursor == nil || strings.TrimSpace(*pageDTO.NextCursor) == "" {
			break
		}
		cursor = *pageDTO.NextCursor
	}
	return time.Time{}, false
}

func parseTimestamp(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return ts.UTC(), true
	}
	if ts, err := time.Parse(time.RFC3339, raw); err == nil {
		return ts.UTC(), true
	}
	return time.Time{}, false
}

func summarizeLatencies(basis string, samples []float64) LatencySummary {
	if len(samples) == 0 {
		return LatencySummary{TimestampBasis: basis}
	}
	cp := append([]float64(nil), samples...)
	slices.Sort(cp)
	pct := func(p float64) float64 {
		idx := int(math.Ceil(p*float64(len(cp)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(cp) {
			idx = len(cp) - 1
		}
		return cp[idx]
	}
	return LatencySummary{
		TimestampBasis: basis,
		Count:          len(cp),
		P50Ms:          pct(0.50),
		P95Ms:          pct(0.95),
		P99Ms:          pct(0.99),
		MaxMs:          cp[len(cp)-1],
	}
}

func checkedAddInt64(a, b int64) (int64, error) {
	if a < 0 || b < 0 {
		return 0, fmt.Errorf("negative storage operand")
	}
	if a > math.MaxInt64-b {
		return 0, fmt.Errorf("int64 addition overflow")
	}
	return a + b, nil
}

func checkedMulInt64(a, b int64) (int64, error) {
	if a < 0 || b < 0 {
		return 0, fmt.Errorf("negative storage operand")
	}
	if a == 0 || b == 0 {
		return 0, nil
	}
	if a > math.MaxInt64/b {
		return 0, fmt.Errorf("int64 multiplication overflow")
	}
	return a * b, nil
}

func checkedAddDuration(a, b time.Duration) (time.Duration, bool) {
	if a < 0 || b < 0 {
		return 0, false
	}
	if a > math.MaxInt64-b {
		return 0, false
	}
	return a + b, true
}

func main() {
	cfg := DefaultConfig()
	flag.StringVar(&cfg.TargetURL, "target", cfg.TargetURL, "Target EventWorks base origin URL (loopback default)")
	flag.BoolVar(&cfg.AllowAuthorizedTarget, "allow-authorized-target", false, "Explicitly permit an authorized non-loopback test target")
	flag.StringVar(&cfg.ConfirmTargetHost, "confirm-target-host", "", "Exact hostname confirmation required for non-loopback targets")
	flag.BoolVar(&cfg.AllowInsecureTestHTTP, "allow-insecure-test-http", false, "Allow non-loopback HTTP only on isolated test networks")
	flag.StringVar(&cfg.PipelineID, "pipeline", cfg.PipelineID, "Target pipeline ID")
	flag.StringVar(&cfg.ProcessorProfile, "profile", cfg.ProcessorProfile, "Synthetic processor profile (transform|passthrough)")
	flag.IntVar(&cfg.PayloadBytes, "payload-bytes", cfg.PayloadBytes, "Exact synthetic payload size in bytes (1024, 10240, 102400)")
	flag.Float64Var(&cfg.RateRPS, "rate", cfg.RateRPS, "Offered admission rate in req/s (10, 50, 100)")
	flag.IntVar(&cfg.Concurrency, "concurrency", cfg.Concurrency, "Bounded concurrent HTTP worker count")
	flag.DurationVar(&cfg.Warmup, "warmup", cfg.Warmup, "Warm-up duration")
	flag.DurationVar(&cfg.Duration, "duration", cfg.Duration, "Measured stage duration (supports up to 2h soak)")
	flag.DurationVar(&cfg.RequestTimeout, "request-timeout", cfg.RequestTimeout, "Per-request HTTP timeout")
	flag.DurationVar(&cfg.ReconcileTimeout, "reconcile-timeout", cfg.ReconcileTimeout, "Bounded post-stage durable job accounting timeout")
	flag.StringVar(&cfg.RunID, "run-id", cfg.RunID, "Optional explicit run identifier (empty generates unique crypto-random ID)")
	flag.Float64Var(&cfg.MaxUnexpected5xxRatio, "max-5xx-ratio", cfg.MaxUnexpected5xxRatio, "Experimental unexpected 5xx abort threshold (not a production SLO)")
	flag.Int64Var(&cfg.LogicalStorageBudget, "logical-storage-budget", cfg.LogicalStorageBudget, "Configured Z-1 no-purge logical storage budget in bytes")
	flag.Int64Var(&cfg.PhysicalStorageBudget, "physical-storage-budget", cfg.PhysicalStorageBudget, "Optional explicit physical DB/WAL storage budget in bytes")
	flag.Int64Var(&cfg.CurrentRetainedBytes, "current-retained-bytes", cfg.CurrentRetainedBytes, "Currently retained logical bytes before stage start")
	flag.IntVar(&cfg.MaxActiveJobs, "max-active-jobs", cfg.MaxActiveJobs, "Configured durable max active jobs for worst-case reservation estimation")
	flag.IntVar(&cfg.StageIndex, "stage-index", cfg.StageIndex, "Current stage index in a multi-stage soak/ramp protocol")
	flag.IntVar(&cfg.TotalStages, "total-stages", cfg.TotalStages, "Total stages in a multi-stage soak/ramp protocol")
	flag.BoolVar(&cfg.DryRunEstimateOnly, "dry-run-estimate", false, "Validate target safety and output storage budget estimate without sending traffic")
	flag.BoolVar(&cfg.SkipCompletionTracking, "skip-completion-tracking", false, "Skip post-stage GET /api/v1/jobs/{id} accounting")
	flag.Parse()

	token := os.Getenv(cfg.BearerTokenEnv)
	rep, err := Run(context.Background(), cfg, token, nil)
	if err != nil {
		var targetErr error = err
		if errors.Is(err, context.DeadlineExceeded) {
			targetErr = errors.New("loadgen stage timed out")
		}
		fmt.Fprintf(os.Stderr, "loadgen error: %v\n", targetErr)
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(rep)
	if rep.QualificationStatus == "QUALIFICATION_FAIL" {
		os.Exit(2)
	}
}
