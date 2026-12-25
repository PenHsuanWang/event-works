// Command loadgen is a standard-library-only synthetic load and soak harness
// for EW-PR07 capacity and resilience qualification (Decision AA).
//
// Safety boundaries:
//   - Defaults to loopback http://127.0.0.1:8080 and refuses non-loopback targets
//     unless explicitly authorized with matching --confirm-target-host.
//   - Always refuses placeholder (*.example.invalid) and production-named hosts.
//   - Estimates Z-1 no-purge logical/physical storage growth before starting and
//     fails closed when projected demand exceeds the configured storage budget.
//   - Uses deterministic Idempotency-Key values and reconciles lost/ambiguous
//     HTTP admission responses by replaying the exact original key and body.
//   - Never reads bearer tokens from CLI flags or logs secret-bearing values.
package main

import (
	"bytes"
	"context"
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
	maxAllowedPayload           = 131072
	minAllowedPayload           = 128
	maxAllowedRPS               = 500.0
	maxAllowedConcurrency       = 64
	maxAllowedRunDuration       = 30 * time.Minute
)

// Config governs one bounded synthetic qualification stage.
type Config struct {
	TargetURL              string
	AllowAuthorizedTarget  bool
	ConfirmTargetHost      string
	AllowInsecureTestHTTP  bool
	PipelineID             string
	ProcessorProfile       string // "transform" or "passthrough"
	PayloadBytes           int
	RateRPS                float64
	Concurrency            int
	Warmup                 time.Duration
	Duration               time.Duration
	RequestTimeout         time.Duration
	ReconcileTimeout       time.Duration
	RunID                  string
	BearerTokenEnv         string
	MaxUnexpected5xxRatio  float64
	MinSamplesForAbort     int
	LogicalStorageBudget   int64
	CurrentRetainedBytes   int64
	MaxResultBytes         int64
	MaxEventValueBytes     int64
	MaxActiveJobs          int
	DryRunEstimateOnly     bool
	SkipCompletionTracking bool
}

// DefaultConfig returns safe local loopback defaults for a 1 KiB @ 10 req/s stage.
func DefaultConfig() Config {
	return Config{
		TargetURL:             "http://127.0.0.1:8080",
		PipelineID:            "transform-demo",
		ProcessorProfile:      "transform",
		PayloadBytes:          1024,
		RateRPS:               10,
		Concurrency:           4,
		Warmup:                5 * time.Second,
		Duration:              30 * time.Second,
		RequestTimeout:        10 * time.Second,
		ReconcileTimeout:      30 * time.Second,
		RunID:                 "pr07-stage",
		BearerTokenEnv:        "EVENTWORKS_LOADGEN_BEARER_TOKEN",
		MaxUnexpected5xxRatio: 0.01,
		MinSamplesForAbort:    20,
		LogicalStorageBudget:  268435456, // 256 MiB dev default ceiling
		CurrentRetainedBytes:  0,
		MaxResultBytes:        131072,
		MaxEventValueBytes:    262144,
		MaxActiveJobs:         1000,
	}
}

// StorageEstimate records pre-flight Z-1 no-purge logical and physical storage sizing.
type StorageEstimate struct {
	TotalPlannedRequests      int64 `json:"total_planned_requests"`
	PerJobInputBytes          int64 `json:"per_job_input_bytes"`
	PerJobEstimatedResult     int64 `json:"per_job_estimated_result_bytes"`
	PerJobEstimatedEvent      int64 `json:"per_job_estimated_event_bytes"`
	PerJobReservationBytes    int64 `json:"per_job_reservation_bytes"`
	CurrentRetainedBytes      int64 `json:"current_retained_bytes"`
	ProjectedCommittedBytes   int64 `json:"projected_committed_bytes"`
	ProjectedPeakLogicalBytes int64 `json:"projected_peak_logical_bytes"`
	EstimatedPhysicalWALBytes int64 `json:"estimated_physical_wal_bytes"`
	LogicalStorageBudgetBytes int64 `json:"logical_storage_budget_bytes"`
	HeadroomBytes             int64 `json:"headroom_bytes"`
	WithinBudget              bool  `json:"within_budget"`
}

// LatencySummary summarizes observed latencies in milliseconds.
type LatencySummary struct {
	Count int     `json:"count"`
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
	MaxMs float64 `json:"max_ms"`
}

// Report contains sanitized execution metrics and accounting without secrets.
type Report struct {
	TargetHost                string          `json:"target_host"`
	PipelineID                string          `json:"pipeline_id"`
	ProcessorProfile          string          `json:"processor_profile"`
	PayloadBytes              int             `json:"payload_bytes"`
	OfferedRateRPS            float64         `json:"offered_rate_rps"`
	Concurrency               int             `json:"concurrency"`
	MeasuredDurationSec       float64         `json:"measured_duration_sec"`
	StorageEstimate           StorageEstimate `json:"storage_estimate"`
	TotalAttempted            int             `json:"total_attempted"`
	AcceptedNew               int             `json:"accepted_new"`
	AcceptedReconciled        int             `json:"accepted_reconciled"`
	QuotaRejected             int             `json:"quota_rejected"`
	ClientRejected            int             `json:"client_rejected"`
	Unexpected5xx             int             `json:"unexpected_5xx"`
	UnknownInitialOutcomes    int             `json:"unknown_initial_outcomes"`
	UnresolvedUnknownOutcomes int             `json:"unresolved_unknown_outcomes"`
	IntegrityGateTripped      bool            `json:"integrity_gate_tripped"`
	StopConditionTriggered    bool            `json:"stop_condition_triggered"`
	StopConditionReason       string          `json:"stop_condition_reason,omitempty"`
	AcceptedThroughputRPS     float64         `json:"accepted_throughput_rps"`
	DeliveredThroughputRPS    float64         `json:"delivered_throughput_rps"`
	AdmissionLatency          LatencySummary  `json:"admission_latency"`
	DurableE2EProxyLatency    LatencySummary  `json:"durable_e2e_proxy_latency"`
	TrackedAcceptedJobs       int             `json:"tracked_accepted_jobs"`
	ReconciledCompletedJobs   int             `json:"reconciled_completed_jobs"`
	ReconciledTerminalFailed  int             `json:"reconciled_terminal_failed"`
	ReconciledStillActive     int             `json:"reconciled_still_active"`
	ReconciledUnaccounted     int             `json:"reconciled_unaccounted"`
}

// ValidateTargetSafety enforces isolated loopback defaults and rejects
// placeholders, unconfirmed external targets, and production-like hosts.
func ValidateTargetSafety(cfg Config) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(cfg.TargetURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("target URL must be a valid http:// or https:// URL")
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

// ValidateConfig checks all bounds, safety guards, and storage budget inputs.
func ValidateConfig(cfg Config) (*url.URL, StorageEstimate, error) {
	u, err := ValidateTargetSafety(cfg)
	if err != nil {
		return nil, StorageEstimate{}, err
	}
	if strings.TrimSpace(cfg.PipelineID) == "" || len(cfg.PipelineID) > 128 {
		return nil, StorageEstimate{}, fmt.Errorf("pipeline ID must be 1..128 characters")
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
	if cfg.Warmup < 0 || cfg.Duration <= 0 || cfg.Warmup+cfg.Duration > maxAllowedRunDuration {
		return nil, StorageEstimate{}, fmt.Errorf("warmup + duration must be > 0 and <= %s", maxAllowedRunDuration)
	}
	if cfg.RequestTimeout < 100*time.Millisecond || cfg.RequestTimeout > 30*time.Second {
		return nil, StorageEstimate{}, fmt.Errorf("request timeout must be between 100ms and 30s")
	}
	if cfg.MaxUnexpected5xxRatio <= 0 || cfg.MaxUnexpected5xxRatio > 1 {
		return nil, StorageEstimate{}, fmt.Errorf("max 5xx abort threshold must be in (0, 1]")
	}
	if cfg.LogicalStorageBudget <= 0 || cfg.CurrentRetainedBytes < 0 {
		return nil, StorageEstimate{}, fmt.Errorf("storage budget must be positive and current retained bytes non-negative")
	}
	est := EstimateStorageBudget(cfg)
	if !est.WithinBudget {
		return nil, est, fmt.Errorf("projected peak logical storage (%d B) exceeds configured Z-1 no-purge budget (%d B); reduce stage duration/rate or allocate verified isolated headroom",
			est.ProjectedPeakLogicalBytes, est.LogicalStorageBudgetBytes)
	}
	return u, est, nil
}

// EstimateStorageBudget calculates conservative Z-1 (no automatic purge) storage
// consumption before executing a load stage.
func EstimateStorageBudget(cfg Config) StorageEstimate {
	totalSec := (cfg.Warmup + cfg.Duration).Seconds()
	planned := int64(math.Ceil(cfg.RateRPS * totalSec))
	if planned < 1 {
		planned = 1
	}
	inputBytes := int64(cfg.PayloadBytes)
	// Conservative result and canonical event envelope estimates.
	estResult := inputBytes + 64
	if estResult > cfg.MaxResultBytes && cfg.MaxResultBytes > 0 {
		estResult = cfg.MaxResultBytes
	}
	estEvent := estResult + 512
	if estEvent > cfg.MaxEventValueBytes && cfg.MaxEventValueBytes > 0 {
		estEvent = cfg.MaxEventValueBytes
	}
	perJobRes := cfg.MaxResultBytes + cfg.MaxEventValueBytes
	inFlight := int64(cfg.Concurrency)
	if cfg.MaxActiveJobs > 0 && int64(cfg.MaxActiveJobs) < inFlight {
		inFlight = int64(cfg.MaxActiveJobs)
	}

	committed := cfg.CurrentRetainedBytes + planned*(inputBytes+estResult+estEvent)
	peak := committed + inFlight*perJobRes
	// Conservative 3x factor for PostgreSQL heap, indexes, and WAL headroom.
	physicalWAL := committed * 3
	headroom := cfg.LogicalStorageBudget - peak

	return StorageEstimate{
		TotalPlannedRequests:      planned,
		PerJobInputBytes:          inputBytes,
		PerJobEstimatedResult:     estResult,
		PerJobEstimatedEvent:      estEvent,
		PerJobReservationBytes:    perJobRes,
		CurrentRetainedBytes:      cfg.CurrentRetainedBytes,
		ProjectedCommittedBytes:   committed,
		ProjectedPeakLogicalBytes: peak,
		EstimatedPhysicalWALBytes: physicalWAL,
		LogicalStorageBudgetBytes: cfg.LogicalStorageBudget,
		HeadroomBytes:             headroom,
		WithinBudget:              peak <= cfg.LogicalStorageBudget && cfg.CurrentRetainedBytes < cfg.LogicalStorageBudget,
	}
}

// BuildSyntheticRequestBody constructs a deterministic, strictly valid RFC 8259
// EventWorks admission envelope whose inner payload approximates targetPayloadBytes.
func BuildSyntheticRequestBody(pipelineID, profile, runID string, seq int64, targetPayloadBytes int) ([]byte, string, error) {
	if targetPayloadBytes < minAllowedPayload || targetPayloadBytes > maxAllowedPayload {
		return nil, "", fmt.Errorf("target payload bytes out of bounds: %d", targetPayloadBytes)
	}
	entityID := fmt.Sprintf("ent-%s-%08d", runID, seq)
	corrID := fmt.Sprintf("corr-%s-%08d", runID, seq)
	idemKey := fmt.Sprintf("ewlg-%s-%08d", runID, seq)

	payload := map[string]any{
		"entity_id": entityID,
		"value":     seq + 1,
		"profile":   profile,
		"pad":       "",
	}
	baseBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, "", err
	}
	if padLen := targetPayloadBytes - len(baseBytes); padLen > 0 {
		payload["pad"] = strings.Repeat("a", padLen)
	}

	env := map[string]any{
		"pipeline_id":    pipelineID,
		"correlation_id": corrID,
		"payload":        payload,
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, "", err
	}
	return raw, idemKey, nil
}

type admissionOutcomeKind int

const (
	outcomeAcceptedNew admissionOutcomeKind = iota
	outcomeAcceptedReconciled
	outcomeQuotaRejected
	outcomeClientRejected
	outcomeUnexpected5xx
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

type admissionResponseDTO struct {
	JobID     string `json:"job_id"`
	Status    string `json:"status"`
	ErrorCode string `json:"error_code"`
	Code      string `json:"code"`
}

type jobDetailDTO struct {
	JobID     string `json:"job_id"`
	Status    string `json:"status"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
}

// Run executes the bounded synthetic load stage and reconciles unknown admission
// outcomes plus durable completion status.
func Run(ctx context.Context, cfg Config, bearerToken string, client *http.Client) (Report, error) {
	u, est, err := ValidateConfig(cfg)
	if err != nil {
		return Report{}, err
	}
	rep := Report{
		TargetHost:       u.Host,
		PipelineID:       cfg.PipelineID,
		ProcessorProfile: cfg.ProcessorProfile,
		PayloadBytes:     cfg.PayloadBytes,
		OfferedRateRPS:   cfg.RateRPS,
		Concurrency:      cfg.Concurrency,
		StorageEstimate:  est,
	}
	if cfg.DryRunEstimateOnly {
		return rep, nil
	}

	if client == nil {
		client = &http.Client{
			Timeout: cfg.RequestTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        cfg.Concurrency,
				MaxIdleConnsPerHost: cfg.Concurrency,
				MaxConnsPerHost:     cfg.Concurrency,
				IdleConnTimeout:     30 * time.Second,
			},
		}
	}

	stageCtx, cancel := context.WithTimeout(ctx, cfg.Warmup+cfg.Duration+cfg.RequestTimeout)
	defer cancel()

	measureStart := time.Now().Add(cfg.Warmup)
	stopDispatchAt := measureStart.Add(cfg.Duration)
	interval := time.Duration(float64(time.Second) / cfg.RateRPS)
	if interval < time.Millisecond {
		interval = time.Millisecond
	}

	jobsCh := make(chan int64, cfg.Concurrency*2)
	var (
		mu             sync.Mutex
		admitLatencies []float64
		trackedJobIDs  = make(map[string]struct{})
		stopTriggered  bool
		stopReason     string
		actualStart    time.Time
		actualEnd      time.Time
		seqCounter     int64
	)

	triggerStop := func(reason string) {
		mu.Lock()
		if !stopTriggered {
			stopTriggered = true
			stopReason = reason
			cancel()
		}
		mu.Unlock()
	}

	var wg sync.WaitGroup
	for w := 0; w < cfg.Concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seq := range jobsCh {
				if stageCtx.Err() != nil {
					return
				}
				now := time.Now()
				inMeasure := !now.Before(measureStart)
				res := executeAdmissionWithReconcile(stageCtx, client, u.String(), bearerToken, cfg, seq)

				mu.Lock()
				if inMeasure {
					if actualStart.IsZero() {
						actualStart = now
					}
					actualEnd = time.Now()
					rep.TotalAttempted++
					if res.hadUnknown {
						rep.UnknownInitialOutcomes++
					}
					if res.integrityLatch {
						rep.IntegrityGateTripped = true
					}
					switch res.kind {
					case outcomeAcceptedNew:
						rep.AcceptedNew++
						admitLatencies = append(admitLatencies, float64(res.latency.Microseconds())/1000.0)
						if res.jobID != "" {
							trackedJobIDs[res.jobID] = struct{}{}
						}
					case outcomeAcceptedReconciled:
						rep.AcceptedReconciled++
						admitLatencies = append(admitLatencies, float64(res.latency.Microseconds())/1000.0)
						if res.jobID != "" {
							trackedJobIDs[res.jobID] = struct{}{}
						}
					case outcomeQuotaRejected:
						rep.QuotaRejected++
					case outcomeClientRejected:
						rep.ClientRejected++
					case outcomeUnexpected5xx:
						rep.Unexpected5xx++
					case outcomeIntegrityBlocked:
						rep.IntegrityGateTripped = true
						rep.Unexpected5xx++
					case outcomeUnresolvedUnknown:
						rep.UnresolvedUnknownOutcomes++
					}

					// Evaluate experimental stop conditions (Decision AA).
					if rep.IntegrityGateTripped {
						mu.Unlock()
						triggerStop("unexpected_capacity_integrity_gate_tripped")
						return
					}
					if rep.TotalAttempted >= cfg.MinSamplesForAbort {
						ratio := float64(rep.Unexpected5xx) / float64(rep.TotalAttempted)
						if ratio > cfg.MaxUnexpected5xxRatio {
							mu.Unlock()
							triggerStop(fmt.Sprintf("unexpected_5xx_ratio_exceeded_%.4f", ratio))
							return
						}
					}
				} else if res.jobID != "" {
					// Track warmup accepted jobs as well for clean accounting.
					trackedJobIDs[res.jobID] = struct{}{}
				}
				mu.Unlock()
			}
		}()
	}

	ticker := time.NewTicker(interval)
dispatchLoop:
	for {
		if time.Now().After(stopDispatchAt) {
			break dispatchLoop
		}
		select {
		case <-stageCtx.Done():
			break dispatchLoop
		case <-ticker.C:
			if time.Now().After(stopDispatchAt) {
				break dispatchLoop
			}
			seqCounter++
			select {
			case jobsCh <- seqCounter:
			case <-stageCtx.Done():
				break dispatchLoop
			}
		}
	}
	ticker.Stop()
	close(jobsCh)
	wg.Wait()

	rep.StopConditionTriggered = stopTriggered
	rep.StopConditionReason = stopReason

	measuredSec := cfg.Duration.Seconds()
	if !actualStart.IsZero() && actualEnd.After(actualStart) {
		measuredSec = actualEnd.Sub(actualStart).Seconds()
	}
	rep.MeasuredDurationSec = measuredSec
	totalAccepted := rep.AcceptedNew + rep.AcceptedReconciled
	if measuredSec > 0 {
		rep.AcceptedThroughputRPS = float64(totalAccepted) / measuredSec
	}
	rep.AdmissionLatency = summarizeLatencies(admitLatencies)
	rep.TrackedAcceptedJobs = len(trackedJobIDs)

	if !cfg.SkipCompletionTracking && len(trackedJobIDs) > 0 {
		reconcileCtx, recCancel := context.WithTimeout(context.Background(), cfg.ReconcileTimeout)
		defer recCancel()
		e2eLatencies := reconcileTrackedJobs(reconcileCtx, client, u.String(), bearerToken, trackedJobIDs, &rep)
		rep.DurableE2EProxyLatency = summarizeLatencies(e2eLatencies)
		if measuredSec > 0 {
			rep.DeliveredThroughputRPS = float64(rep.ReconciledCompletedJobs) / measuredSec
		}
	}

	return rep, nil
}

// executeAdmissionWithReconcile sends POST /api/v1/jobs and, whenever a transport
// error or lost response makes the admission outcome unknown, replays the exact
// original Idempotency-Key and body bytes to establish whether the job was created.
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

	endpoint := strings.TrimRight(baseURL, "/") + "/api/v1/jobs"
	start := time.Now()
	status, dto, reqErr := sendAdmissionOnce(ctx, client, endpoint, bearerToken, idemKey, body)
	lat := time.Since(start)

	if reqErr == nil && status != http.StatusServiceUnavailable {
		return classifyAdmissionHTTP(status, dto, lat, false)
	}
	// HTTP 503 may represent quota rejection, integrity gate, OR an ambiguous commit.
	if reqErr == nil && status == http.StatusServiceUnavailable {
		code := strings.ToUpper(strings.TrimSpace(firstNonEmpty(dto.ErrorCode, dto.Code)))
		switch code {
		case "CAPACITY_EXCEEDED", "RATE_LIMITED":
			return admissionResult{kind: outcomeQuotaRejected, latency: lat}
		case "CAPACITY_DRIFT", "CAPACITY_INTEGRITY_BLOCKED":
			return admissionResult{kind: outcomeIntegrityBlocked, latency: lat, integrityLatch: true}
		}
	}

	// Unknown outcome (transport drop, timeout, or ambiguous 503): replay with the
	// exact original Idempotency-Key and byte-identical body (Decision AA).
	for attempt := 0; attempt < 2; attempt++ {
		if ctx.Err() != nil {
			break
		}
		rStatus, rDTO, rErr := sendAdmissionOnce(ctx, client, endpoint, bearerToken, idemKey, body)
		if rErr != nil {
			continue
		}
		if rStatus == http.StatusOK || rStatus == http.StatusAccepted {
			return admissionResult{
				kind:       outcomeAcceptedReconciled,
				jobID:      rDTO.JobID,
				latency:    time.Since(start),
				hadUnknown: true,
			}
		}
		if rStatus == http.StatusTooManyRequests {
			return admissionResult{kind: outcomeQuotaRejected, latency: time.Since(start), hadUnknown: true}
		}
		if rStatus >= 400 && rStatus < 500 {
			return admissionResult{kind: outcomeClientRejected, latency: time.Since(start), hadUnknown: true}
		}
		code := strings.ToUpper(strings.TrimSpace(firstNonEmpty(rDTO.ErrorCode, rDTO.Code)))
		if code == "CAPACITY_DRIFT" || code == "CAPACITY_INTEGRITY_BLOCKED" {
			return admissionResult{kind: outcomeIntegrityBlocked, latency: time.Since(start), hadUnknown: true, integrityLatch: true}
		}
	}
	return admissionResult{kind: outcomeUnresolvedUnknown, latency: time.Since(start), hadUnknown: true}
}

func classifyAdmissionHTTP(status int, dto admissionResponseDTO, lat time.Duration, hadUnknown bool) admissionResult {
	switch {
	case status == http.StatusAccepted:
		return admissionResult{kind: outcomeAcceptedNew, jobID: dto.JobID, latency: lat, hadUnknown: hadUnknown}
	case status == http.StatusOK:
		return admissionResult{kind: outcomeAcceptedReconciled, jobID: dto.JobID, latency: lat, hadUnknown: hadUnknown}
	case status == http.StatusTooManyRequests:
		return admissionResult{kind: outcomeQuotaRejected, latency: lat, hadUnknown: hadUnknown}
	case status >= 400 && status < 500:
		return admissionResult{kind: outcomeClientRejected, latency: lat, hadUnknown: hadUnknown}
	default:
		return admissionResult{kind: outcomeUnexpected5xx, latency: lat, hadUnknown: hadUnknown}
	}
}

func sendAdmissionOnce(
	ctx context.Context,
	client *http.Client,
	endpoint string,
	bearerToken string,
	idemKey string,
	body []byte,
) (int, admissionResponseDTO, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, admissionResponseDTO{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", idemKey)
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, admissionResponseDTO{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if err != nil {
		return resp.StatusCode, admissionResponseDTO{}, err
	}
	var dto admissionResponseDTO
	_ = json.Unmarshal(raw, &dto)
	return resp.StatusCode, dto, nil
}

func reconcileTrackedJobs(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	bearerToken string,
	jobIDs map[string]struct{},
	rep *Report,
) []float64 {
	var e2eMs []float64
	base := strings.TrimRight(baseURL, "/")
	for id := range jobIDs {
		if ctx.Err() != nil {
			rep.ReconciledUnaccounted++
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/jobs/"+url.PathEscape(id), nil)
		if err != nil {
			rep.ReconciledUnaccounted++
			continue
		}
		if bearerToken != "" {
			req.Header.Set("Authorization", "Bearer "+bearerToken)
		}
		resp, err := client.Do(req)
		if err != nil {
			rep.ReconciledUnaccounted++
			continue
		}
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
		resp.Body.Close()
		if readErr != nil || resp.StatusCode != http.StatusOK {
			rep.ReconciledUnaccounted++
			continue
		}
		var detail jobDetailDTO
		if err := json.Unmarshal(raw, &detail); err != nil {
			rep.ReconciledUnaccounted++
			continue
		}
		switch detail.Status {
		case "COMPLETED":
			rep.ReconciledCompletedJobs++
			if created, err1 := time.Parse(time.RFC3339Nano, detail.CreatedAt); err1 == nil {
				if updated, err2 := time.Parse(time.RFC3339Nano, detail.UpdatedAt); err2 == nil && !updated.Before(created) {
					e2eMs = append(e2eMs, float64(updated.Sub(created).Microseconds())/1000.0)
				}
			}
		case "PROCESSING_FAILED", "PUBLISH_FAILED":
			rep.ReconciledTerminalFailed++
		case "ACCEPTED", "PROCESSING", "PROCESS_RETRYING", "PUBLISH_PENDING", "PUBLISH_RETRYING":
			rep.ReconciledStillActive++
		default:
			rep.ReconciledUnaccounted++
		}
	}
	return e2eMs
}

func summarizeLatencies(samples []float64) LatencySummary {
	if len(samples) == 0 {
		return LatencySummary{}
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
		Count: len(cp),
		P50Ms: pct(0.50),
		P95Ms: pct(0.95),
		P99Ms: pct(0.99),
		MaxMs: cp[len(cp)-1],
	}
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

func main() {
	cfg := DefaultConfig()
	flag.StringVar(&cfg.TargetURL, "target", cfg.TargetURL, "Target EventWorks base URL (loopback default)")
	flag.BoolVar(&cfg.AllowAuthorizedTarget, "allow-authorized-target", false, "Explicitly permit an authorized non-loopback test target")
	flag.StringVar(&cfg.ConfirmTargetHost, "confirm-target-host", "", "Exact hostname confirmation required for non-loopback targets")
	flag.BoolVar(&cfg.AllowInsecureTestHTTP, "allow-insecure-test-http", false, "Allow non-loopback HTTP only on isolated test networks")
	flag.StringVar(&cfg.PipelineID, "pipeline", cfg.PipelineID, "Target pipeline ID")
	flag.StringVar(&cfg.ProcessorProfile, "profile", cfg.ProcessorProfile, "Synthetic processor profile (transform|passthrough)")
	flag.IntVar(&cfg.PayloadBytes, "payload-bytes", cfg.PayloadBytes, "Synthetic payload size in bytes (1024, 10240, 102400)")
	flag.Float64Var(&cfg.RateRPS, "rate", cfg.RateRPS, "Offered admission rate in req/s (10, 50, 100)")
	flag.IntVar(&cfg.Concurrency, "concurrency", cfg.Concurrency, "Bounded concurrent HTTP worker count")
	flag.DurationVar(&cfg.Warmup, "warmup", cfg.Warmup, "Warm-up duration")
	flag.DurationVar(&cfg.Duration, "duration", cfg.Duration, "Measured stage duration")
	flag.DurationVar(&cfg.RequestTimeout, "request-timeout", cfg.RequestTimeout, "Per-request HTTP timeout")
	flag.DurationVar(&cfg.ReconcileTimeout, "reconcile-timeout", cfg.ReconcileTimeout, "Bounded post-stage durable job accounting timeout")
	flag.StringVar(&cfg.RunID, "run-id", cfg.RunID, "Deterministic synthetic run identifier")
	flag.Float64Var(&cfg.MaxUnexpected5xxRatio, "max-5xx-ratio", cfg.MaxUnexpected5xxRatio, "Experimental unexpected 5xx abort threshold (not a production SLO)")
	flag.Int64Var(&cfg.LogicalStorageBudget, "logical-storage-budget", cfg.LogicalStorageBudget, "Configured Z-1 no-purge logical storage budget in bytes")
	flag.Int64Var(&cfg.CurrentRetainedBytes, "current-retained-bytes", cfg.CurrentRetainedBytes, "Currently retained logical bytes before stage start")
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
	if rep.StopConditionTriggered || rep.UnresolvedUnknownOutcomes > 0 {
		os.Exit(2)
	}
}
