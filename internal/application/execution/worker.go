package execution

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

// WorkerPoolConfig defines bounded concurrency, lease renewal, reaper, and retry
// parameters for the processing worker pool.
type WorkerPoolConfig struct {
	WorkerOwner         string
	WorkerSlots         int
	ClaimBatchSize      int
	PollInterval        time.Duration
	AttemptTimeout      time.Duration
	LeaseDuration       time.Duration
	RenewalInterval     time.Duration
	ReapInterval        time.Duration
	ReapBatchSize       int
	RetryBaseDelay      time.Duration
	RetryMaxDelay       time.Duration
	MaxLogicalBytes     int64
	RequireScopedClaims bool
	ClaimEligibility    application.JobClaimEligibility
	EventIDGenerator    func() (domain.EventID, error)
	RandUnit            func() float64
	Metrics             application.MetricsRecorder
	Tracer              application.Tracer
}

// Validate checks bounds and cross-field timing safety invariants.
func (c WorkerPoolConfig) Validate() error {
	if len(c.WorkerOwner) == 0 || len(c.WorkerOwner) > 128 || strings.TrimSpace(c.WorkerOwner) != c.WorkerOwner {
		return fmt.Errorf("WorkerOwner must be 1..128 trimmed characters: %w", application.ErrInvalidConfig)
	}
	if c.WorkerSlots < 1 || c.WorkerSlots > 64 {
		return fmt.Errorf("WorkerSlots must be 1..64: %w", application.ErrInvalidConfig)
	}
	if c.ClaimBatchSize < 1 || c.ClaimBatchSize > c.WorkerSlots {
		return fmt.Errorf("ClaimBatchSize must be 1..WorkerSlots: %w", application.ErrInvalidConfig)
	}
	if c.PollInterval < 10*time.Millisecond {
		return fmt.Errorf("PollInterval must be >= 10ms: %w", application.ErrInvalidConfig)
	}
	if c.AttemptTimeout < 50*time.Millisecond {
		return fmt.Errorf("AttemptTimeout must be >= 50ms: %w", application.ErrInvalidConfig)
	}
	if c.RenewalInterval < 20*time.Millisecond {
		return fmt.Errorf("RenewalInterval must be >= 20ms: %w", application.ErrInvalidConfig)
	}
	if c.LeaseDuration < 3*c.RenewalInterval {
		return fmt.Errorf("LeaseDuration must be >= 3x RenewalInterval: %w", application.ErrInvalidConfig)
	}
	if c.ReapInterval > 0 && c.ReapBatchSize < 1 {
		return fmt.Errorf("ReapBatchSize must be >= 1 when ReapInterval > 0: %w", application.ErrInvalidConfig)
	}
	if c.RetryBaseDelay < 0 || c.RetryMaxDelay < c.RetryBaseDelay {
		return fmt.Errorf("RetryMaxDelay must be >= RetryBaseDelay >= 0: %w", application.ErrInvalidConfig)
	}
	if c.RequireScopedClaims {
		if c.ClaimEligibility.AllowUnscopedForTest {
			return fmt.Errorf("RequireScopedClaims cannot use AllowUnscopedForTest: %w", application.ErrInvalidConfig)
		}
		if err := c.ClaimEligibility.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// ComputeBackoff returns a capped exponential full-jitter delay in [0, min(capDelay, base * 2^(attempt-1))].
// Arithmetic is saturating and never overflows even for large attempt counts.
func ComputeBackoff(base, capDelay time.Duration, attempt int, jitterUnit float64) time.Duration {
	if base <= 0 || capDelay <= 0 {
		return 0
	}
	if base > capDelay {
		base = capDelay
	}
	if attempt < 1 {
		attempt = 1
	}
	if jitterUnit < 0 {
		jitterUnit = 0
	}
	if jitterUnit > 1 {
		jitterUnit = 1
	}

	ceiling := base
	for i := 1; i < attempt; i++ {
		if ceiling >= capDelay {
			ceiling = capDelay
			break
		}
		if ceiling > math.MaxInt64/2 {
			ceiling = capDelay
			break
		}
		ceiling *= 2
		if ceiling > capDelay {
			ceiling = capDelay
			break
		}
	}
	delay := time.Duration(float64(ceiling) * jitterUnit)
	if delay < 0 {
		return 0
	}
	if delay > capDelay {
		return capDelay
	}
	return delay
}

// WorkerPool runs a fixed-slot bounded processing worker loop and optional
// bounded reaper loop backed strictly by consumer-owned application ports.
type WorkerPool struct {
	cfg         WorkerPoolConfig
	store       application.JobExecutionStore
	scopedStore application.ScopedJobClaimer
	eligibility application.JobClaimEligibility
	useScoped   bool
	pipelines   application.PipelineStore
	registry    *application.ProcessorRegistry
	schemas     application.SchemaCompiler
	eventIDFn   func() (domain.EventID, error)
	randUnit    func() float64
	metrics     application.MetricsRecorder
	tracer      application.Tracer
	activeCount atomic.Int32
	slots       chan struct{}
}

// NewWorkerPool validates configuration and dependencies and returns a WorkerPool.
func NewWorkerPool(
	cfg WorkerPoolConfig,
	store application.JobExecutionStore,
	pipelines application.PipelineStore,
	registry *application.ProcessorRegistry,
	schemas application.SchemaCompiler,
) (*WorkerPool, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if store == nil || pipelines == nil || registry == nil || schemas == nil {
		return nil, fmt.Errorf("WorkerPool requires non-nil store, pipelines, registry, and schemas: %w", application.ErrInvalidConfig)
	}
	scopedStore, hasScoped := store.(application.ScopedJobClaimer)
	useScoped := cfg.RequireScopedClaims || len(cfg.ClaimEligibility.Processors) > 0
	if useScoped {
		if !hasScoped {
			return nil, fmt.Errorf("WorkerPool requires store implementing ScopedJobClaimer: %w", application.ErrInvalidConfig)
		}
		if err := cfg.ClaimEligibility.Validate(); err != nil {
			return nil, err
		}
	}
	eventIDFn := cfg.EventIDGenerator
	if eventIDFn == nil {
		eventIDFn = generateCryptoEventID
	}
	randUnit := cfg.RandUnit
	if randUnit == nil {
		randUnit = cryptoRandUnit
	}
	metrics := cfg.Metrics
	if metrics == nil {
		metrics = application.NopMetricsRecorder{}
	}
	tracer := cfg.Tracer
	if tracer == nil {
		tracer = application.NopTracer{}
	}
	return &WorkerPool{
		cfg:         cfg,
		store:       store,
		scopedStore: scopedStore,
		eligibility: cfg.ClaimEligibility,
		useScoped:   useScoped,
		pipelines:   pipelines,
		registry:    registry,
		schemas:     schemas,
		eventIDFn:   eventIDFn,
		randUnit:    randUnit,
		metrics:     metrics,
		tracer:      tracer,
		slots:       make(chan struct{}, cfg.WorkerSlots),
	}, nil
}

// ActiveWorkers returns the current number of occupied processing worker slots.
func (w *WorkerPool) ActiveWorkers() int {
	if w == nil {
		return 0
	}
	return int(w.activeCount.Load())
}

func (w *WorkerPool) claimBatch(ctx context.Context, batch int) ([]application.JobClaim, error) {
	if w.useScoped {
		return w.scopedStore.ClaimJobsScoped(ctx, w.cfg.WorkerOwner, batch, w.cfg.LeaseDuration, w.eligibility)
	}
	return w.store.ClaimJobs(ctx, w.cfg.WorkerOwner, batch, w.cfg.LeaseDuration)
}

// Run polls for eligible work and runs bounded expiration reaping until ctx is
// canceled, then stops claiming immediately and waits for all active worker
// slots and their renewal goroutines to finish cleanly.
func (w *WorkerPool) Run(ctx context.Context) error {
	return w.RunWithDrain(ctx, ctx)
}

// RunWithDrain separates the stop-claim barrier (claimCtx) from active-attempt
// cancellation (workCtx) so graceful shutdown stops claiming new jobs immediately
// while allowing already-claimed cooperative processing attempts to finish cleanly
// (with active lease renewal) until workCtx is canceled at the grace deadline (F03).
func (w *WorkerPool) RunWithDrain(claimCtx, workCtx context.Context) error {
	if claimCtx == nil {
		claimCtx = context.Background()
	}
	if workCtx == nil {
		workCtx = context.Background()
	}
	var wg sync.WaitGroup

	if w.cfg.ReapInterval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(w.cfg.ReapInterval)
			defer ticker.Stop()
			for {
				select {
				case <-claimCtx.Done():
					return
				case <-ticker.C:
					reaped, rErr := w.store.ReapExpiredAndExhausted(claimCtx, w.cfg.ReapBatchSize)
					if rErr == nil {
						w.recordReapMetrics(reaped)
					}
				}
			}
		}()
	}

	pollTicker := time.NewTicker(w.cfg.PollInterval)
	defer pollTicker.Stop()

	claimAndDispatch := func() {
		if claimCtx.Err() != nil {
			return
		}
		free := cap(w.slots) - len(w.slots)
		if free <= 0 {
			return
		}
		batch := min(free, w.cfg.ClaimBatchSize)
		claims, err := w.claimBatch(claimCtx, batch)
		if err != nil || len(claims) == 0 {
			return
		}
		for _, claim := range claims {
			w.slots <- struct{}{}
			wg.Add(1)
			c := claim
			go func() {
				defer func() {
					<-w.slots
					wg.Done()
				}()
				_ = w.ProcessClaim(workCtx, c)
			}()
		}
	}

	// Run one immediate poll cycle on startup before waiting on ticker.
	claimAndDispatch()

	for {
		select {
		case <-claimCtx.Done():
			wg.Wait()
			return nil
		case <-pollTicker.C:
			claimAndDispatch()
		}
	}
}

// ProcessOnce performs a single bounded poll-and-process cycle synchronously,
// returning the number of claimed jobs processed. Useful for deterministic tests.
func (w *WorkerPool) ProcessOnce(ctx context.Context) (int, error) {
	claims, err := w.claimBatch(ctx, w.cfg.ClaimBatchSize)
	if err != nil {
		return 0, err
	}
	for _, claim := range claims {
		if err := w.ProcessClaim(ctx, claim); err != nil {
			return len(claims), err
		}
	}
	return len(claims), nil
}

// ProcessClaim executes one claimed job end-to-end under its pinned historical
// pipeline revision, cooperative lease renewal, panic containment, output schema
// validation, canonical event construction, and atomic T4/T5 persistence.
//
// Attempt timeout boundary:
//   - Pinned pipeline revision lookup runs under the store's bounded operation
//     timeout prior to starting the attempt timer.
//   - AttemptTimeout (bounded by min(cfg.AttemptTimeout, remainingDBDeadline))
//     governs input construction, synchronous processor invocation, output schema
//     and partition-key validation, canonical event construction, pre-T4 checks,
//     and the T4 commit attempt.
//   - Cooperative cancellation is propagated via context.Context; arbitrary Go
//     processors cannot be forcibly terminated, so a worker slot is never
//     released or reused until the processor returns and the lease-renewal
//     goroutine has joined.
func (w *WorkerPool) ProcessClaim(ctx context.Context, claim application.JobClaim) error {
	if ctx == nil {
		ctx = context.Background()
	}
	startTime := time.Now()
	w.activeCount.Add(1)
	w.metrics.AddActiveWorkers(1)
	defer func() {
		w.activeCount.Add(-1)
		w.metrics.AddActiveWorkers(-1)
	}()

	procSpanCtx, procSpan, procTP := w.tracer.StartAsyncSpan(
		ctx,
		"worker.process_job",
		application.SpanLink{TraceParent: claim.TraceParent},
		"processing",
	)
	defer procSpan.End()
	ctx = procSpanCtx

	procLabel := "other"

	// Step 1: Resolve pinned historical pipeline revision (never reinterpret under newer active config).
	snap, err := w.pipelines.GetRevision(ctx, claim.Pipeline, claim.Revision)
	if err != nil {
		if errors.Is(err, application.ErrNotFound) || errors.Is(err, application.ErrInvalidConfig) {
			return w.recordFailure(ctx, claim, procLabel, startTime, false, "PIPELINE_REVISION_MISSING", "pinned pipeline revision unavailable")
		}
		return err
	}
	procLabel = snap.Processor.ID().String()

	// Step 2: Exact compiled processor lookup (never fallback to newer version).
	proc, err := w.registry.Resolve(snap.Processor)
	if err != nil {
		return w.recordFailure(ctx, claim, procLabel, startTime, false, "UNSUPPORTED_PROCESSOR", "pinned processor version not registered")
	}

	// Step 3: Bound attempt context by min(AttemptTimeout, remaining DB-authoritative deadline).
	remaining := claim.ProcessingDeadline.Sub(claim.DBNow)
	if remaining <= 0 {
		return w.recordFailure(ctx, claim, procLabel, startTime, true, "PROCESSING_DEADLINE_EXHAUSTED", "processing deadline already elapsed")
	}
	attemptDur := min(w.cfg.AttemptTimeout, remaining)
	attemptCtx, cancelAttempt := context.WithTimeout(ctx, attemptDur)
	defer cancelAttempt()

	// Step 4: Start one bounded lease-renewal goroutine strictly joined before returning.
	var leaseLost atomic.Bool
	renewCtx, stopRenew := context.WithCancel(context.Background())
	var renewWG sync.WaitGroup
	renewWG.Add(1)
	go func() {
		defer renewWG.Done()
		ticker := time.NewTicker(w.cfg.RenewalInterval)
		defer ticker.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				_, rErr := w.store.RenewLease(renewCtx, claim.JobID, claim.LeaseOwner, claim.LeaseFence, w.cfg.LeaseDuration)
				if errors.Is(rErr, application.ErrStaleLease) {
					leaseLost.Store(true)
					w.metrics.IncLeaseLost("processing", "stale_fence")
					cancelAttempt()
					return
				}
			}
		}
	}()
	defer func() {
		stopRenew()
		renewWG.Wait()
	}()

	// Step 5: Construct immutable ProcessInput for the pinned revision and invoke processor safely.
	ref, err := snap.Ref()
	if err != nil {
		return w.recordFailure(ctx, claim, procLabel, startTime, false, "INVALID_PIPELINE_REF", "invalid pinned pipeline reference")
	}
	pInput, err := application.NewProcessInputContext(attemptCtx, claim.JobID, ref, claim.Payload, claim.Metadata)
	if err != nil {
		if leaseLost.Load() {
			w.metrics.ObserveProcessingDuration(procLabel, "stale_lease", time.Since(startTime))
			return application.ErrStaleLease
		}
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			w.metrics.ObserveProcessingDuration(procLabel, "canceled", time.Since(startTime))
			return ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return w.recordFailure(ctx, claim, procLabel, startTime, true, "ATTEMPT_TIMEOUT", "attempt timed out during input preparation")
		}
		return w.recordFailure(ctx, claim, procLabel, startTime, false, "INVALID_INPUT", "invalid stored job payload")
	}

	res, procErr, panicked := invokeProcessorSafely(attemptCtx, proc, pInput)
	if leaseLost.Load() {
		w.metrics.ObserveProcessingDuration(procLabel, "stale_lease", time.Since(startTime))
		return application.ErrStaleLease
	}
	if panicked {
		return w.recordFailure(ctx, claim, procLabel, startTime, false, "PROCESSOR_PANIC", "processor panicked during execution")
	}
	if procErr != nil {
		if errors.Is(procErr, context.Canceled) && ctx.Err() != nil {
			// Clean shutdown interruption: leave work for next worker/reaper rather than marking permanent failure.
			w.metrics.ObserveProcessingDuration(procLabel, "canceled", time.Since(startTime))
			return ctx.Err()
		}
		retryable, code, reason := classifyProcessingError(procErr)
		return w.recordFailure(ctx, claim, procLabel, startTime, retryable, code, reason)
	}
	// F01: Reject attempt if timeout or cooperative cancellation fired before/as processor returned.
	if err := checkAttemptValid(ctx, attemptCtx, &leaseLost); err != nil {
		return w.handleAttemptInterruption(ctx, claim, procLabel, startTime, err)
	}

	// Step 6: Validate output size, pinned output JSON Schema, partition key, and canonical event envelope
	// strictly under attemptCtx, separating timeout/cancellation from permanent output defects (F01).
	outBytes := res.Data()
	if int64(len(outBytes)) > snap.MaxResultBytes {
		return w.recordFailure(ctx, claim, procLabel, startTime, false, "OUTPUT_TOO_LARGE", "processor output exceeds max_result_bytes")
	}
	validator, err := w.schemas.Compile(snap.SchemaDocuments())
	if err != nil {
		return w.recordFailure(ctx, claim, procLabel, startTime, false, "SCHEMA_COMPILE_ERROR", "failed to compile pinned output schema")
	}
	if err := validator.ValidatePayload(attemptCtx, snap.OutputSchemaID, outBytes); err != nil {
		if interruptErr := classifyAttemptContextError(ctx, attemptCtx, &leaseLost, err); interruptErr != nil {
			return w.handleAttemptInterruption(ctx, claim, procLabel, startTime, interruptErr)
		}
		return w.recordFailure(ctx, claim, procLabel, startTime, false, "OUTPUT_SCHEMA_VIOLATION", "processor output violated pinned output schema")
	}
	partKey, err := ExtractPartitionKey(attemptCtx, outBytes, snap.KeyField)
	if err != nil {
		if interruptErr := classifyAttemptContextError(ctx, attemptCtx, &leaseLost, err); interruptErr != nil {
			return w.handleAttemptInterruption(ctx, claim, procLabel, startTime, interruptErr)
		}
		return w.recordFailure(ctx, claim, procLabel, startTime, false, "INVALID_PARTITION_KEY", "missing or invalid output partition key")
	}
	eventID, err := w.eventIDFn()
	if err != nil {
		return w.recordFailure(ctx, claim, procLabel, startTime, true, "EVENT_ID_GENERATION_FAILED", "failed to generate event identity")
	}
	eventBytes, err := BuildCanonicalEventEnvelope(attemptCtx, eventID, snap, claim.JobID, claim.CorrelationID, outBytes, claim.DBNow)
	if err != nil {
		if interruptErr := classifyAttemptContextError(ctx, attemptCtx, &leaseLost, err); interruptErr != nil {
			return w.handleAttemptInterruption(ctx, claim, procLabel, startTime, interruptErr)
		}
		if errors.Is(err, application.ErrPayloadTooLarge) {
			return w.recordFailure(ctx, claim, procLabel, startTime, false, "EVENT_TOO_LARGE", "canonical event exceeds max_event_value_bytes")
		}
		return w.recordFailure(ctx, claim, procLabel, startTime, false, "EVENT_BUILD_FAILED", "failed to construct canonical event envelope")
	}

	// F01: Explicit pre-T4 ownership, timeout, and cancellation gate — never persist an invalid attempt.
	if err := checkAttemptValid(ctx, attemptCtx, &leaseLost); err != nil {
		return w.handleAttemptInterruption(ctx, claim, procLabel, startTime, err)
	}

	// Freeze approved W3C traceparent into immutable publication headers at initial T4 creation ONLY (Decision V).
	eventHeaders := map[string]string{
		"event_id":       eventID.String(),
		"event_type":     snap.EventType,
		"correlation_id": claim.CorrelationID.String(),
	}
	frozenTP := claim.TraceParent
	if frozenTP.IsZero() && !procTP.IsZero() {
		frozenTP = procTP
	}
	if !frozenTP.IsZero() {
		eventHeaders["traceparent"] = frozenTP.String()
	}

	// Step 7: Atomic T4 commit under attempt-bounded context (F01) with exact reconciliation (F06).
	commit := application.ResultAndOutboxCommit{
		JobID:                  claim.JobID,
		LeaseOwner:             claim.LeaseOwner,
		LeaseFence:             claim.LeaseFence,
		Processor:              snap.Processor,
		ResultBytes:            outBytes,
		OutputSchemaDigest:     snap.OutputSchemaDigest,
		EventID:                eventID,
		Topic:                  snap.Topic,
		PartitionKey:           partKey,
		EventValueBytes:        eventBytes,
		EventHeaders:           eventHeaders,
		MaxPublicationAttempts: snap.MaxPublicationAttempts,
		PublicationDeadline:    snap.PublicationDeadline,
		MaxLogicalBytes:        w.cfg.MaxLogicalBytes,
	}

	t4Err := w.store.CommitResultAndOutbox(attemptCtx, commit)
	if t4Err == nil {
		w.metrics.ObserveProcessingDuration(procLabel, "processed", time.Since(startTime))
		w.metrics.IncJobStateTransition("processing", "processed")
		return nil
	}
	if errors.Is(t4Err, application.ErrStaleLease) {
		w.metrics.ObserveProcessingDuration(procLabel, "stale_lease", time.Since(startTime))
		w.metrics.IncLeaseLost("processing", "stale_fence")
		return t4Err
	}
	if errors.Is(t4Err, application.ErrAmbiguousCommit) {
		recCtx, recCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer recCancel()
		rec, recErr := w.store.ReconcileResultCommit(recCtx, claim.JobID, eventID, outBytes)
		if recErr != nil {
			procSpan.SetStatusError("AMBIGUOUS_T4")
			w.metrics.ObserveProcessingDuration(procLabel, "ambiguous", time.Since(startTime))
			return t4Err
		}
		switch rec.Status {
		case application.ResultReconcileConfirmedSameAttempt:
			w.metrics.ObserveProcessingDuration(procLabel, "processed", time.Since(startTime))
			w.metrics.IncJobStateTransition("processing", "processed")
			return nil
		case application.ResultReconcileCommittedByOtherAttempt:
			// Another valid attempt committed; never generate a replacement event or duplicate "processed" metric.
			w.metrics.ObserveProcessingDuration(procLabel, "stale_lease", time.Since(startTime))
			w.metrics.IncLeaseLost("processing", "stale_fence")
			return application.ErrStaleLease
		default:
			// Unresolved ambiguous outcome: never apply stale T5 failure mutation or emit "processed".
			procSpan.SetStatusError("AMBIGUOUS_T4")
			w.metrics.ObserveProcessingDuration(procLabel, "ambiguous", time.Since(startTime))
			return t4Err
		}
	}
	procSpan.SetStatusError("T4_FAILED")
	switch {
	case errors.Is(t4Err, context.DeadlineExceeded):
		w.metrics.ObserveProcessingDuration(procLabel, "timeout", time.Since(startTime))
	case errors.Is(t4Err, context.Canceled):
		w.metrics.ObserveProcessingDuration(procLabel, "canceled", time.Since(startTime))
	case errors.Is(t4Err, application.ErrInvalidInput), errors.Is(t4Err, application.ErrInvalidState), errors.Is(t4Err, application.ErrPayloadTooLarge):
		w.metrics.ObserveProcessingDuration(procLabel, "permanent_failure", time.Since(startTime))
	default:
		w.metrics.ObserveProcessingDuration(procLabel, "retryable_failure", time.Since(startTime))
	}
	return t4Err
}

func (w *WorkerPool) recordReapMetrics(res application.ReapResult) {
	for i := 0; i < res.RecoveredExpiredCount; i++ {
		w.metrics.IncLeaseLost("reaper", "lease_expired")
		w.metrics.IncRetry("reaper", "reaper_recovery")
		w.metrics.IncJobStateTransition("reaper", "reaped_recovered")
	}
	for i := 0; i < res.FailedExpiredCount; i++ {
		w.metrics.IncLeaseLost("reaper", "lease_expired")
		w.metrics.IncJobStateTransition("reaper", "reaped_failed")
	}
	for i := 0; i < res.FailedPreClaimCount; i++ {
		w.metrics.IncJobStateTransition("reaper", "reaped_failed")
	}
}

func checkAttemptValid(parentCtx, attemptCtx context.Context, leaseLost *atomic.Bool) error {
	if leaseLost.Load() {
		return application.ErrStaleLease
	}
	if err := attemptCtx.Err(); err != nil {
		if parentCtx.Err() != nil {
			return parentCtx.Err()
		}
		return err
	}
	return nil
}

func classifyAttemptContextError(parentCtx, attemptCtx context.Context, leaseLost *atomic.Bool, opErr error) error {
	if leaseLost.Load() {
		return application.ErrStaleLease
	}
	if errors.Is(opErr, context.Canceled) && parentCtx.Err() != nil {
		return parentCtx.Err()
	}
	if errors.Is(opErr, context.DeadlineExceeded) || errors.Is(attemptCtx.Err(), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if errors.Is(opErr, context.Canceled) && attemptCtx.Err() != nil {
		return attemptCtx.Err()
	}
	return nil
}

func (w *WorkerPool) handleAttemptInterruption(parentCtx context.Context, claim application.JobClaim, procLabel string, startTime time.Time, err error) error {
	if errors.Is(err, application.ErrStaleLease) {
		w.metrics.ObserveProcessingDuration(procLabel, "stale_lease", time.Since(startTime))
		return application.ErrStaleLease
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return w.recordFailure(parentCtx, claim, procLabel, startTime, true, "ATTEMPT_TIMEOUT", "attempt deadline exceeded before T4 commit")
	}
	if parentCtx.Err() != nil {
		// Cooperative shutdown: never classify as permanent failure.
		w.metrics.ObserveProcessingDuration(procLabel, "canceled", time.Since(startTime))
		return parentCtx.Err()
	}
	return err
}

func (w *WorkerPool) recordFailure(ctx context.Context, claim application.JobClaim, procLabel string, startTime time.Time, retryable bool, code, reason string) error {
	var backoff time.Duration
	if retryable {
		backoff = ComputeBackoff(w.cfg.RetryBaseDelay, w.cfg.RetryMaxDelay, claim.GenerationAttempt, w.randUnit())
	}
	// Use a detached bounded context when recording failure so cooperative shutdown doesn't drop terminal state if lease is still valid.
	t5Ctx := ctx
	if t5Ctx.Err() != nil {
		t5Ctx = context.Background()
	}
	res, err := w.store.RecordProcessingFailure(t5Ctx, application.ProcessingFailureCommit{
		JobID:       claim.JobID,
		LeaseOwner:  claim.LeaseOwner,
		LeaseFence:  claim.LeaseFence,
		Retryable:   retryable,
		FailureCode: code,
		Backoff:     backoff,
		Reason:      reason,
	})
	if err != nil {
		if errors.Is(err, application.ErrStaleLease) {
			w.metrics.ObserveProcessingDuration(procLabel, "stale_lease", time.Since(startTime))
			w.metrics.IncLeaseLost("processing", "stale_fence")
		}
		return err
	}
	// Record T5 failure/retry metrics ONLY after durable T5 outcome is confirmed (F04).
	durOutcome := "retryable_failure"
	if code == "ATTEMPT_TIMEOUT" {
		durOutcome = "timeout"
	} else if res.Terminal {
		durOutcome = "permanent_failure"
	}
	w.metrics.ObserveProcessingDuration(procLabel, durOutcome, time.Since(startTime))
	if res.Terminal {
		w.metrics.IncJobStateTransition("processing", "permanent_failure")
	} else {
		w.metrics.IncJobStateTransition("processing", "retryable_failure")
		retryReason := "transient_error"
		switch code {
		case "ATTEMPT_TIMEOUT":
			retryReason = "attempt_timeout"
		case "PROCESSING_DEADLINE_EXHAUSTED":
			retryReason = "deadline_exhausted"
		}
		w.metrics.IncRetry("processing", retryReason)
	}
	return nil
}

func invokeProcessorSafely(
	ctx context.Context,
	proc application.Processor,
	input application.ProcessInput,
) (res application.ProcessResult, err error, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
		}
	}()
	res, err = proc.Process(ctx, input)
	return res, err, false
}

func classifyProcessingError(err error) (retryable bool, code, reason string) {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return true, "ATTEMPT_TIMEOUT", "processor attempt exceeded timeout"
	case errors.Is(err, application.ErrInvalidInput), errors.Is(err, application.ErrInvalidEnvelope):
		return false, "PROCESSOR_INVALID_INPUT", "processor rejected input as invalid"
	case errors.Is(err, application.ErrUnsupportedProcessor), errors.Is(err, application.ErrInvalidConfig):
		return false, "PROCESSOR_CONFIG_ERROR", "processor configuration or version error"
	case errors.Is(err, application.ErrProcessingFailed):
		return true, "PROCESSOR_TRANSIENT", "processor reported transient failure"
	default:
		return true, "PROCESSOR_TRANSIENT", "transient processing error"
	}
}

func cryptoRandUnit() float64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0.5
	}
	// Top 53 bits mapped cleanly into [0, 1).
	v := binary.BigEndian.Uint64(b[:]) >> 11
	return float64(v) / float64(uint64(1)<<53)
}
