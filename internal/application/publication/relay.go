package publication

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const (
	defaultPostACKCommitTimeout     = 2 * time.Second
	defaultClaimErrorReportInterval = 1 * time.Second
	maxSanitizedClaimErrorLen       = 256
)

// RelayPoolConfig defines bounded concurrency, lease renewal, reaper, retry,
// and post-ACK commit timeout parameters for the publication relay pool.
type RelayPoolConfig struct {
	RelayOwner          string
	RelaySlots          int
	ClaimBatchSize      int
	PollInterval        time.Duration
	DeliveryTimeout     time.Duration
	LeaseDuration       time.Duration
	RenewalInterval     time.Duration
	ReapInterval        time.Duration
	ReapBatchSize       int
	RetryBaseDelay      time.Duration
	RetryMaxDelay       time.Duration
	CommitTimeout       time.Duration
	RequireScopedClaims bool
	ClaimEligibility    application.PublicationClaimEligibility
	RandUnit            func() float64
	// OnClaimError optionally receives bounded, sanitized background claim/isolation
	// errors observed by RunWithDrain while still dispatching all committed healthy claims
	// (F13-B). Leave nil when background reporting is not attached.
	OnClaimError func(err error, committedClaims int)
	// ClaimErrorReportInterval bounds repeated OnClaimError invocations in RunWithDrain
	// to prevent log storms or unbounded volume (defaults to 1s when 0).
	ClaimErrorReportInterval time.Duration
	Metrics                  application.MetricsRecorder
	Tracer                   application.Tracer
}

// Validate enforces bounded concurrency and cross-field timing safety invariants.
func (c RelayPoolConfig) Validate() error {
	if len(c.RelayOwner) == 0 || len(c.RelayOwner) > 128 || strings.TrimSpace(c.RelayOwner) != c.RelayOwner {
		return fmt.Errorf("RelayOwner must be 1..128 trimmed characters: %w", application.ErrInvalidConfig)
	}
	if c.RelaySlots < 1 || c.RelaySlots > 64 {
		return fmt.Errorf("RelaySlots must be 1..64: %w", application.ErrInvalidConfig)
	}
	if c.ClaimBatchSize < 1 || c.ClaimBatchSize > c.RelaySlots {
		return fmt.Errorf("ClaimBatchSize must be 1..RelaySlots: %w", application.ErrInvalidConfig)
	}
	if c.PollInterval < 10*time.Millisecond {
		return fmt.Errorf("PollInterval must be >= 10ms: %w", application.ErrInvalidConfig)
	}
	if c.DeliveryTimeout < 50*time.Millisecond {
		return fmt.Errorf("DeliveryTimeout must be >= 50ms: %w", application.ErrInvalidConfig)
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
	if c.CommitTimeout < 0 || (c.CommitTimeout > 0 && c.CommitTimeout < 50*time.Millisecond) {
		return fmt.Errorf("CommitTimeout must be 0 or >= 50ms: %w", application.ErrInvalidConfig)
	}
	if c.ClaimErrorReportInterval < 0 {
		return fmt.Errorf("ClaimErrorReportInterval must be >= 0: %w", application.ErrInvalidConfig)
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

// RelayPool runs a fixed-slot bounded outbox publication relay loop and optional
// bounded publication reaper backed strictly by consumer-owned application ports.
type RelayPool struct {
	cfg                      RelayPoolConfig
	store                    application.PublicationStore
	scopedStore              application.ScopedPublicationClaimer
	eligibility              application.PublicationClaimEligibility
	useScoped                bool
	publisher                application.EventPublisher
	commitTimeout            time.Duration
	randUnit                 func() float64
	onClaimError             func(err error, committedClaims int)
	claimErrorReportInterval time.Duration
	metrics                  application.MetricsRecorder
	tracer                   application.Tracer
	activeCount              atomic.Int32
	slots                    chan struct{}
}

// NewRelayPool validates configuration and dependencies and returns a RelayPool.
func NewRelayPool(
	cfg RelayPoolConfig,
	store application.PublicationStore,
	publisher application.EventPublisher,
) (*RelayPool, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if store == nil || publisher == nil {
		return nil, fmt.Errorf("RelayPool requires non-nil store and publisher: %w", application.ErrInvalidConfig)
	}
	scopedStore, hasScoped := store.(application.ScopedPublicationClaimer)
	useScoped := cfg.RequireScopedClaims || len(cfg.ClaimEligibility.AllowedTopics) > 0
	if useScoped {
		if !hasScoped {
			return nil, fmt.Errorf("RelayPool requires store implementing ScopedPublicationClaimer: %w", application.ErrInvalidConfig)
		}
		if err := cfg.ClaimEligibility.Validate(); err != nil {
			return nil, err
		}
	}
	commitTimeout := cfg.CommitTimeout
	if commitTimeout == 0 {
		commitTimeout = defaultPostACKCommitTimeout
	}
	randUnit := cfg.RandUnit
	if randUnit == nil {
		randUnit = cryptoRandUnit
	}
	claimErrInterval := cfg.ClaimErrorReportInterval
	if claimErrInterval == 0 {
		claimErrInterval = defaultClaimErrorReportInterval
	}
	metrics := cfg.Metrics
	if metrics == nil {
		metrics = application.NopMetricsRecorder{}
	}
	tracer := cfg.Tracer
	if tracer == nil {
		tracer = application.NopTracer{}
	}
	return &RelayPool{
		cfg:                      cfg,
		store:                    store,
		scopedStore:              scopedStore,
		eligibility:              cfg.ClaimEligibility,
		useScoped:                useScoped,
		publisher:                publisher,
		commitTimeout:            commitTimeout,
		randUnit:                 randUnit,
		onClaimError:             cfg.OnClaimError,
		claimErrorReportInterval: claimErrInterval,
		metrics:                  metrics,
		tracer:                   tracer,
		slots:                    make(chan struct{}, cfg.RelaySlots),
	}, nil
}

// ActivePublishers returns the current number of occupied publication relay slots.
func (r *RelayPool) ActivePublishers() int {
	if r == nil {
		return 0
	}
	return int(r.activeCount.Load())
}

func (r *RelayPool) claimBatch(ctx context.Context, batch int) ([]application.PublicationClaim, error) {
	if r.useScoped {
		return r.scopedStore.ClaimPublicationsScoped(ctx, r.cfg.RelayOwner, batch, r.cfg.LeaseDuration, r.eligibility)
	}
	return r.store.ClaimPublications(ctx, r.cfg.RelayOwner, batch, r.cfg.LeaseDuration)
}

// Run polls for eligible outbox publications and runs bounded expiration reaping
// until ctx is canceled, then stops claiming immediately and waits for all active
// relay slots and their lease-renewal goroutines to finish cleanly.
func (r *RelayPool) Run(ctx context.Context) error {
	return r.RunWithDrain(ctx, ctx)
}

// RunWithDrain separates the stop-claim barrier (claimCtx) from active-attempt
// cancellation (workCtx) so graceful shutdown stops claiming new publications
// immediately while allowing in-flight broker deliveries and T7 receipt commits
// to complete within the grace budget before forced cancellation (F03).
func (r *RelayPool) RunWithDrain(claimCtx, workCtx context.Context) error {
	if claimCtx == nil {
		claimCtx = context.Background()
	}
	if workCtx == nil {
		workCtx = context.Background()
	}
	var wg sync.WaitGroup

	if r.cfg.ReapInterval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(r.cfg.ReapInterval)
			defer ticker.Stop()
			for {
				select {
				case <-claimCtx.Done():
					return
				case <-ticker.C:
					reaped, rErr := r.store.ReapExpiredAndExhaustedPublications(claimCtx, r.cfg.ReapBatchSize)
					if rErr == nil {
						r.recordReapMetrics(reaped)
					}
				}
			}
		}()
	}

	pollTicker := time.NewTicker(r.cfg.PollInterval)
	defer pollTicker.Stop()

	var (
		lastClaimErrReport time.Time
		suppressedErrors   uint64
	)
	reportClaimError := func(err error, committedClaims int) {
		if err == nil || r.onClaimError == nil {
			return
		}
		// Expected stop-claim cancellation with no committed claims is normal shutdown.
		if claimCtx.Err() != nil && committedClaims == 0 &&
			(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			return
		}
		now := time.Now()
		if !lastClaimErrReport.IsZero() && now.Sub(lastClaimErrReport) < r.claimErrorReportInterval {
			suppressedErrors++
			return
		}
		suppressed := suppressedErrors
		suppressedErrors = 0
		lastClaimErrReport = now
		r.onClaimError(sanitizeClaimError(err, suppressed), committedClaims)
	}

	claimAndDispatch := func() {
		if claimCtx.Err() != nil {
			return
		}
		free := cap(r.slots) - len(r.slots)
		if free <= 0 {
			return
		}
		batch := min(free, r.cfg.ClaimBatchSize)
		claims, claimErr := r.claimBatch(claimCtx, batch)
		// F13/F13-B: Always dispatch any already-committed healthy claims even if a sibling
		// corrupt record's isolation returned an error, then report the sanitized claim error
		// through the bounded background reporting boundary.
		for _, claim := range claims {
			r.slots <- struct{}{}
			wg.Add(1)
			c := claim
			go func() {
				defer func() {
					<-r.slots
					wg.Done()
				}()
				_ = r.ProcessClaim(workCtx, c)
			}()
		}
		if claimErr != nil {
			reportClaimError(claimErr, len(claims))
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

// ProcessOnce performs a single bounded claim-and-publish cycle synchronously,
// returning the number of claimed publications processed.
// F13: If claimBatch returns already-committed healthy claims alongside an
// isolation error for a corrupt sibling record, ProcessOnce processes every
// committed healthy claim before returning the isolation error so valid
// leased ownership is never stranded or discarded.
func (r *RelayPool) ProcessOnce(ctx context.Context) (int, error) {
	claims, claimErr := r.claimBatch(ctx, r.cfg.ClaimBatchSize)
	if len(claims) == 0 {
		return 0, claimErr
	}
	processed := 0
	for _, claim := range claims {
		if err := r.ProcessClaim(ctx, claim); err != nil {
			if claimErr != nil {
				return processed, errors.Join(err, claimErr)
			}
			return processed, err
		}
		processed++
	}
	return processed, claimErr
}

// ProcessClaim publishes one claimed immutable outbox record under cooperative
// lease renewal, bounded attempt timeout, and fenced T7/T8 persistence.
//
// Invariants enforced:
//   - No external Kafka I/O ever occurs while holding a SQL transaction or lock.
//   - A relay slot is never released until EventPublisher.Publish returns and
//     the lease-renewal goroutine has joined.
//   - Confirmed broker ACK receipts are committed atomically via T7 under a
//     bounded post-ACK commit budget; ambiguous T7 commits are reconciled by
//     exact (event_id, topic, partition, offset) and NEVER trigger a stale T8
//     failure write or immediate resend on the same claim.
//   - Lost leases and cooperative shutdown cancellations do NOT emit stale T7
//     or permanent T8 writes.
func (r *RelayPool) ProcessClaim(ctx context.Context, claim application.PublicationClaim) error {
	if ctx == nil {
		ctx = context.Background()
	}
	startTime := time.Now()
	r.activeCount.Add(1)
	r.metrics.AddActivePublishers(1)
	defer func() {
		r.activeCount.Add(-1)
		r.metrics.AddActivePublishers(-1)
	}()

	var linkTP application.TraceParent
	if rawTP, ok := claim.Record.Headers()["traceparent"]; ok {
		if parsed, tpErr := application.ParseTraceParent(rawTP); tpErr == nil {
			linkTP = parsed
		}
	}
	pubSpanCtx, pubSpan, _ := r.tracer.StartAsyncSpan(
		ctx,
		"relay.publish_event",
		application.SpanLink{TraceParent: linkTP},
		"publication",
	)
	defer pubSpan.End()
	ctx = pubSpanCtx

	// Step 1: Enforce DB-authoritative publication deadline before attempting publish.
	remaining := claim.Deadline.Sub(claim.DBNow)
	if remaining <= 0 {
		return r.recordFailure(ctx, claim, startTime, true, false, "PUBLICATION_DEADLINE_EXHAUSTED", "publication deadline already elapsed")
	}
	attemptDur := min(r.cfg.DeliveryTimeout, remaining)
	attemptCtx, cancelAttempt := context.WithTimeout(ctx, attemptDur)
	defer cancelAttempt()

	// Step 2: Start one bounded lease-renewal goroutine strictly joined before returning.
	var leaseLost atomic.Bool
	renewCtx, stopRenew := context.WithCancel(context.Background())
	var renewWG sync.WaitGroup
	renewWG.Add(1)
	go func() {
		defer renewWG.Done()
		ticker := time.NewTicker(r.cfg.RenewalInterval)
		defer ticker.Stop()
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				_, rErr := r.store.RenewPublicationLease(
					renewCtx,
					claim.Record.EventID(),
					claim.Record.JobID(),
					claim.LeaseOwner,
					claim.LeaseFence,
					r.cfg.LeaseDuration,
				)
				if errors.Is(rErr, application.ErrStaleLease) {
					leaseLost.Store(true)
					r.metrics.IncLeaseLost("publication", "stale_fence")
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

	// Step 3: Publish exact immutable event to external broker outside any DB lock.
	receipt, pubErr := r.publisher.Publish(attemptCtx, claim.Record)
	if pubErr != nil {
		if leaseLost.Load() {
			r.metrics.ObservePublicationDuration("stale_lease", time.Since(startTime))
			return application.ErrStaleLease
		}
		// Clean shutdown interruption: leave SENDING lease to expire and be recovered
		// safely without falsely recording a permanent failure or burning an extra write.
		if errors.Is(pubErr, context.Canceled) && ctx.Err() != nil {
			r.metrics.ObservePublicationDuration("canceled", time.Since(startTime))
			return ctx.Err()
		}
		var pErr *application.PublishError
		if errors.As(pubErr, &pErr) && errors.Is(pErr.Cause, context.Canceled) && ctx.Err() != nil {
			r.metrics.ObservePublicationDuration("canceled", time.Since(startTime))
			return ctx.Err()
		}
		ambiguous := errors.Is(pubErr, context.DeadlineExceeded) || (pErr != nil && pErr.Class == application.PublishFailureAmbiguous)
		retryable, code, reason := application.ClassifyPublishError(pubErr)
		return r.recordFailure(ctx, claim, startTime, retryable, ambiguous, code, reason)
	}

	// Step 4: Validate confirmed broker receipt invariants before attempting T7.
	if err := receipt.Validate(); err != nil {
		return r.recordFailure(ctx, claim, startTime, false, false, "INVALID_BROKER_RECEIPT", "broker returned invalid acknowledgement receipt")
	}
	if receipt.Topic != claim.Record.Topic() {
		return r.recordFailure(ctx, claim, startTime, false, false, "RECEIPT_TOPIC_MISMATCH", "broker receipt topic mismatch")
	}
	if leaseLost.Load() {
		r.metrics.ObservePublicationDuration("stale_lease", time.Since(startTime))
		return application.ErrStaleLease
	}

	// Step 5: Commit atomic T7 (ACKED + COMPLETED + history + active slot release).
	// Use a bounded post-ACK context detached from shutdown cancellation so a broker
	// ACK received right before shutdown has a bounded window to persist durably.
	commitCtx, cancelCommit := context.WithTimeout(context.WithoutCancel(ctx), r.commitTimeout)
	defer cancelCommit()

	commitRes, commitErr := r.store.CommitPublicationReceipt(commitCtx, application.PublicationReceiptCommit{
		EventID:    claim.Record.EventID(),
		JobID:      claim.Record.JobID(),
		LeaseOwner: claim.LeaseOwner,
		LeaseFence: claim.LeaseFence,
		Receipt:    receipt,
	})
	if commitErr == nil {
		// F04-A: Measure end-to-end latency from admission (JobCreatedAt) to confirmed durable
		// T7 completion timestamp (job_history COMPLETED.at transition-time proxy, NOT receipt.AckedAt).
		r.recordConfirmedCompletion(claim, commitRes.CompletedAt, time.Since(startTime))
		return nil
	}
	if errors.Is(commitErr, application.ErrStaleLease) {
		r.metrics.ObservePublicationDuration("stale_lease", time.Since(startTime))
		r.metrics.IncLeaseLost("publication", "stale_fence")
		return application.ErrStaleLease
	}

	// Step 6: Ambiguous or transport-interrupted T7 commit — reconcile by exact
	// (event_id, topic, partition, offset). NEVER apply a stale T8 failure write
	// after an unresolved T7 and NEVER resend immediately on the same claim.
	if errors.Is(commitErr, application.ErrAmbiguousCommit) ||
		errors.Is(commitErr, application.ErrDependencyUnavailable) ||
		errors.Is(commitErr, context.DeadlineExceeded) ||
		errors.Is(commitErr, context.Canceled) {
		recCtx, cancelRec := context.WithTimeout(context.WithoutCancel(ctx), r.commitTimeout)
		defer cancelRec()
		rec, recErr := r.store.ReconcilePublicationReceipt(recCtx, claim.Record.JobID(), claim.Record.EventID(), receipt)
		if recErr == nil {
			switch rec.Status {
			case application.PublicationReconcileConfirmedSameReceipt:
				// F04-A: Confirmed this exact attempt's receipt committed durably; use authoritative
				// persisted T7 COMPLETED timestamp (NOT broker receipt.AckedAt).
				r.recordConfirmedCompletion(claim, rec.CompletedAt, time.Since(startTime))
				return nil
			case application.PublicationReconcileCommittedByOtherReceipt:
				// F04/F04-A: Another valid attempt already completed the job with a different receipt.
				// Do NOT emit a duplicate "completed" transition or e2e latency observation!
				r.metrics.ObservePublicationDuration("stale_lease", time.Since(startTime))
				r.metrics.IncLeaseLost("publication", "stale_fence")
				return nil
			}
		}
		pubSpan.SetStatusError("AMBIGUOUS_T7")
		r.metrics.ObservePublicationDuration("ambiguous", time.Since(startTime))
		return application.ErrAmbiguousCommit
	}
	pubSpan.SetStatusError("T7_FAILED")
	r.metrics.ObservePublicationDuration("permanent_failure", time.Since(startTime))
	return commitErr
}

// recordConfirmedCompletion records durable T7 completion metrics strictly after
// confirmed commit or same-receipt reconciliation. End-to-end duration measures
// JobCreatedAt -> durable T7 COMPLETED transition timestamp (job_history.at proxy).
func (r *RelayPool) recordConfirmedCompletion(claim application.PublicationClaim, durableCompletedAt time.Time, attemptDur time.Duration) {
	r.metrics.ObservePublicationDuration("completed", attemptDur)
	r.metrics.IncJobStateTransition("publication", "completed")
	if !claim.JobCreatedAt.IsZero() && !durableCompletedAt.IsZero() {
		r.metrics.ObserveJobEndToEndDuration(claim.Pipeline.String(), "completed", durableCompletedAt.Sub(claim.JobCreatedAt))
	}
}

func (r *RelayPool) recordReapMetrics(res application.PublicationReapResult) {
	for i := 0; i < res.RecoveredExpiredCount; i++ {
		r.metrics.IncLeaseLost("reaper", "lease_expired")
		r.metrics.IncRetry("reaper", "reaper_recovery")
		r.metrics.IncJobStateTransition("reaper", "reaped_recovered")
	}
	for i := 0; i < res.FailedExpiredCount; i++ {
		r.metrics.IncLeaseLost("reaper", "lease_expired")
		r.metrics.IncJobStateTransition("reaper", "reaped_failed")
	}
	for i := 0; i < res.FailedPreClaimCount; i++ {
		r.metrics.IncJobStateTransition("reaper", "reaped_failed")
	}
}

func (r *RelayPool) recordFailure(
	ctx context.Context,
	claim application.PublicationClaim,
	startTime time.Time,
	retryable bool,
	ambiguous bool,
	code, reason string,
) error {
	if ctx.Err() != nil {
		r.metrics.ObservePublicationDuration("canceled", time.Since(startTime))
		return ctx.Err()
	}
	backoff := time.Duration(0)
	if retryable {
		backoff = ComputeBackoff(r.cfg.RetryBaseDelay, r.cfg.RetryMaxDelay, claim.GenerationAttempt, r.randUnit())
	}
	res, err := r.store.RecordPublicationFailure(ctx, application.PublicationFailureCommit{
		EventID:     claim.Record.EventID(),
		JobID:       claim.Record.JobID(),
		LeaseOwner:  claim.LeaseOwner,
		LeaseFence:  claim.LeaseFence,
		Retryable:   retryable,
		FailureCode: code,
		Backoff:     backoff,
		Reason:      reason,
	})
	if err != nil {
		if errors.Is(err, application.ErrStaleLease) {
			r.metrics.ObservePublicationDuration("stale_lease", time.Since(startTime))
			r.metrics.IncLeaseLost("publication", "stale_fence")
		}
		return err
	}
	// F04: Record T8 failure and automatic retry metrics ONLY after durable T8 outcome is confirmed.
	durOutcome := "retryable_failure"
	if ambiguous {
		durOutcome = "ambiguous"
	} else if res.Terminal {
		durOutcome = "permanent_failure"
	}
	r.metrics.ObservePublicationDuration(durOutcome, time.Since(startTime))
	if res.Terminal {
		r.metrics.IncJobStateTransition("publication", "permanent_failure")
	} else {
		r.metrics.IncJobStateTransition("publication", "retryable_failure")
		retryReason := "transient_error"
		switch {
		case strings.Contains(code, "TIMEOUT"):
			retryReason = "broker_timeout"
		case ambiguous:
			retryReason = "broker_ambiguous"
		case strings.Contains(code, "UNAVAILABLE"), strings.Contains(code, "BUFFER"):
			retryReason = "broker_unavailable"
		case code == "PUBLICATION_DEADLINE_EXHAUSTED":
			retryReason = "deadline_exhausted"
		}
		r.metrics.IncRetry("publication", retryReason)
	}
	return nil
}

type sanitizedClaimError struct {
	code       string
	suppressed uint64
	sentinels  []error
}

func (e *sanitizedClaimError) Error() string {
	if e.suppressed > 0 {
		return fmt.Sprintf("%s (suppressed=%d)", e.code, e.suppressed)
	}
	return e.code
}

func (e *sanitizedClaimError) Unwrap() []error { return e.sentinels }

var knownClaimSentinels = []error{
	application.ErrAmbiguousCommit,
	application.ErrCapacityDrift,
	application.ErrStaleLease,
	application.ErrInvalidState,
	application.ErrDependencyUnavailable,
	context.DeadlineExceeded,
	context.Canceled,
}

// ClassifyClaimErrorCode maps a publication claim/isolation error strictly to a
// fixed allowlisted operational error code so arbitrary DB, broker, or callback
// error strings are never emitted to structured logs (F02).
func ClassifyClaimErrorCode(err error) string {
	if err == nil {
		return ""
	}
	var se *sanitizedClaimError
	if errors.As(err, &se) && se.code != "" {
		return se.code
	}
	switch {
	case errors.Is(err, application.ErrAmbiguousCommit):
		return "AMBIGUOUS_COMMIT"
	case errors.Is(err, application.ErrCapacityDrift):
		return "CAPACITY_DRIFT"
	case errors.Is(err, application.ErrStaleLease):
		return "STALE_LEASE"
	case errors.Is(err, application.ErrInvalidState):
		return "INVALID_STATE"
	case errors.Is(err, application.ErrDependencyUnavailable):
		return "DEPENDENCY_UNAVAILABLE"
	case errors.Is(err, context.DeadlineExceeded):
		return "TIMEOUT"
	case errors.Is(err, context.Canceled):
		return "CANCELED"
	default:
		return "CLAIM_ERROR"
	}
}

// SuppressedClaimErrors returns the rate-limited suppressed error count recorded on err, if any.
func SuppressedClaimErrors(err error) uint64 {
	var se *sanitizedClaimError
	if errors.As(err, &se) {
		return se.suppressed
	}
	return 0
}

func sanitizeClaimError(err error, suppressed uint64) error {
	var matched []error
	for _, s := range knownClaimSentinels {
		if errors.Is(err, s) {
			matched = append(matched, s)
		}
	}
	return &sanitizedClaimError{
		code:       ClassifyClaimErrorCode(err),
		suppressed: suppressed,
		sentinels:  matched,
	}
}
