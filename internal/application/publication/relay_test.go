package publication_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/publication"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

func mustClaim(t *testing.T) application.PublicationClaim {
	t.Helper()
	evtID, err := domain.ParseEventID("evt_0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := domain.ParseJobID("job_0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	rec, err := application.NewPublicationRecord(
		evtID,
		jobID,
		"eventworks.test.processed.v1",
		[]byte(jobID.String()),
		json.RawMessage(`{"schema_version":"1.0","event_id":"evt_0123456789abcdef0123456789abcdef","job_id":"job_0123456789abcdef0123456789abcdef"}`),
		map[string]string{"event_id": evtID.String(), "job_id": jobID.String()},
	)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	return application.PublicationClaim{
		Record:            rec,
		AttemptTotal:      1,
		Generation:        1,
		GenerationAttempt: 1,
		MaxAttempts:       5,
		LeaseOwner:        "relay-1",
		LeaseFence:        1,
		LeaseUntil:        now.Add(30 * time.Second),
		Deadline:          now.Add(600 * time.Second),
		DBNow:             now,
	}
}

func baseRelayCfg() publication.RelayPoolConfig {
	return publication.RelayPoolConfig{
		RelayOwner:      "relay-1",
		RelaySlots:      2,
		ClaimBatchSize:  2,
		PollInterval:    20 * time.Millisecond,
		DeliveryTimeout: 2 * time.Second,
		LeaseDuration:   300 * time.Millisecond,
		RenewalInterval: 50 * time.Millisecond,
		ReapInterval:    0,
		RetryBaseDelay:  100 * time.Millisecond,
		RetryMaxDelay:   500 * time.Millisecond,
		CommitTimeout:   500 * time.Millisecond,
		RandUnit:        func() float64 { return 1.0 },
	}
}

type fakePubStore struct {
	mu           sync.Mutex
	claimsQueue  [][]application.PublicationClaim
	claimErr     error
	renewFn      func(ctx context.Context, eventID domain.EventID, jobID domain.JobID, owner string, fence int64, dur time.Duration) (time.Time, error)
	commitFn     func(ctx context.Context, c application.PublicationReceiptCommit) (application.PublicationReceiptCommitResult, error)
	reconcileFn  func(ctx context.Context, jobID domain.JobID, expectedEventID domain.EventID, expected application.PublishReceipt) (application.PublicationReceiptReconciliation, error)
	failFn       func(ctx context.Context, f application.PublicationFailureCommit) (application.PublicationFailureResult, error)
	requeueFn    func(ctx context.Context, req application.PublicationRequeueRequest) (application.JobSnapshot, error)
	commits      []application.PublicationReceiptCommit
	reconciles   int
	failures     []application.PublicationFailureCommit
	requeueCalls int
}

func (s *fakePubStore) ClaimPublications(_ context.Context, _ string, limit int, _ time.Duration) ([]application.PublicationClaim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.claimsQueue) == 0 {
		return nil, s.claimErr
	}
	batch := s.claimsQueue[0]
	s.claimsQueue = s.claimsQueue[1:]
	if len(batch) > limit {
		return batch[:limit], s.claimErr
	}
	return batch, s.claimErr
}

func (s *fakePubStore) RenewPublicationLease(ctx context.Context, eventID domain.EventID, jobID domain.JobID, owner string, fence int64, dur time.Duration) (time.Time, error) {
	if s.renewFn != nil {
		return s.renewFn(ctx, eventID, jobID, owner, fence, dur)
	}
	return time.Now().UTC().Add(dur), nil
}

func (s *fakePubStore) commitCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.commits)
}

func (s *fakePubStore) CommitPublicationReceipt(ctx context.Context, c application.PublicationReceiptCommit) (application.PublicationReceiptCommitResult, error) {
	s.mu.Lock()
	s.commits = append(s.commits, c)
	fn := s.commitFn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, c)
	}
	return application.PublicationReceiptCommitResult{CompletedAt: time.Now().UTC()}, nil
}

func (s *fakePubStore) ReconcilePublicationReceipt(ctx context.Context, jobID domain.JobID, expectedEventID domain.EventID, expected application.PublishReceipt) (application.PublicationReceiptReconciliation, error) {
	s.mu.Lock()
	s.reconciles++
	fn := s.reconcileFn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, jobID, expectedEventID, expected)
	}
	return application.PublicationReceiptReconciliation{Status: application.PublicationReconcileUnresolved}, nil
}

func (s *fakePubStore) RecordPublicationFailure(ctx context.Context, f application.PublicationFailureCommit) (application.PublicationFailureResult, error) {
	s.mu.Lock()
	s.failures = append(s.failures, f)
	fn := s.failFn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, f)
	}
	return application.PublicationFailureResult{
		Terminal:         !f.Retryable,
		PublicationState: domain.PublicationStateRetrying,
		JobState:         domain.JobStatePublishRetrying,
	}, nil
}

func (s *fakePubStore) ReapExpiredAndExhaustedPublications(_ context.Context, _ int) (application.PublicationReapResult, error) {
	return application.PublicationReapResult{}, nil
}

func (s *fakePubStore) RequeuePublication(ctx context.Context, req application.PublicationRequeueRequest) (application.JobSnapshot, error) {
	s.mu.Lock()
	s.requeueCalls++
	fn := s.requeueFn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return application.JobSnapshot{JobID: req.JobID, Status: domain.JobStatePublishRetrying}, nil
}

type fakePublisher struct {
	publishFn func(ctx context.Context, rec application.PublicationRecord) (application.PublishReceipt, error)
	calls     atomic.Int32
}

func (p *fakePublisher) Publish(ctx context.Context, rec application.PublicationRecord) (application.PublishReceipt, error) {
	p.calls.Add(1)
	if p.publishFn != nil {
		return p.publishFn(ctx, rec)
	}
	return application.PublishReceipt{
		Topic:     rec.Topic(),
		Partition: 0,
		Offset:    42,
		AckedAt:   time.Now().UTC(),
	}, nil
}

func (p *fakePublisher) Close() {}

func TestComputeBackoffBoundsAndSaturation(t *testing.T) {
	if got := publication.ComputeBackoff(time.Second, 30*time.Second, 1, 1.0); got != time.Second {
		t.Fatalf("attempt 1 = %v, want 1s", got)
	}
	if got := publication.ComputeBackoff(time.Second, 30*time.Second, 5, 1.0); got != 16*time.Second {
		t.Fatalf("attempt 5 = %v, want 16s", got)
	}
	if got := publication.ComputeBackoff(time.Second, 30*time.Second, 1000, 1.0); got != 30*time.Second {
		t.Fatalf("huge attempt = %v, want capped 30s without overflow", got)
	}
	if got := publication.ComputeBackoff(time.Second, 30*time.Second, 3, 0.0); got != 0 {
		t.Fatalf("zero jitter = %v, want 0", got)
	}
}

func TestRelayPoolConfigValidation(t *testing.T) {
	cfg := baseRelayCfg()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid config failed: %v", err)
	}

	bad := cfg
	bad.ClaimBatchSize = bad.RelaySlots + 1
	if !errors.Is(bad.Validate(), application.ErrInvalidConfig) {
		t.Fatalf("ClaimBatchSize > RelaySlots must fail with ErrInvalidConfig")
	}

	bad = cfg
	bad.LeaseDuration = 2 * bad.RenewalInterval
	if !errors.Is(bad.Validate(), application.ErrInvalidConfig) {
		t.Fatalf("LeaseDuration < 3x RenewalInterval must fail with ErrInvalidConfig")
	}
}

func TestRelayPoolHappyPathPublishAndT7(t *testing.T) {
	store := &fakePubStore{}
	pub := &fakePublisher{}
	pool, err := publication.NewRelayPool(baseRelayCfg(), store, pub)
	if err != nil {
		t.Fatal(err)
	}
	claim := mustClaim(t)
	if err := pool.ProcessClaim(context.Background(), claim); err != nil {
		t.Fatalf("ProcessClaim failed: %v", err)
	}
	if pub.calls.Load() != 1 {
		t.Fatalf("publish calls = %d, want 1", pub.calls.Load())
	}
	if len(store.commits) != 1 || store.commits[0].Receipt.Offset != 42 {
		t.Fatalf("unexpected commits: %+v", store.commits)
	}
	if len(store.failures) != 0 {
		t.Fatalf("unexpected failures: %+v", store.failures)
	}
}

func TestRelayPoolTransientAndPermanentClassification(t *testing.T) {
	t.Run("transient_retries_with_backoff", func(t *testing.T) {
		store := &fakePubStore{}
		pub := &fakePublisher{
			publishFn: func(_ context.Context, _ application.PublicationRecord) (application.PublishReceipt, error) {
				return application.PublishReceipt{}, &application.PublishError{
					Class:   application.PublishFailureTransient,
					Code:    "KAFKA_BROKER_UNAVAILABLE",
					Message: "broker unavailable",
				}
			},
		}
		pool, err := publication.NewRelayPool(baseRelayCfg(), store, pub)
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.ProcessClaim(context.Background(), mustClaim(t)); err != nil {
			t.Fatalf("ProcessClaim returned unexpected error: %v", err)
		}
		if len(store.failures) != 1 || !store.failures[0].Retryable || store.failures[0].Backoff != 100*time.Millisecond {
			t.Fatalf("unexpected transient failure commit: %+v", store.failures)
		}
	})

	t.Run("permanent_fails_without_backoff", func(t *testing.T) {
		store := &fakePubStore{}
		pub := &fakePublisher{
			publishFn: func(_ context.Context, _ application.PublicationRecord) (application.PublishReceipt, error) {
				return application.PublishReceipt{}, &application.PublishError{
					Class:   application.PublishFailurePermanent,
					Code:    "TOPIC_NOT_AUTHORIZED",
					Message: "topic denied",
				}
			},
		}
		pool, err := publication.NewRelayPool(baseRelayCfg(), store, pub)
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.ProcessClaim(context.Background(), mustClaim(t)); err != nil {
			t.Fatalf("ProcessClaim returned unexpected error: %v", err)
		}
		if len(store.failures) != 1 || store.failures[0].Retryable || store.failures[0].Backoff != 0 {
			t.Fatalf("unexpected permanent failure commit: %+v", store.failures)
		}
	})
}

func TestRelayPoolLeaseLossPreventsStaleT7AndT8(t *testing.T) {
	store := &fakePubStore{
		renewFn: func(_ context.Context, _ domain.EventID, _ domain.JobID, _ string, _ int64, _ time.Duration) (time.Time, error) {
			return time.Time{}, application.ErrStaleLease
		},
	}
	pub := &fakePublisher{
		publishFn: func(ctx context.Context, _ application.PublicationRecord) (application.PublishReceipt, error) {
			<-ctx.Done()
			return application.PublishReceipt{}, ctx.Err()
		},
	}
	cfg := baseRelayCfg()
	cfg.RenewalInterval = 25 * time.Millisecond
	cfg.LeaseDuration = 100 * time.Millisecond
	pool, err := publication.NewRelayPool(cfg, store, pub)
	if err != nil {
		t.Fatal(err)
	}
	err = pool.ProcessClaim(context.Background(), mustClaim(t))
	if !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("err = %v, want ErrStaleLease", err)
	}
	if len(store.commits) != 0 || len(store.failures) != 0 {
		t.Fatalf("lost lease must not write T7 or T8; commits=%d failures=%d", len(store.commits), len(store.failures))
	}
}

func TestRelayPoolAmbiguousT7ReconciliationNeverAppliesStaleT8(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recStatus application.PublicationReconcileStatus
		wantErr   error
	}{
		{"confirmed_same_receipt", application.PublicationReconcileConfirmedSameReceipt, nil},
		{"committed_by_other_receipt", application.PublicationReconcileCommittedByOtherReceipt, nil},
		{"unresolved", application.PublicationReconcileUnresolved, application.ErrAmbiguousCommit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakePubStore{
				commitFn: func(_ context.Context, _ application.PublicationReceiptCommit) (application.PublicationReceiptCommitResult, error) {
					return application.PublicationReceiptCommitResult{}, application.ErrAmbiguousCommit
				},
				reconcileFn: func(_ context.Context, _ domain.JobID, _ domain.EventID, exp application.PublishReceipt) (application.PublicationReceiptReconciliation, error) {
					return application.PublicationReceiptReconciliation{Status: tc.recStatus, Receipt: exp}, nil
				},
			}
			pub := &fakePublisher{}
			pool, err := publication.NewRelayPool(baseRelayCfg(), store, pub)
			if err != nil {
				t.Fatal(err)
			}
			err = pool.ProcessClaim(context.Background(), mustClaim(t))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if store.reconciles != 1 {
				t.Fatalf("reconciles = %d, want 1", store.reconciles)
			}
			if pub.calls.Load() != 1 {
				t.Fatalf("must not resend on ambiguous T7; publish calls = %d", pub.calls.Load())
			}
			if len(store.failures) != 0 {
				t.Fatalf("must NEVER apply stale T8 after ambiguous T7; failures = %+v", store.failures)
			}
		})
	}
}

func TestRelayPoolCooperativeShutdownDoesNotMarkPermanentFailure(t *testing.T) {
	store := &fakePubStore{}
	started := make(chan struct{})
	pub := &fakePublisher{
		publishFn: func(ctx context.Context, _ application.PublicationRecord) (application.PublishReceipt, error) {
			close(started)
			<-ctx.Done()
			return application.PublishReceipt{}, &application.PublishError{
				Class:   application.PublishFailureAmbiguous,
				Code:    "KAFKA_DELIVERY_CANCELED",
				Message: "canceled",
				Cause:   ctx.Err(),
			}
		},
	}
	pool, err := publication.NewRelayPool(baseRelayCfg(), store, pub)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- pool.ProcessClaim(ctx, mustClaim(t))
	}()
	<-started
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if len(store.failures) != 0 {
		t.Fatalf("cooperative shutdown must not write T8; failures = %+v", store.failures)
	}
}

func TestRelayPoolRespectsFixedSlotBoundAndCleanlyJoins(t *testing.T) {
	c1 := mustClaim(t)
	c2 := mustClaim(t)
	c3 := mustClaim(t)
	store := &fakePubStore{
		claimsQueue: [][]application.PublicationClaim{{c1, c2}, {c3}},
	}
	var inFlight, maxInFlight atomic.Int32
	gate := make(chan struct{})
	twoRunning := make(chan struct{})
	var once sync.Once
	pub := &fakePublisher{
		publishFn: func(_ context.Context, rec application.PublicationRecord) (application.PublishReceipt, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			if cur == 2 {
				once.Do(func() { close(twoRunning) })
			}
			<-gate
			inFlight.Add(-1)
			return application.PublishReceipt{Topic: rec.Topic(), Partition: 0, Offset: 1, AckedAt: time.Now().UTC()}, nil
		},
	}
	cfg := baseRelayCfg()
	cfg.RelaySlots = 2
	cfg.ClaimBatchSize = 2
	pool, err := publication.NewRelayPool(cfg, store, pub)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- pool.Run(ctx)
	}()

	<-twoRunning
	// While 2 slots are occupied, c3 cannot start; release gate and stop.
	close(gate)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if pub.calls.Load() == 3 && store.commitCount() == 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if maxInFlight.Load() > 2 {
		t.Fatalf("max in-flight = %d, exceeded RelaySlots=2", maxInFlight.Load())
	}
	if inFlight.Load() != 0 {
		t.Fatalf("inFlight = %d after Run returned, want 0", inFlight.Load())
	}
}

type fakeJobRecordStore struct {
	snap  application.JobSnapshot
	owner application.ResourceOwnership
}

func (f *fakeJobRecordStore) GetJobWithOwner(_ context.Context, _ domain.JobID) (application.JobSnapshot, application.ResourceOwnership, error) {
	return f.snap, f.owner, nil
}

type fakePipelineStore struct {
	snap application.PipelineRevisionSnapshot
}

func (f *fakePipelineStore) PutRevision(_ context.Context, _ application.PipelineRevisionSnapshot) error {
	return nil
}
func (f *fakePipelineStore) SetActivation(_ context.Context, _ application.PipelineActivation) error {
	return nil
}
func (f *fakePipelineStore) GetActivePipeline(_ context.Context, _ domain.PipelineID) (application.PipelineRevisionSnapshot, bool, error) {
	return f.snap, true, nil
}
func (f *fakePipelineStore) GetRevision(_ context.Context, _ domain.PipelineID, _ domain.PipelineRevision) (application.PipelineRevisionSnapshot, error) {
	return f.snap, nil
}

func TestPublicationRequeueServiceAuthorization(t *testing.T) {
	pipeID, _ := domain.ParsePipelineID("pipe-a")
	rev, _ := domain.ParsePipelineRevision("v1")
	jobID, _ := domain.ParseJobID("job_0123456789abcdef0123456789abcdef")

	ownerP, err := application.NewPrincipal("https://issuer.test", "alice", []string{"submitter"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	opP, err := application.NewPrincipal("https://issuer.test", "ops", []string{"operator"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	authz, err := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
		"submitter":   {Capabilities: []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob}, AllowedPipelines: []domain.PipelineID{pipeID}},
		"blind-retry": {Capabilities: []application.Capability{application.CapRetryPublication}, AllowAllPipelines: true},
		"operator":    {Capabilities: []application.Capability{application.CapReadAllJobs, application.CapRetryPublication}, AllowAllPipelines: true},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	pubStore := &fakePubStore{}
	svc, err := publication.NewRequeueService(
		authz,
		&fakeJobRecordStore{
			snap:  application.JobSnapshot{JobID: jobID, Pipeline: pipeID, Revision: rev, Status: domain.JobStatePublishFailed},
			owner: application.ResourceOwnership{Owner: ownerP.Key(), Pipeline: pipeID},
		},
		&fakePipelineStore{
			snap: application.PipelineRevisionSnapshot{Pipeline: pipeID, Revision: rev, PublicationDeadline: 10 * time.Minute},
		},
		pubStore,
		100,
	)
	if err != nil {
		t.Fatal(err)
	}

	// Non-operator submitter must be denied before hitting PublicationStore.
	if _, err := svc.RequeuePublication(context.Background(), ownerP, jobID, "retry"); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("submitter requeue err = %v, want ErrForbidden", err)
	}
	// Cross-principal operator without CapReadAllJobs gets non-disclosing ErrNotFound.
	blindP, err := application.NewPrincipal("https://issuer.test", "blind", []string{"blind-retry"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RequeuePublication(context.Background(), blindP, jobID, "retry"); !errors.Is(err, application.ErrNotFound) {
		t.Fatalf("blind operator requeue err = %v, want ErrNotFound", err)
	}
	if pubStore.requeueCalls != 0 {
		t.Fatalf("unauthorized requeue hit PublicationStore")
	}

	// Authorized operator succeeds.
	snap, err := svc.RequeuePublication(context.Background(), opP, jobID, "kafka recovered")
	if err != nil {
		t.Fatalf("operator requeue failed: %v", err)
	}
	if snap.Status != domain.JobStatePublishRetrying || pubStore.requeueCalls != 1 {
		t.Fatalf("unexpected operator requeue result: snap=%+v calls=%d", snap, pubStore.requeueCalls)
	}
}

func TestF03RelayPoolRunWithDrainSeparatesStopClaimFromActiveWork(t *testing.T) {
	c1 := mustClaim(t)
	c2 := mustClaim(t)
	store := &fakePubStore{
		claimsQueue: [][]application.PublicationClaim{{c1}, {c2}},
	}
	pubStarted := make(chan struct{})
	releasePub := make(chan struct{})
	pub := &fakePublisher{
		publishFn: func(ctx context.Context, rec application.PublicationRecord) (application.PublishReceipt, error) {
			close(pubStarted)
			select {
			case <-releasePub:
				return application.PublishReceipt{
					Topic:     rec.Topic(),
					Partition: 0,
					Offset:    77,
					AckedAt:   time.Now().UTC(),
				}, nil
			case <-ctx.Done():
				return application.PublishReceipt{}, ctx.Err()
			}
		},
	}

	pool, err := publication.NewRelayPool(baseRelayCfg(), store, pub)
	if err != nil {
		t.Fatal(err)
	}

	claimCtx, stopClaims := context.WithCancel(context.Background())
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()

	done := make(chan error, 1)
	go func() {
		done <- pool.RunWithDrain(claimCtx, workCtx)
	}()

	// Wait for c1 to enter Publish, then engage stop-claim barrier ONLY (workCtx stays alive!).
	<-pubStarted
	stopClaims()
	// Give poll loop time to prove c2 is NOT claimed after stopClaims().
	time.Sleep(50 * time.Millisecond)
	if pub.calls.Load() != 1 {
		t.Fatalf("stop-claim barrier violated: publish calls = %d, want 1", pub.calls.Load())
	}

	// Release active c1 publication: it MUST finish cleanly AND commit T7 while draining!
	close(releasePub)
	if err := <-done; err != nil {
		t.Fatalf("RunWithDrain failed: %v", err)
	}
	if pub.calls.Load() != 1 || store.commitCount() != 1 {
		t.Fatalf("expected c1 drained & committed without claiming c2: calls=%d commits=%d", pub.calls.Load(), store.commitCount())
	}
}

func TestF13RelayPoolDispatchesCommittedClaimsWhenIsolationFails(t *testing.T) {
	isoErr := errors.New("corrupt sibling isolation rolled back")

	t.Run("process_once_processes_healthy_claim_and_returns_isolation_error", func(t *testing.T) {
		c1 := mustClaim(t)
		store := &fakePubStore{
			claimsQueue: [][]application.PublicationClaim{{c1}},
			claimErr:    isoErr,
		}
		pub := &fakePublisher{}
		pool, err := publication.NewRelayPool(baseRelayCfg(), store, pub)
		if err != nil {
			t.Fatal(err)
		}
		n, err := pool.ProcessOnce(context.Background())
		if n != 1 || !errors.Is(err, isoErr) {
			t.Fatalf("ProcessOnce = (%d, %v), want (1, %v)", n, err, isoErr)
		}
		if pub.calls.Load() != 1 || store.commitCount() != 1 {
			t.Fatalf("committed healthy claim was dropped: calls=%d commits=%d", pub.calls.Load(), store.commitCount())
		}
	})

	t.Run("run_with_drain_dispatches_healthy_claim_and_reports_bounded_sanitized_error", func(t *testing.T) {
		c1 := mustClaim(t)
		longMultilineErr := errors.Join(
			errors.New("corrupt sibling isolation ambiguous\nline2\r\t"+string(make([]byte, 400))),
			application.ErrAmbiguousCommit,
		)
		store := &fakePubStore{
			claimsQueue: [][]application.PublicationClaim{{c1}},
			claimErr:    longMultilineErr,
		}
		published := make(chan struct{})
		pub := &fakePublisher{
			publishFn: func(_ context.Context, rec application.PublicationRecord) (application.PublishReceipt, error) {
				close(published)
				return application.PublishReceipt{Topic: rec.Topic(), Partition: 0, Offset: 1, AckedAt: time.Now().UTC()}, nil
			},
		}

		var (
			repMu   sync.Mutex
			reports []struct {
				err       error
				committed int
			}
			firstReported = make(chan struct{}, 1)
		)
		cfg := baseRelayCfg()
		cfg.PollInterval = 15 * time.Millisecond
		// Large interval proves repeated poll errors are bounded/suppressed to 1 report during the run.
		cfg.ClaimErrorReportInterval = 10 * time.Second
		cfg.OnClaimError = func(err error, committedClaims int) {
			repMu.Lock()
			reports = append(reports, struct {
				err       error
				committed int
			}{err: err, committed: committedClaims})
			repMu.Unlock()
			select {
			case firstReported <- struct{}{}:
			default:
			}
		}

		pool, err := publication.NewRelayPool(cfg, store, pub)
		if err != nil {
			t.Fatal(err)
		}
		claimCtx, stopClaims := context.WithCancel(context.Background())
		workCtx, cancelWork := context.WithCancel(context.Background())
		defer cancelWork()
		done := make(chan error, 1)
		go func() { done <- pool.RunWithDrain(claimCtx, workCtx) }()

		select {
		case <-published:
		case <-time.After(2 * time.Second):
			stopClaims()
			t.Fatal("RunWithDrain dropped committed healthy claim when claimBatch returned isolation error")
		}
		select {
		case <-firstReported:
		case <-time.After(2 * time.Second):
			stopClaims()
			t.Fatal("RunWithDrain did not surface background claim/isolation error via OnClaimError")
		}

		// Let several additional error polls occur to verify bounded rate-limiting (no log storm).
		time.Sleep(80 * time.Millisecond)
		stopClaims()
		if err := <-done; err != nil {
			t.Fatalf("RunWithDrain failed: %v", err)
		}
		if store.commitCount() != 1 {
			t.Fatalf("healthy claim commit count = %d, want 1", store.commitCount())
		}

		repMu.Lock()
		defer repMu.Unlock()
		if len(reports) != 1 {
			t.Fatalf("expected strictly 1 bounded error report within 10s interval, got %d", len(reports))
		}
		rep := reports[0]
		if rep.committed != 1 {
			t.Fatalf("reported committedClaims = %d, want 1", rep.committed)
		}
		if !errors.Is(rep.err, application.ErrAmbiguousCommit) {
			t.Fatalf("reported error lost ErrAmbiguousCommit sentinel: %v", rep.err)
		}
		if msg := rep.err.Error(); len(msg) > 256 || len(msg) == 0 {
			t.Fatalf("reported error length = %d, want 1..256: %q", len(msg), msg)
		}
		for _, ch := range rep.err.Error() {
			if ch < 0x20 || ch == 0x7f {
				t.Fatalf("reported error contains unsanitized control character %q in %q", ch, rep.err.Error())
			}
		}
	})

	t.Run("run_with_drain_resumes_reporting_with_suppressed_count_after_interval", func(t *testing.T) {
		store := &fakePubStore{
			claimErr: fmt.Errorf("isolation rolled back: %w", application.ErrDependencyUnavailable),
		}
		pub := &fakePublisher{}

		var (
			repMu   sync.Mutex
			reports []error
			second  = make(chan struct{}, 1)
		)
		cfg := baseRelayCfg()
		cfg.PollInterval = 12 * time.Millisecond
		cfg.ClaimErrorReportInterval = 40 * time.Millisecond
		cfg.OnClaimError = func(err error, _ int) {
			repMu.Lock()
			reports = append(reports, err)
			n := len(reports)
			repMu.Unlock()
			if n >= 2 {
				select {
				case second <- struct{}{}:
				default:
				}
			}
		}
		pool, err := publication.NewRelayPool(cfg, store, pub)
		if err != nil {
			t.Fatal(err)
		}
		claimCtx, stopClaims := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- pool.RunWithDrain(claimCtx, claimCtx) }()

		select {
		case <-second:
		case <-time.After(2 * time.Second):
			stopClaims()
			t.Fatal("expected second bounded error report after ClaimErrorReportInterval elapsed")
		}
		stopClaims()
		if err := <-done; err != nil {
			t.Fatalf("RunWithDrain failed: %v", err)
		}
		repMu.Lock()
		defer repMu.Unlock()
		if len(reports) < 2 {
			t.Fatalf("reports = %d, want >= 2", len(reports))
		}
		if !errors.Is(reports[1], application.ErrDependencyUnavailable) {
			t.Fatalf("second report lost ErrDependencyUnavailable: %v", reports[1])
		}
		if len(reports[1].Error()) > 256 {
			t.Fatalf("second report exceeded 256 bytes: %d", len(reports[1].Error()))
		}
	})
}

type recordingRelayMetrics struct {
	mu          sync.Mutex
	pubDurs     map[string]int
	e2eDurs     []time.Duration
	transitions map[string]int
	retries     map[string]int
	leaseLost   map[string]int
	activeDelta int
}

func newRecordingRelayMetrics() *recordingRelayMetrics {
	return &recordingRelayMetrics{
		pubDurs:     make(map[string]int),
		transitions: make(map[string]int),
		retries:     make(map[string]int),
		leaseLost:   make(map[string]int),
	}
}

func (m *recordingRelayMetrics) ObserveHTTPRequest(string, string, int, time.Duration)   {}
func (m *recordingRelayMetrics) IncJobAccepted(string)                                   {}
func (m *recordingRelayMetrics) ObserveProcessingDuration(string, string, time.Duration) {}
func (m *recordingRelayMetrics) IncJobStateTransition(phase, outcome string) {
	m.mu.Lock()
	m.transitions[phase+":"+outcome]++
	m.mu.Unlock()
}
func (m *recordingRelayMetrics) ObservePublicationDuration(outcome string, _ time.Duration) {
	m.mu.Lock()
	m.pubDurs[outcome]++
	m.mu.Unlock()
}
func (m *recordingRelayMetrics) ObserveJobEndToEndDuration(_ string, _ string, dur time.Duration) {
	m.mu.Lock()
	m.e2eDurs = append(m.e2eDurs, dur)
	m.mu.Unlock()
}
func (m *recordingRelayMetrics) AddActiveWorkers(int) {}
func (m *recordingRelayMetrics) AddActivePublishers(delta int) {
	m.mu.Lock()
	m.activeDelta += delta
	m.mu.Unlock()
}
func (m *recordingRelayMetrics) IncRetry(phase, reason string) {
	m.mu.Lock()
	m.retries[phase+":"+reason]++
	m.mu.Unlock()
}
func (m *recordingRelayMetrics) IncLeaseLost(phase, reason string) {
	m.mu.Lock()
	m.leaseLost[phase+":"+reason]++
	m.mu.Unlock()
}
func (m *recordingRelayMetrics) SetDependencyUp(string, bool, time.Time)              {}
func (m *recordingRelayMetrics) SetBacklogSnapshot(application.BacklogSnapshot, bool) {}

type fakeReapPubStore struct {
	fakePubStore
	reapOnce atomic.Bool
	reapRes  application.PublicationReapResult
}

func (s *fakeReapPubStore) ReapExpiredAndExhaustedPublications(context.Context, int) (application.PublicationReapResult, error) {
	if s.reapOnce.CompareAndSwap(false, true) {
		return s.reapRes, nil
	}
	return application.PublicationReapResult{}, nil
}

func TestF02ClaimErrorNeverLeaksSecretsAndF04RelayMetricsSemantics(t *testing.T) {
	// F02: Secret injected into claim error is NEVER echoed by OnClaimError; only allowlisted code + sentinel survive.
	t.Run("f02_secret_injected_in_claim_error_never_leaked", func(t *testing.T) {
		const secret = "PG_PASSWORD_SENTINEL_XYZ987654"
		store := &fakePubStore{
			claimErr: fmt.Errorf("connect postgres://ew_runtime:%s@db:5432/prod: %w", secret, application.ErrDependencyUnavailable),
		}
		var (
			gotErr error
			gotCh  = make(chan struct{}, 1)
		)
		cfg := baseRelayCfg()
		cfg.PollInterval = 15 * time.Millisecond
		cfg.OnClaimError = func(err error, _ int) {
			if gotErr == nil {
				gotErr = err
				select {
				case gotCh <- struct{}{}:
				default:
				}
			}
		}
		pool, err := publication.NewRelayPool(cfg, store, &fakePublisher{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- pool.RunWithDrain(ctx, ctx) }()
		<-gotCh
		cancel()
		<-done

		if !errors.Is(gotErr, application.ErrDependencyUnavailable) {
			t.Fatalf("sentinel lost: %v", gotErr)
		}
		if code := publication.ClassifyClaimErrorCode(gotErr); code != "DEPENDENCY_UNAVAILABLE" {
			t.Fatalf("ClassifyClaimErrorCode = %q, want DEPENDENCY_UNAVAILABLE", code)
		}
		if strings.Contains(gotErr.Error(), secret) || strings.Contains(gotErr.Error(), "postgres://") {
			t.Fatalf("F02 secret leaked in sanitized claim error: %q", gotErr.Error())
		}
	})

	// F04-A: Direct T7 success MUST compute end-to-end latency using durable T7 CompletedAt
	// (job_history COMPLETED.at transition-time proxy), NOT the broker receipt.AckedAt timestamp!
	t.Run("f04a_direct_t7_uses_durable_completed_at_distinct_from_broker_ack_at", func(t *testing.T) {
		m := newRecordingRelayMetrics()
		c := mustClaim(t)
		c.Pipeline, _ = domain.ParsePipelineID("default-transform")
		c.JobCreatedAt = time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
		brokerAckAt := c.JobCreatedAt.Add(2 * time.Second)
		durableCompletedAt := c.JobCreatedAt.Add(7 * time.Second)

		store := &fakePubStore{
			commitFn: func(context.Context, application.PublicationReceiptCommit) (application.PublicationReceiptCommitResult, error) {
				return application.PublicationReceiptCommitResult{CompletedAt: durableCompletedAt}, nil
			},
		}
		pub := &fakePublisher{
			publishFn: func(_ context.Context, rec application.PublicationRecord) (application.PublishReceipt, error) {
				return application.PublishReceipt{
					Topic:     rec.Topic(),
					Partition: 0,
					Offset:    42,
					AckedAt:   brokerAckAt,
				}, nil
			},
		}
		cfg := baseRelayCfg()
		cfg.Metrics = m
		pool, err := publication.NewRelayPool(cfg, store, pub)
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.ProcessClaim(context.Background(), c); err != nil {
			t.Fatalf("ProcessClaim direct T7: %v", err)
		}
		if m.transitions["publication:completed"] != 1 || len(m.e2eDurs) != 1 || m.e2eDurs[0] != 7*time.Second {
			t.Fatalf("F04-A direct T7 e2e = %v (trans=%v), want 7s (durable CompletedAt, NOT 2s broker AckedAt)", m.e2eDurs, m.transitions)
		}
	})

	// F04: T7 reconciled by OTHER valid receipt MUST NOT use current attempt's AckedAt or emit duplicate "completed".
	t.Run("f04_t7_committed_by_other_receipt_does_not_double_count_or_use_wrong_timestamp", func(t *testing.T) {
		m := newRecordingRelayMetrics()
		c := mustClaim(t)
		c.Pipeline, _ = domain.ParsePipelineID("default-transform")
		c.JobCreatedAt = time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
		otherReceiptTime := c.JobCreatedAt.Add(2 * time.Second)
		otherCompletedAt := c.JobCreatedAt.Add(6 * time.Second)

		store := &fakePubStore{
			commitFn: func(context.Context, application.PublicationReceiptCommit) (application.PublicationReceiptCommitResult, error) {
				return application.PublicationReceiptCommitResult{}, application.ErrAmbiguousCommit
			},
			reconcileFn: func(context.Context, domain.JobID, domain.EventID, application.PublishReceipt) (application.PublicationReceiptReconciliation, error) {
				return application.PublicationReceiptReconciliation{
					Status: application.PublicationReconcileCommittedByOtherReceipt,
					Receipt: application.PublishReceipt{
						Topic:     c.Record.Topic(),
						Partition: 0,
						Offset:    1,
						AckedAt:   otherReceiptTime,
					},
					CompletedAt: otherCompletedAt,
				}, nil
			},
		}
		cfg := baseRelayCfg()
		cfg.Metrics = m
		pool, err := publication.NewRelayPool(cfg, store, &fakePublisher{})
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.ProcessClaim(context.Background(), c); err != nil {
			t.Fatalf("ProcessClaim other-receipt: %v", err)
		}
		if m.transitions["publication:completed"] != 0 || len(m.e2eDurs) != 0 {
			t.Fatalf("F04 other-receipt must NOT double-count completed or e2e: trans=%v e2e=%v", m.transitions, m.e2eDurs)
		}
		if m.pubDurs["stale_lease"] != 1 || m.leaseLost["publication:stale_fence"] != 1 || m.activeDelta != 0 {
			t.Fatalf("F04 other-receipt metrics mismatch: pubDurs=%v leaseLost=%v activeDelta=%d", m.pubDurs, m.leaseLost, m.activeDelta)
		}
	})

	// F04-A: T7 reconciled SAME receipt uses authoritative persisted CompletedAt (NOT broker AckedAt).
	t.Run("f04_t7_confirmed_same_receipt_uses_authoritative_db_timestamp", func(t *testing.T) {
		m := newRecordingRelayMetrics()
		c := mustClaim(t)
		c.Pipeline, _ = domain.ParsePipelineID("default-transform")
		c.JobCreatedAt = time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
		brokerAckAt := c.JobCreatedAt.Add(3 * time.Second)
		durableCompletedAt := c.JobCreatedAt.Add(9 * time.Second)

		store := &fakePubStore{
			commitFn: func(context.Context, application.PublicationReceiptCommit) (application.PublicationReceiptCommitResult, error) {
				return application.PublicationReceiptCommitResult{}, application.ErrAmbiguousCommit
			},
			reconcileFn: func(context.Context, domain.JobID, domain.EventID, application.PublishReceipt) (application.PublicationReceiptReconciliation, error) {
				return application.PublicationReceiptReconciliation{
					Status: application.PublicationReconcileConfirmedSameReceipt,
					Receipt: application.PublishReceipt{
						Topic:     c.Record.Topic(),
						Partition: 0,
						Offset:    5,
						AckedAt:   brokerAckAt,
					},
					CompletedAt: durableCompletedAt,
				}, nil
			},
		}
		cfg := baseRelayCfg()
		cfg.Metrics = m
		pool, _ := publication.NewRelayPool(cfg, store, &fakePublisher{})
		if err := pool.ProcessClaim(context.Background(), c); err != nil {
			t.Fatalf("ProcessClaim same-receipt: %v", err)
		}
		if m.transitions["publication:completed"] != 1 || len(m.e2eDurs) != 1 || m.e2eDurs[0] != 9*time.Second {
			t.Fatalf("F04-A same-receipt e2e = %v (trans=%v), want 9s (durable CompletedAt, NOT 3s broker AckedAt)", m.e2eDurs, m.transitions)
		}
	})

	// F04: Unresolved T7 emits ambiguous duration ONLY (never completed or e2e).
	t.Run("f04_t7_unresolved_emits_ambiguous_only", func(t *testing.T) {
		m := newRecordingRelayMetrics()
		c := mustClaim(t)
		store := &fakePubStore{
			commitFn: func(context.Context, application.PublicationReceiptCommit) (application.PublicationReceiptCommitResult, error) {
				return application.PublicationReceiptCommitResult{}, application.ErrAmbiguousCommit
			},
			reconcileFn: func(context.Context, domain.JobID, domain.EventID, application.PublishReceipt) (application.PublicationReceiptReconciliation, error) {
				return application.PublicationReceiptReconciliation{Status: application.PublicationReconcileUnresolved}, nil
			},
		}
		cfg := baseRelayCfg()
		cfg.Metrics = m
		pool, _ := publication.NewRelayPool(cfg, store, &fakePublisher{})
		if err := pool.ProcessClaim(context.Background(), c); !errors.Is(err, application.ErrAmbiguousCommit) {
			t.Fatalf("ProcessClaim unresolved = %v, want ErrAmbiguousCommit", err)
		}
		if m.pubDurs["ambiguous"] != 1 || m.transitions["publication:completed"] != 0 || len(m.e2eDurs) != 0 {
			t.Fatalf("F04 unresolved metrics mismatch: pubDurs=%v trans=%v e2e=%v", m.pubDurs, m.transitions, m.e2eDurs)
		}
	})

	// F04: Broker failures (ambiguous timeout -> retryable, permanent -> terminal) and reaper outcomes.
	t.Run("f04_broker_failures_and_reaper_metrics", func(t *testing.T) {
		m := newRecordingRelayMetrics()
		c := mustClaim(t)
		store := &fakeReapPubStore{
			reapRes: application.PublicationReapResult{RecoveredExpiredCount: 1, FailedExpiredCount: 2, FailedPreClaimCount: 1},
		}
		cfg := baseRelayCfg()
		cfg.Metrics = m
		cfg.ReapInterval = 15 * time.Millisecond
		cfg.ReapBatchSize = 5

		// Ambiguous broker timeout -> ambiguous duration + retryable transition + broker_timeout retry.
		poolAmb, _ := publication.NewRelayPool(cfg, store, &fakePublisher{
			publishFn: func(context.Context, application.PublicationRecord) (application.PublishReceipt, error) {
				return application.PublishReceipt{}, &application.PublishError{
					Class: application.PublishFailureAmbiguous, Code: "KAFKA_DELIVERY_TIMEOUT", Message: "timeout",
				}
			},
		})
		if err := poolAmb.ProcessClaim(context.Background(), c); err != nil {
			t.Fatalf("ambiguous failure ProcessClaim: %v", err)
		}
		if m.pubDurs["ambiguous"] != 1 || m.transitions["publication:retryable_failure"] != 1 || m.retries["publication:broker_timeout"] != 1 {
			t.Fatalf("ambiguous failure metrics mismatch: pubDurs=%v trans=%v retries=%v", m.pubDurs, m.transitions, m.retries)
		}

		// Permanent broker ACL failure -> permanent_failure duration + transition, ZERO extra retries.
		poolPerm, _ := publication.NewRelayPool(cfg, store, &fakePublisher{
			publishFn: func(context.Context, application.PublicationRecord) (application.PublishReceipt, error) {
				return application.PublishReceipt{}, &application.PublishError{
					Class: application.PublishFailurePermanent, Code: "KAFKA_ACL_DENIED", Message: "denied",
				}
			},
		})
		if err := poolPerm.ProcessClaim(context.Background(), c); err != nil {
			t.Fatalf("permanent failure ProcessClaim: %v", err)
		}
		if m.pubDurs["permanent_failure"] != 1 || m.transitions["publication:permanent_failure"] != 1 || m.retries["publication:broker_timeout"] != 1 {
			t.Fatalf("permanent failure metrics mismatch: pubDurs=%v trans=%v retries=%v", m.pubDurs, m.transitions, m.retries)
		}

		// Publication reaper metrics via RunWithDrain.
		runCtx, stopRun := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer stopRun()
		_ = poolPerm.RunWithDrain(runCtx, runCtx)
		if m.transitions["reaper:reaped_recovered"] != 1 || m.transitions["reaper:reaped_failed"] != 3 ||
			m.retries["reaper:reaper_recovery"] != 1 || m.leaseLost["reaper:lease_expired"] != 3 {
			t.Fatalf("publication reaper metrics mismatch: trans=%v retries=%v leaseLost=%v", m.transitions, m.retries, m.leaseLost)
		}
	})
}
