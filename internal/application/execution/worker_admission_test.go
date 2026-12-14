package execution_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

type stubPipelineStore struct {
	mu      sync.Mutex
	snap    application.PipelineRevisionSnapshot
	enabled bool
	onGet   func()
}

func (s *stubPipelineStore) PutRevision(context.Context, application.PipelineRevisionSnapshot) error {
	return nil
}
func (s *stubPipelineStore) SetActivation(context.Context, application.PipelineActivation) error {
	return nil
}
func (s *stubPipelineStore) GetRevision(context.Context, domain.PipelineID, domain.PipelineRevision) (application.PipelineRevisionSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snap, nil
}
func (s *stubPipelineStore) GetActivePipeline(context.Context, domain.PipelineID) (application.PipelineRevisionSnapshot, bool, error) {
	s.mu.Lock()
	fn := s.onGet
	snap := s.snap
	en := s.enabled
	s.mu.Unlock()
	if fn != nil {
		fn()
	}
	return snap, en, nil
}

type stubSchemaValidator struct {
	err error
}

func (v stubSchemaValidator) ValidatePayload(ctx context.Context, _ string, _ json.RawMessage) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return v.err
}

type stubSchemaCompiler struct {
	validateErr error
	onValidate  func(ctx context.Context) error
}

func (c stubSchemaCompiler) Compile(map[string][]byte) (application.SchemaValidator, error) {
	return funcSchemaValidator{fn: func(ctx context.Context) error {
		if c.onValidate != nil {
			return c.onValidate(ctx)
		}
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		return c.validateErr
	}}, nil
}

type funcSchemaValidator struct {
	fn func(ctx context.Context) error
}

func (f funcSchemaValidator) ValidatePayload(ctx context.Context, _ string, _ json.RawMessage) error {
	return f.fn(ctx)
}

type stubExecStore struct {
	mu              sync.Mutex
	renewFn         func(ctx context.Context) (time.Time, error)
	commitErr       error
	reconcileResult application.ResultCommitReconciliation
	reconcileErr    error
	commitCalls     atomic.Int32
	failCalls       atomic.Int32
	lastFailure     application.ProcessingFailureCommit
	renewDone       atomic.Bool
}

func (s *stubExecStore) ClaimJobs(context.Context, string, int, time.Duration) ([]application.JobClaim, error) {
	return nil, nil
}
func (s *stubExecStore) RenewLease(ctx context.Context, _ domain.JobID, _ string, _ int64, d time.Duration) (time.Time, error) {
	if s.renewFn != nil {
		return s.renewFn(ctx)
	}
	return time.Now().Add(d), nil
}
func (s *stubExecStore) CommitResultAndOutbox(context.Context, application.ResultAndOutboxCommit) error {
	s.commitCalls.Add(1)
	return s.commitErr
}
func (s *stubExecStore) ReconcileResultCommit(context.Context, domain.JobID, domain.EventID, json.RawMessage) (application.ResultCommitReconciliation, error) {
	return s.reconcileResult, s.reconcileErr
}
func (s *stubExecStore) RecordProcessingFailure(_ context.Context, fail application.ProcessingFailureCommit) (application.ProcessingFailureResult, error) {
	s.failCalls.Add(1)
	s.mu.Lock()
	s.lastFailure = fail
	s.mu.Unlock()
	return application.ProcessingFailureResult{Terminal: !fail.Retryable, NewState: domain.JobStateProcessRetrying}, nil
}
func (s *stubExecStore) ReapExpiredAndExhausted(context.Context, int) (application.ReapResult, error) {
	return application.ReapResult{}, nil
}
func (s *stubExecStore) RequeueProcessing(context.Context, application.ProcessingRequeueRequest) (application.JobSnapshot, error) {
	return application.JobSnapshot{}, nil
}

type funcProcessor struct {
	fn func(ctx context.Context, in application.ProcessInput) (application.ProcessResult, error)
}

func (f funcProcessor) Process(ctx context.Context, in application.ProcessInput) (application.ProcessResult, error) {
	return f.fn(ctx, in)
}

func testWorkerFixture(t *testing.T, proc application.Processor, store *stubExecStore, schemas application.SchemaCompiler, attemptTimeout, renewInterval time.Duration) (*execution.WorkerPool, application.JobClaim) {
	t.Helper()
	pipe, _ := domain.ParsePipelineID("default-transform")
	rev, _ := domain.ParsePipelineRevision("1")
	procID, _ := domain.ParseProcessorID("testproc")
	procVer, _ := domain.ParseProcessorVersion("1.0.0")
	procKey, _ := domain.NewProcessorKey(procID, procVer)
	snap, err := (application.PipelineRevisionSnapshot{
		Pipeline:               pipe,
		Revision:               rev,
		Processor:              procKey,
		InputSchemaID:          "in",
		InputSchemaBytes:       []byte(`{"type":"object"}`),
		OutputSchemaID:         "out",
		OutputSchemaBytes:      []byte(`{"type":"object"}`),
		EventType:              "data.processed",
		EventSchemaVersion:     "1.0",
		EventSource:            "event-works",
		Topic:                  "eventworks.data.processed",
		KeyField:               "entity_id",
		MaxProcessingAttempts:  3,
		ProcessingDeadline:     120 * time.Second,
		MaxPublicationAttempts: 3,
		PublicationDeadline:    120 * time.Second,
		MaxResultBytes:         131072,
		MaxEventValueBytes:     262144,
	}).Finalize()
	if err != nil {
		t.Fatalf("Finalize snapshot: %v", err)
	}
	reg, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: procKey, Processor: proc},
	})
	if err != nil {
		t.Fatalf("NewProcessorRegistry: %v", err)
	}
	pool, err := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner:     "w-unit",
		WorkerSlots:     1,
		ClaimBatchSize:  1,
		PollInterval:    20 * time.Millisecond,
		AttemptTimeout:  attemptTimeout,
		LeaseDuration:   3 * renewInterval,
		RenewalInterval: renewInterval,
		RetryBaseDelay:  10 * time.Millisecond,
		RetryMaxDelay:   50 * time.Millisecond,
		MaxLogicalBytes: 512 << 20,
		EventIDGenerator: func() (domain.EventID, error) {
			return domain.ParseEventID("evt-fixed-001")
		},
		RandUnit: func() float64 { return 0 },
	}, store, &stubPipelineStore{snap: snap, enabled: true}, reg, schemas)
	if err != nil {
		t.Fatalf("NewWorkerPool: %v", err)
	}
	now := time.Now().UTC()
	ownerKey, _ := application.NewPrincipalKey("https://idp.test", "alice")
	jobID, _ := domain.ParseJobID("job-unit-01")
	corrID, _ := application.ParseCorrelationID("corr-unit-01")
	claim := application.JobClaim{
		JobID:              jobID,
		Owner:              ownerKey,
		Pipeline:           pipe,
		Revision:           rev,
		Payload:            json.RawMessage(`{"entity_id":"e1","value":1}`),
		CorrelationID:      corrID,
		AttemptTotal:       1,
		Generation:         1,
		GenerationAttempt:  1,
		MaxAttempts:        3,
		LeaseOwner:         "w-unit",
		LeaseFence:         1,
		LeaseUntil:         now.Add(30 * time.Second),
		ProcessingDeadline: now.Add(60 * time.Second),
		DBNow:              now,
	}
	return pool, claim
}

func TestWorkerF01TimeoutCancellationLeaseLossAndF06Reconciliation(t *testing.T) {
	// F01-1: Processor returns success AFTER AttemptTimeout has already elapsed ->
	// T4 MUST NOT be called; T5 records retryable ATTEMPT_TIMEOUT!
	t.Run("f01_processor_returns_after_attempt_timeout_no_t4", func(t *testing.T) {
		store := &stubExecStore{}
		proc := funcProcessor{fn: func(ctx context.Context, _ application.ProcessInput) (application.ProcessResult, error) {
			<-ctx.Done()
			// Ignore cancellation and return a "successful" result after timeout!
			return application.NewProcessResult(json.RawMessage(`{"entity_id":"e1","processed_value":1}`), nil)
		}}
		pool, claim := testWorkerFixture(t, proc, store, stubSchemaCompiler{}, 60*time.Millisecond, 25*time.Millisecond)
		_ = pool.ProcessClaim(context.Background(), claim)
		if store.commitCalls.Load() != 0 {
			t.Fatalf("T4 was called %d times after attempt timeout, want 0", store.commitCalls.Load())
		}
		if store.failCalls.Load() != 1 || store.lastFailure.FailureCode != "ATTEMPT_TIMEOUT" || !store.lastFailure.Retryable {
			t.Fatalf("expected retryable ATTEMPT_TIMEOUT T5 failure, got calls=%d fail=%+v", store.failCalls.Load(), store.lastFailure)
		}
	})

	// F01-2: Cooperative parent cancellation during output validation ->
	// MUST NOT classify as permanent failure (0 T5 calls, 0 T4 calls)!
	t.Run("f01_cooperative_cancel_during_output_validation_no_permanent_failure", func(t *testing.T) {
		parentCtx, cancel := context.WithCancel(context.Background())
		store := &stubExecStore{}
		proc := funcProcessor{fn: func(context.Context, application.ProcessInput) (application.ProcessResult, error) {
			return application.NewProcessResult(json.RawMessage(`{"entity_id":"e1","processed_value":1}`), nil)
		}}
		schemas := stubSchemaCompiler{onValidate: func(ctx context.Context) error {
			cancel()
			return context.Canceled
		}}
		pool, claim := testWorkerFixture(t, proc, store, schemas, 500*time.Millisecond, 50*time.Millisecond)
		err := pool.ProcessClaim(parentCtx, claim)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if store.commitCalls.Load() != 0 || store.failCalls.Load() != 0 {
			t.Fatalf("cooperative shutdown caused T4=%d T5=%d, want 0 and 0", store.commitCalls.Load(), store.failCalls.Load())
		}
	})

	// F01-3: Lease loss during processing -> attemptCtx canceled immediately, 0 T4, 0 T5, renewal goroutine joined!
	t.Run("f01_lease_loss_during_processing_aborts_and_joins_renewal", func(t *testing.T) {
		renewReturned := make(chan struct{})
		store := &stubExecStore{
			renewFn: func(context.Context) (time.Time, error) {
				defer func() {
					select {
					case <-renewReturned:
					default:
						close(renewReturned)
					}
				}()
				return time.Time{}, application.ErrStaleLease
			},
		}
		proc := funcProcessor{fn: func(ctx context.Context, _ application.ProcessInput) (application.ProcessResult, error) {
			<-ctx.Done()
			return application.ProcessResult{}, ctx.Err()
		}}
		pool, claim := testWorkerFixture(t, proc, store, stubSchemaCompiler{}, 2*time.Second, 25*time.Millisecond)
		err := pool.ProcessClaim(context.Background(), claim)
		if !errors.Is(err, application.ErrStaleLease) {
			t.Fatalf("err = %v, want ErrStaleLease", err)
		}
		if store.commitCalls.Load() != 0 || store.failCalls.Load() != 0 {
			t.Fatalf("lease loss caused T4=%d T5=%d, want 0 and 0", store.commitCalls.Load(), store.failCalls.Load())
		}
		select {
		case <-renewReturned:
		default:
			t.Fatal("renewal goroutine did not complete before ProcessClaim returned")
		}
	})

	// F06-1..3: Exact T4 ambiguous commit reconciliation outcomes (never applies stale T5!).
	okProc := funcProcessor{fn: func(context.Context, application.ProcessInput) (application.ProcessResult, error) {
		return application.NewProcessResult(json.RawMessage(`{"entity_id":"e1","processed_value":1}`), nil)
	}}
	for _, tc := range []struct {
		name    string
		rec     application.ResultCommitReconciliation
		wantErr error
	}{
		{"f06_same_attempt_confirmed", application.ResultCommitReconciliation{Status: application.ResultReconcileConfirmedSameAttempt, CommittedEventID: "evt-fixed-001"}, nil},
		{"f06_other_attempt_committed", application.ResultCommitReconciliation{Status: application.ResultReconcileCommittedByOtherAttempt, CommittedEventID: "evt-other-999"}, application.ErrStaleLease},
		{"f06_unresolved_ambiguous", application.ResultCommitReconciliation{Status: application.ResultReconcileUnresolved}, application.ErrAmbiguousCommit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &stubExecStore{
				commitErr:       application.ErrAmbiguousCommit,
				reconcileResult: tc.rec,
			}
			pool, claim := testWorkerFixture(t, okProc, store, stubSchemaCompiler{}, time.Second, 50*time.Millisecond)
			err := pool.ProcessClaim(context.Background(), claim)
			if tc.wantErr == nil && err != nil {
				t.Fatalf("err = %v, want nil", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if store.failCalls.Load() != 0 {
				t.Fatalf("stale T5 called %d times after ambiguous T4, want 0", store.failCalls.Load())
			}
		})
	}
}

type stubAdmissionStore struct {
	mu           sync.Mutex
	records      map[application.IdempotencyScope]application.IdempotencyRecord
	commitErr    error
	reconcileRes application.AdmitJobResult
	reconcileHit bool
}

func (s *stubAdmissionStore) LookupIdempotency(_ context.Context, scope application.IdempotencyScope) (application.IdempotencyRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[scope]
	return r, ok, nil
}
func (s *stubAdmissionStore) CommitAdmission(context.Context, application.AdmitJobRequest) (application.AdmitJobResult, error) {
	return application.AdmitJobResult{}, s.commitErr
}
func (s *stubAdmissionStore) ReconcileAdmission(context.Context, application.IdempotencyScope, application.RequestFingerprint, domain.JobID) (application.AdmitJobResult, bool, error) {
	return s.reconcileRes, s.reconcileHit, nil
}

func TestAdmissionF06AdvancedStateReconcileAndF07ConcurrentReplayDuringValidation(t *testing.T) {
	pipe, _ := domain.ParsePipelineID("default-transform")
	rev, _ := domain.ParsePipelineRevision("1")
	procID, _ := domain.ParseProcessorID("transform")
	procVer, _ := domain.ParseProcessorVersion("1.0.0")
	procKey, _ := domain.NewProcessorKey(procID, procVer)
	snap, _ := (application.PipelineRevisionSnapshot{
		Pipeline:               pipe,
		Revision:               rev,
		Processor:              procKey,
		InputSchemaID:          "in",
		InputSchemaBytes:       []byte(`{"type":"object"}`),
		OutputSchemaID:         "out",
		OutputSchemaBytes:      []byte(`{"type":"object"}`),
		EventType:              "data.processed",
		EventSchemaVersion:     "1.0",
		EventSource:            "event-works",
		Topic:                  "eventworks.data.processed",
		KeyField:               "entity_id",
		MaxProcessingAttempts:  3,
		ProcessingDeadline:     120 * time.Second,
		MaxPublicationAttempts: 3,
		PublicationDeadline:    120 * time.Second,
		MaxResultBytes:         131072,
		MaxEventValueBytes:     262144,
	}).Finalize()

	authz, _ := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
		"submitter": {
			Capabilities:     []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob},
			AllowedPipelines: []domain.PipelineID{pipe},
		},
	}, nil)
	alice, _ := application.NewPrincipal("https://idp.test", "alice", []string{"submitter"}, nil)
	body := []byte(`{"entity_id":"e1","value":1}`)
	fp := application.ComputeBodyFingerprint(body)
	key, _ := application.ParseIdempotencyKey("race-key")
	cmd, _ := application.NewAdmissionCommand(alice, pipe, key, fp, body, nil, "corr-1")
	jobID, _ := domain.ParseJobID("job-adv-01")
	statusURL, _ := application.CanonicalJobStatusURL(jobID)

	// F06: T1 ambiguous commit where job ALREADY advanced to PROCESSING (ProcessingAttempts=1)
	// MUST return AdmissionStatusReplayed (200) with truthful PROCESSING snapshot — NOT Created (202)!
	t.Run("f06_t1_reconcile_job_already_processing_returns_replayed", func(t *testing.T) {
		admitStore := &stubAdmissionStore{
			records:      make(map[application.IdempotencyScope]application.IdempotencyRecord),
			commitErr:    application.ErrAmbiguousCommit,
			reconcileHit: true,
			reconcileRes: application.AdmitJobResult{
				Created: true,
				Record: application.IdempotencyRecord{
					Owner:       alice.Key(),
					Pipeline:    pipe,
					Fingerprint: fp,
					Job: application.JobSnapshot{
						JobID:              jobID,
						Status:             domain.JobStateProcessing,
						StatusURL:          statusURL,
						Pipeline:           pipe,
						Revision:           rev,
						CorrelationID:      "corr-1",
						ProcessingAttempts: 1,
					},
				},
			},
		}
		svc, _ := execution.NewAdmissionService(authz, &stubPipelineStore{snap: snap, enabled: true}, admitStore, stubSchemaCompiler{}, execution.AdmissionLimits{
			MaxActiveJobs: 100, MaxLogicalBytes: 1 << 20,
		})
		out, err := svc.Admit(context.Background(), cmd)
		if err != nil {
			t.Fatalf("Admit reconcile failed: %v", err)
		}
		if out.Status != application.AdmissionStatusReplayed || out.Job.Status != domain.JobStateProcessing {
			t.Fatalf("got (%s, %s), want (REPLAYED, PROCESSING)", out.Status, out.Job.Status)
		}
	})

	// F07: Initial lookup misses -> concurrent request commits same scope -> first request fails
	// current schema validation -> re-checks idempotency and resolves authorized REPLAYED (200)!
	t.Run("f07_concurrent_commit_during_schema_validation_resolves_replay", func(t *testing.T) {
		admitStore := &stubAdmissionStore{
			records: make(map[application.IdempotencyScope]application.IdempotencyRecord),
		}
		schemas := stubSchemaCompiler{onValidate: func(context.Context) error {
			// Simulate concurrent request committing the scoped key right before schema check fails.
			admitStore.mu.Lock()
			admitStore.records[cmd.Scope()] = application.IdempotencyRecord{
				Owner:       alice.Key(),
				Pipeline:    pipe,
				Fingerprint: fp,
				Job: application.JobSnapshot{
					JobID:     jobID,
					Status:    domain.JobStateAccepted,
					StatusURL: statusURL,
					Pipeline:  pipe,
					Revision:  rev,
				},
			}
			admitStore.mu.Unlock()
			return application.ErrSchemaViolation
		}}
		svc, _ := execution.NewAdmissionService(authz, &stubPipelineStore{snap: snap, enabled: true}, admitStore, schemas, execution.AdmissionLimits{
			MaxActiveJobs: 100, MaxLogicalBytes: 1 << 20,
		})
		out, err := svc.Admit(context.Background(), cmd)
		if err != nil || out.Status != application.AdmissionStatusReplayed || out.Job.JobID != jobID {
			t.Fatalf("F07 concurrent replay during schema failure = (%+v, %v), want REPLAYED %s", out, err, jobID)
		}
	})

	// F07: Same race but concurrent record has DIFFERENT body -> returns ErrIdempotencyConflict (409)!
	t.Run("f07_concurrent_commit_during_disabled_pipeline_conflict", func(t *testing.T) {
		admitStore := &stubAdmissionStore{
			records: make(map[application.IdempotencyScope]application.IdempotencyRecord),
		}
		pipeStore := &stubPipelineStore{
			snap:    snap,
			enabled: false,
			onGet: func() {
				admitStore.mu.Lock()
				admitStore.records[cmd.Scope()] = application.IdempotencyRecord{
					Owner:       alice.Key(),
					Pipeline:    pipe,
					Fingerprint: application.ComputeBodyFingerprint([]byte(`{"entity_id":"e1","value":999}`)),
					Job: application.JobSnapshot{
						JobID:     jobID,
						Status:    domain.JobStateAccepted,
						StatusURL: statusURL,
						Pipeline:  pipe,
						Revision:  rev,
					},
				}
				admitStore.mu.Unlock()
			},
		}
		svc, _ := execution.NewAdmissionService(authz, pipeStore, admitStore, stubSchemaCompiler{}, execution.AdmissionLimits{
			MaxActiveJobs: 100, MaxLogicalBytes: 1 << 20,
		})
		if _, err := svc.Admit(context.Background(), cmd); !errors.Is(err, application.ErrIdempotencyConflict) {
			t.Fatalf("F07 concurrent conflict during disabled check err = %v, want ErrIdempotencyConflict", err)
		}
	})
}
