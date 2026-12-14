package postgres_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/authjwt"
	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/httpapi"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
)

// =============================================================================
// F01: Real PostgreSQL Processing Deadline, Lease Capping, Lock-Wait Expiry & Last-Attempt Semantics
// =============================================================================
func TestPostgresF01ProcessingDeadlineAndLastAttempt(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 2, 120*time.Second)
	_ = store.PutRevision(ctx, rev1)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	alice := makePrincipal(t, "alice", "submitter")
	body := []byte(`{"entity_id":"f01","value":1}`)
	fp := application.ComputeBodyFingerprint(body)

	// 1. ClaimJobs and RenewLease MUST cap lease_until <= processing_deadline.
	kCap, _ := application.ParseIdempotencyKey("f01-lease-cap")
	cmdCap, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kCap, fp, body, nil, "")
	outCap, err := admitSvc.Admit(ctx, cmdCap)
	if err != nil {
		t.Fatalf("admit cap job: %v", err)
	}
	// Tighten processing_deadline to +3s while requesting a 30s lease.
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET processing_deadline = clock_timestamp() + interval '3 seconds' WHERE id = $1`, outCap.Job.JobID.String())

	claims, err := store.ClaimJobs(ctx, "w-f01", 1, 30*time.Second)
	if err != nil || len(claims) != 1 {
		t.Fatalf("ClaimJobs = (%d, %v)", len(claims), err)
	}
	c := claims[0]
	if c.LeaseUntil.After(c.ProcessingDeadline) {
		t.Fatalf("ClaimJobs lease_until (%v) exceeded processing_deadline (%v)", c.LeaseUntil, c.ProcessingDeadline)
	}
	renewed, err := store.RenewLease(ctx, c.JobID, c.LeaseOwner, c.LeaseFence, 30*time.Second)
	if err != nil {
		t.Fatalf("RenewLease within deadline failed: %v", err)
	}
	if renewed.After(c.ProcessingDeadline) {
		t.Fatalf("RenewLease lease_until (%v) exceeded processing_deadline (%v)", renewed, c.ProcessingDeadline)
	}

	// 2. Active lease (future lease_until) BUT expired processing_deadline -> T4 REJECTED!
	_, _ = migPool.Exec(ctx, `
		UPDATE eventworks.jobs
		   SET lease_until = clock_timestamp() + interval '60 seconds',
		       processing_deadline = clock_timestamp() - interval '2 seconds'
		 WHERE id = $1`, c.JobID.String())
	evt1, _ := domain.ParseEventID("evt-f01-expired-dl")
	err = store.CommitResultAndOutbox(ctx, application.ResultAndOutboxCommit{
		JobID: c.JobID, LeaseOwner: c.LeaseOwner, LeaseFence: c.LeaseFence,
		Processor: rev1.Processor, ResultBytes: json.RawMessage(`{"entity_id":"f01","processed_value":1}`),
		OutputSchemaDigest: rev1.OutputSchemaDigest, EventID: evt1, Topic: rev1.Topic,
		PartitionKey: []byte("f01"), EventValueBytes: json.RawMessage(`{"ok":true}`),
		MaxPublicationAttempts: rev1.MaxPublicationAttempts, PublicationDeadline: rev1.PublicationDeadline,
	})
	if !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("T4 with active lease + expired processing_deadline err = %v, want ErrStaleLease", err)
	}

	// 3. Processing deadline expires while T4 is blocked waiting on a DB row lock -> REJECTED!
	kLock, _ := application.ParseIdempotencyKey("f01-dl-lock-wait")
	cmdLock, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kLock, fp, body, nil, "")
	outLock, _ := admitSvc.Admit(ctx, cmdLock)
	claimsLock, err := store.ClaimJobs(ctx, "w-f01-lock", 1, 30*time.Second)
	if err != nil || len(claimsLock) != 1 || claimsLock[0].JobID != outLock.Job.JobID {
		t.Fatalf("claim lock job = (%+v, %v)", claimsLock, err)
	}
	cl := claimsLock[0]
	// Lease stays valid (+30s), but processing_deadline expires in 200ms while migrator holds FOR UPDATE!
	_, _ = migPool.Exec(ctx, `
		UPDATE eventworks.jobs
		   SET lease_until = clock_timestamp() + interval '30 seconds',
		       processing_deadline = clock_timestamp() + interval '200 milliseconds'
		 WHERE id = $1`, cl.JobID.String())
	lockTx, err := migPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin lock tx: %v", err)
	}
	if _, err := lockTx.Exec(ctx, `SELECT id FROM eventworks.jobs WHERE id = $1 FOR UPDATE`, cl.JobID.String()); err != nil {
		_ = lockTx.Rollback(ctx)
		t.Fatalf("acquire lock: %v", err)
	}
	t4Done := make(chan error, 1)
	go func() {
		evtLock, _ := domain.ParseEventID("evt-f01-lockwait")
		t4Done <- store.CommitResultAndOutbox(ctx, application.ResultAndOutboxCommit{
			JobID: cl.JobID, LeaseOwner: cl.LeaseOwner, LeaseFence: cl.LeaseFence,
			Processor: rev1.Processor, ResultBytes: json.RawMessage(`{"entity_id":"f01","processed_value":1}`),
			OutputSchemaDigest: rev1.OutputSchemaDigest, EventID: evtLock, Topic: rev1.Topic,
			PartitionKey: []byte("f01"), EventValueBytes: json.RawMessage(`{"ok":true}`),
			MaxPublicationAttempts: rev1.MaxPublicationAttempts, PublicationDeadline: rev1.PublicationDeadline,
		})
	}()
	time.Sleep(350 * time.Millisecond)
	_ = lockTx.Rollback(ctx)
	if err := <-t4Done; !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("T4 after lock-wait processing_deadline expiry err = %v, want ErrStaleLease", err)
	}

	// 4. Final permitted attempt (attempt 2 of max_attempts=2) SUCCEEDS via T4!
	kLastOK, _ := application.ParseIdempotencyKey("f01-last-attempt-ok")
	cmdLastOK, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kLastOK, fp, body, nil, "")
	outLastOK, _ := admitSvc.Admit(ctx, cmdLastOK)
	// Claim attempt 1 -> fail retryably with 0 backoff -> claim attempt 2 (final!) -> succeed T4!
	c1List, _ := store.ClaimJobs(ctx, "w-last", 5, 30*time.Second)
	var c1 application.JobClaim
	for _, x := range c1List {
		if x.JobID == outLastOK.Job.JobID {
			c1 = x
		}
	}
	if c1.JobID == "" || c1.GenerationAttempt != 1 {
		t.Fatalf("expected attempt 1 claim for %s, got %+v", outLastOK.Job.JobID, c1)
	}
	t5Res, err := store.RecordProcessingFailure(ctx, application.ProcessingFailureCommit{
		JobID: c1.JobID, LeaseOwner: c1.LeaseOwner, LeaseFence: c1.LeaseFence,
		Retryable: true, FailureCode: "PROCESSOR_TRANSIENT", Backoff: 0, Reason: "attempt 1 fail",
	})
	if err != nil || t5Res.Terminal {
		t.Fatalf("attempt 1 T5 = (%+v, %v), want non-terminal PROCESS_RETRYING", t5Res, err)
	}
	c2List, _ := store.ClaimJobs(ctx, "w-last", 5, 30*time.Second)
	var c2 application.JobClaim
	for _, x := range c2List {
		if x.JobID == outLastOK.Job.JobID {
			c2 = x
		}
	}
	if c2.JobID == "" || c2.GenerationAttempt != 2 {
		t.Fatalf("expected final attempt 2 claim, got %+v", c2)
	}
	evtLast, _ := domain.ParseEventID("evt-f01-last-ok")
	if err := store.CommitResultAndOutbox(ctx, application.ResultAndOutboxCommit{
		JobID: c2.JobID, LeaseOwner: c2.LeaseOwner, LeaseFence: c2.LeaseFence,
		Processor: rev1.Processor, ResultBytes: json.RawMessage(`{"entity_id":"f01","processed_value":1}`),
		OutputSchemaDigest: rev1.OutputSchemaDigest, EventID: evtLast, Topic: rev1.Topic,
		PartitionKey: []byte("f01"), EventValueBytes: json.RawMessage(`{"ok":true}`),
		MaxPublicationAttempts: rev1.MaxPublicationAttempts, PublicationDeadline: rev1.PublicationDeadline,
	}); err != nil {
		t.Fatalf("final permitted attempt T4 failed: %v", err)
	}

	// 5. Final failed attempt (attempt 2 of max_attempts=2) terminalizes immediately without another claim!
	kLastFail, _ := application.ParseIdempotencyKey("f01-last-attempt-fail")
	cmdLastFail, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kLastFail, fp, body, nil, "")
	outLastFail, _ := admitSvc.Admit(ctx, cmdLastFail)
	f1List, _ := store.ClaimJobs(ctx, "w-last-fail", 5, 30*time.Second)
	var f1 application.JobClaim
	for _, x := range f1List {
		if x.JobID == outLastFail.Job.JobID {
			f1 = x
		}
	}
	_, _ = store.RecordProcessingFailure(ctx, application.ProcessingFailureCommit{
		JobID: f1.JobID, LeaseOwner: f1.LeaseOwner, LeaseFence: f1.LeaseFence,
		Retryable: true, FailureCode: "PROCESSOR_TRANSIENT", Backoff: 0, Reason: "attempt 1 fail",
	})
	f2List, _ := store.ClaimJobs(ctx, "w-last-fail", 5, 30*time.Second)
	var f2 application.JobClaim
	for _, x := range f2List {
		if x.JobID == outLastFail.Job.JobID {
			f2 = x
		}
	}
	t5Final, err := store.RecordProcessingFailure(ctx, application.ProcessingFailureCommit{
		JobID: f2.JobID, LeaseOwner: f2.LeaseOwner, LeaseFence: f2.LeaseFence,
		Retryable: true, FailureCode: "PROCESSOR_TRANSIENT", Backoff: 0, Reason: "attempt 2 exhausted",
	})
	if err != nil || !t5Final.Terminal || t5Final.NewState != domain.JobStateProcessingFailed {
		t.Fatalf("final failed attempt T5 = (%+v, %v), want terminal PROCESSING_FAILED", t5Final, err)
	}
}

// =============================================================================
// F02: T4 Pinned Revision Metadata, Size Bounds & Reservation Integrity
// =============================================================================
func TestPostgresF02T4PinnedRevisionIntegrity(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	revRaw := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	revRaw.MaxResultBytes = 64
	revRaw.MaxEventValueBytes = 128
	rev1, err := revRaw.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	_ = store.PutRevision(ctx, rev1)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	alice := makePrincipal(t, "alice", "submitter")
	body := []byte(`{"entity_id":"f02","value":5}`)
	k, _ := application.ParseIdempotencyKey("f02-integrity-job")
	cmd, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k, application.ComputeBodyFingerprint(body), body, nil, "")
	if _, err := admitSvc.Admit(ctx, cmd); err != nil {
		t.Fatalf("admit: %v", err)
	}
	claims, err := store.ClaimJobs(ctx, "w-f02", 1, 30*time.Second)
	if err != nil || len(claims) != 1 {
		t.Fatalf("claim: %v", err)
	}
	cl := claims[0]

	baseCommit := func() application.ResultAndOutboxCommit {
		evID, _ := domain.ParseEventID("evt-f02-valid")
		return application.ResultAndOutboxCommit{
			JobID:                  cl.JobID,
			LeaseOwner:             cl.LeaseOwner,
			LeaseFence:             cl.LeaseFence,
			Processor:              rev1.Processor,
			ResultBytes:            json.RawMessage(`{"entity_id":"f02","processed_value":5}`),
			OutputSchemaDigest:     rev1.OutputSchemaDigest,
			EventID:                evID,
			Topic:                  rev1.Topic,
			PartitionKey:           []byte("f02"),
			EventValueBytes:        json.RawMessage(`{"ok":true}`),
			MaxPublicationAttempts: rev1.MaxPublicationAttempts,
			PublicationDeadline:    rev1.PublicationDeadline,
		}
	}

	wrongProcID, _ := domain.ParseProcessorID("transform")
	wrongProcVer, _ := domain.ParseProcessorVersion("2.0.0")
	wrongProcKey, _ := domain.NewProcessorKey(wrongProcID, wrongProcVer)

	negCases := []struct {
		name    string
		mutate  func(*application.ResultAndOutboxCommit)
		wantErr error
	}{
		{"wrong_processor_version", func(c *application.ResultAndOutboxCommit) { c.Processor = wrongProcKey }, application.ErrInvalidState},
		{"wrong_output_schema_digest", func(c *application.ResultAndOutboxCommit) { c.OutputSchemaDigest = strings.Repeat("b", 64) }, application.ErrInvalidState},
		{"wrong_topic", func(c *application.ResultAndOutboxCommit) { c.Topic = "untrusted.topic" }, application.ErrInvalidState},
		{"wrong_pub_max_attempts", func(c *application.ResultAndOutboxCommit) { c.MaxPublicationAttempts = 9 }, application.ErrInvalidState},
		{"wrong_pub_deadline", func(c *application.ResultAndOutboxCommit) { c.PublicationDeadline = 60 * time.Second }, application.ErrInvalidState},
		{"oversized_result_bytes", func(c *application.ResultAndOutboxCommit) {
			c.ResultBytes = json.RawMessage(`{"entity_id":"` + strings.Repeat("x", 60) + `"}`)
		}, application.ErrPayloadTooLarge},
		{"oversized_event_bytes", func(c *application.ResultAndOutboxCommit) {
			c.EventValueBytes = json.RawMessage(`{"data":"` + strings.Repeat("y", 130) + `"}`)
		}, application.ErrPayloadTooLarge},
	}

	for _, tc := range negCases {
		t.Run(tc.name, func(t *testing.T) {
			bad := baseCommit()
			tc.mutate(&bad)
			if err := store.CommitResultAndOutbox(ctx, bad); !errors.Is(err, tc.wantErr) {
				t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.wantErr)
			}
			// Verify ZERO partial mutation on rejected T4.
			var rCnt, pCnt int
			var st string
			_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.results WHERE job_id=$1`, cl.JobID.String()).Scan(&rCnt)
			_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.publications WHERE job_id=$1`, cl.JobID.String()).Scan(&pCnt)
			_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, cl.JobID.String()).Scan(&st)
			if rCnt != 0 || pCnt != 0 || st != "PROCESSING" {
				t.Fatalf("%s: leaked partial state results=%d pubs=%d status=%s", tc.name, rCnt, pCnt, st)
			}
		})
	}

	// Reservation violation: lower job.reserved_bytes below actual result+event bytes (via migrator).
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET reserved_bytes = 10 WHERE id = $1`, cl.JobID.String())
	if err := store.CommitResultAndOutbox(ctx, baseCommit()); !errors.Is(err, application.ErrCapacityExceeded) {
		t.Fatalf("reservation violation err = %v, want ErrCapacityExceeded", err)
	}
	// Restore exact reserved_bytes (64+128=192) -> valid T4 succeeds cleanly!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET reserved_bytes = 192 WHERE id = $1`, cl.JobID.String())
	if err := store.CommitResultAndOutbox(ctx, baseCommit()); err != nil {
		t.Fatalf("valid T4 after negative checks failed: %v", err)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after F02 = (%+v, %v)", rep, err)
	}
}

// =============================================================================
// F03: Authoritative BYTEA Capacity Reconciliation, Fail-Closed Gate & Concurrent Safety
// =============================================================================
func TestPostgresF03CapacityReconciliationAndFailClosedGate(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	_ = store.PutRevision(ctx, rev1)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	alice := makePrincipal(t, "alice", "submitter")
	body := []byte(`{"entity_id":"f03","value":42}`)
	fp := application.ComputeBodyFingerprint(body)

	// Admit & complete T4 for job 1 so results & publications BYTEA exist.
	k1, _ := application.ParseIdempotencyKey("f03-job-1")
	cmd1, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k1, fp, body, nil, "")
	out1, err := admitSvc.Admit(ctx, cmd1)
	if err != nil {
		t.Fatalf("admit job 1: %v", err)
	}
	reg, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{{Key: rev1.Processor, Processor: transform.New()}})
	wp, _ := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "w-f03", WorkerSlots: 1, ClaimBatchSize: 1,
		PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		MaxLogicalBytes: 512 << 20,
	}, store, store, reg, compiler)
	if n, err := wp.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("ProcessOnce = (%d, %v)", n, err)
	}

	// 1. Concurrent ReconcileCapacity alongside concurrent T1 admissions -> ZERO false drift, ZERO deadlocks!
	var wg sync.WaitGroup
	errCh := make(chan error, 20)
	for i := 0; i < 10; i++ {
		wg.Add(2)
		idx := i
		go func() {
			defer wg.Done()
			ki, _ := application.ParseIdempotencyKey(fmt.Sprintf("f03-conc-%02d", idx))
			c, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, ki, fp, body, nil, "")
			if _, e := admitSvc.Admit(ctx, c); e != nil {
				errCh <- fmt.Errorf("admit %d: %w", idx, e)
			}
		}()
		go func() {
			defer wg.Done()
			if rep, e := store.ReconcileCapacity(ctx); e != nil || !rep.Consistent {
				errCh <- fmt.Errorf("reconcile %d: rep=%+v err=%w", idx, rep, e)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent capacity/reconcile error: %v", e)
	}

	// 2. Per-job committed_bytes counter corruption detected even if singleton capacity row looks intact!
	var origCommitted int64
	_ = migPool.QueryRow(ctx, `SELECT committed_bytes FROM eventworks.jobs WHERE id = $1`, out1.Job.JobID.String()).Scan(&origCommitted)
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET committed_bytes = committed_bytes + 99 WHERE id = $1`, out1.Job.JobID.String())

	repJobDrift, err := store.ReconcileCapacity(ctx)
	if !errors.Is(err, application.ErrCapacityDrift) || repJobDrift.Consistent || repJobDrift.PerJobMismatchCount != 1 {
		t.Fatalf("per-job committed_bytes corruption = (%+v, %v), want ErrCapacityDrift mismatch=1", repJobDrift, err)
	}
	capBlocked, err := store.GetCapacity(ctx)
	if err != nil || !capBlocked.IntegrityBlocked || capBlocked.IntegrityBlockedAt == nil {
		t.Fatalf("expected shared integrity_blocked=true after drift detection, got (%+v, %v)", capBlocked, err)
	}

	// 3. Fail-closed admission gate: NEW admission rejected with ErrCapacityDrift,
	// while authorized DUPLICATE REPLAY still succeeds cleanly!
	kNew, _ := application.ParseIdempotencyKey("f03-blocked-new")
	cmdNew, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kNew, fp, body, nil, "")
	if _, err := admitSvc.Admit(ctx, cmdNew); !errors.Is(err, application.ErrCapacityDrift) {
		t.Fatalf("new admission while drifted err = %v, want ErrCapacityDrift", err)
	}
	if repOut, err := admitSvc.Admit(ctx, cmd1); err != nil || repOut.Status != application.AdmissionStatusReplayed {
		t.Fatalf("authorized duplicate replay while drifted = (%+v, %v), want REPLAYED", repOut, err)
	}

	// Startup reconciliation gate: opening a new Store on corrupted DB fails closed!
	if _, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN)); !errors.Is(err, application.ErrCapacityDrift) {
		t.Fatalf("NewStore startup on drifted DB err = %v, want ErrCapacityDrift", err)
	}

	// Restore committed_bytes, then corrupt actual stored results.data_bytes BYTEA length!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET committed_bytes = $2 WHERE id = $1`, out1.Job.JobID.String(), origCommitted)
	var origResult []byte
	_ = migPool.QueryRow(ctx, `SELECT data_bytes FROM eventworks.results WHERE job_id = $1`, out1.Job.JobID.String()).Scan(&origResult)
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.results SET data_bytes = data_bytes || ' '::bytea WHERE job_id = $1`, out1.Job.JobID.String())

	repByteDrift, err := store.ReconcileCapacity(ctx)
	if !errors.Is(err, application.ErrCapacityDrift) || repByteDrift.Consistent {
		t.Fatalf("persisted BYTEA length corruption = (%+v, %v), want ErrCapacityDrift", repByteDrift, err)
	}
	// Verify ReconcileCapacity did NOT silently repair the database!
	var stillDriftedBytes int
	_ = migPool.QueryRow(ctx, `SELECT octet_length(data_bytes) FROM eventworks.results WHERE job_id = $1`, out1.Job.JobID.String()).Scan(&stillDriftedBytes)
	if stillDriftedBytes != len(origResult)+1 {
		t.Fatalf("ReconcileCapacity unexpectedly modified stored bytes")
	}

	// Authorized out-of-band repair + passing ReconcileCapacity clears the fail-closed gate!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.results SET data_bytes = $2 WHERE job_id = $1`, out1.Job.JobID.String(), origResult)
	if repClean, err := store.ReconcileCapacity(ctx); err != nil || !repClean.Consistent {
		t.Fatalf("ReconcileCapacity after authorized repair = (%+v, %v)", repClean, err)
	}
	capUnblocked, err := store.GetCapacity(ctx)
	if err != nil || capUnblocked.IntegrityBlocked || capUnblocked.IntegrityBlockedAt != nil {
		t.Fatalf("expected shared integrity_blocked cleared after passing ReconcileCapacity, got (%+v, %v)", capUnblocked, err)
	}
	if outUnblocked, err := admitSvc.Admit(ctx, cmdNew); err != nil || outUnblocked.Status != application.AdmissionStatusCreated {
		t.Fatalf("new admission after repair = (%+v, %v), want CREATED", outUnblocked, err)
	}
}

// =============================================================================
// F06: Exact T4 Reconciliation & T1 Reconcile After State Advance Through HTTP Handler
// =============================================================================
func TestPostgresF06ExactAmbiguousReconciliation(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	_, store := resetAndMigrate(t, env)

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	_ = store.PutRevision(ctx, rev1)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})

	// 1. T1 ambiguous commit where a worker ALREADY claims the job into PROCESSING
	// before ReconcileAdmission runs -> HTTP handler MUST return 200 OK (REPLAYED)
	// with truthful PROCESSING status, never 500 or fabricated 202 ACCEPTED!
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	ks, _ := authjwt.NewStaticKeySet(map[string]authjwt.KeyEntry{"k1": {Key: &rsaKey.PublicKey, Alg: "RS256"}})
	verifier, _ := authjwt.NewVerifier(authjwt.Config{
		Issuer: "https://idp.eventworks.test", Audience: "eventworks-api",
		AllowedAlgorithms: []string{"RS256"}, AllowedTypes: []string{"at+jwt"}, RolesClaim: "roles",
	}, ks)
	handler, _ := httpapi.NewAdmissionHandler(httpapi.AdmissionHandlerConfig{
		Verifier: verifier, Authorizer: authz, Admission: admitSvc,
		Limits: httpapi.AdmissionLimits{MaxBodyBytes: 262144, MaxPayloadBytes: 131072, MaxJSONDepth: 32, MaxAuthHeaderBytes: 8192},
	})
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss": "https://idp.eventworks.test", "sub": "alice", "aud": "eventworks-api",
		"exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(), "roles": []string{"submitter"},
	})
	tok.Header["kid"] = "k1"
	tok.Header["typ"] = "at+jwt"
	signed, _ := tok.SignedString(rsaKey)

	store.SetFaultHooks(&postgres.FaultHooks{
		AfterT1CommitAmbiguous: func(ctx context.Context) error {
			// Advance the just-committed job to PROCESSING before T1 reconciliation reads it back!
			if _, err := store.ClaimJobs(ctx, "fast-worker", 1, 30*time.Second); err != nil {
				return err
			}
			return errors.New("simulated post-commit ack drop")
		},
	})

	req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(`{"pipeline":"default-transform","payload":{"entity_id":"f06","value":7}}`))
	req.Header.Set("Authorization", "Bearer "+signed)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "f06-advanced-state")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	store.SetFaultHooks(nil)

	if rr.Code != http.StatusOK {
		t.Fatalf("F06 T1 reconciled after PROCESSING advance HTTP status = %d, body = %s, want 200 OK", rr.Code, rr.Body.String())
	}
	var resp struct {
		JobID  string `json:"job_id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil || resp.Status != "PROCESSING" {
		t.Fatalf("F06 reconciled response = %s, want truthful status=PROCESSING", rr.Body.String())
	}

	// 2. Exact T4 ReconcileResultCommit: uncommitted -> UNRESOLVED, same event+bytes -> CONFIRMED, different event -> OTHER_ATTEMPT!
	jobID, _ := domain.ParseJobID(resp.JobID)
	evReal, _ := domain.ParseEventID("evt-f06-real")
	evOther, _ := domain.ParseEventID("evt-f06-other")
	resBytes := json.RawMessage(`{"entity_id":"f06","processed_value":7}`)

	recUnres, err := store.ReconcileResultCommit(ctx, jobID, evReal, resBytes)
	if err != nil || recUnres.Status != application.ResultReconcileUnresolved {
		t.Fatalf("before T4 reconcile = (%+v, %v), want UNRESOLVED", recUnres, err)
	}
	if err := store.CommitResultAndOutbox(ctx, application.ResultAndOutboxCommit{
		JobID: jobID, LeaseOwner: "fast-worker", LeaseFence: 1,
		Processor: rev1.Processor, ResultBytes: resBytes,
		OutputSchemaDigest: rev1.OutputSchemaDigest, EventID: evReal, Topic: rev1.Topic,
		PartitionKey: []byte("f06"), EventValueBytes: json.RawMessage(`{"ok":true}`),
		MaxPublicationAttempts: rev1.MaxPublicationAttempts, PublicationDeadline: rev1.PublicationDeadline,
	}); err != nil {
		t.Fatalf("commit T4: %v", err)
	}
	recSame, err := store.ReconcileResultCommit(ctx, jobID, evReal, resBytes)
	if err != nil || recSame.Status != application.ResultReconcileConfirmedSameAttempt {
		t.Fatalf("same-attempt reconcile = (%+v, %v), want CONFIRMED_SAME_ATTEMPT", recSame, err)
	}
	recOther, err := store.ReconcileResultCommit(ctx, jobID, evOther, resBytes)
	if err != nil || recOther.Status != application.ResultReconcileCommittedByOtherAttempt || recOther.CommittedEventID != evReal {
		t.Fatalf("other-attempt reconcile = (%+v, %v), want COMMITTED_BY_OTHER_ATTEMPT (%s)", recOther, err, evReal)
	}
}

// =============================================================================
// F07: Real PostgreSQL RenewLease Lock-Wait Across Lease Expiry & Processing Deadline
// =============================================================================
func TestPostgresF07RenewalLockWait(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	_ = store.PutRevision(ctx, rev1)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	alice := makePrincipal(t, "alice", "submitter")
	body := []byte(`{"entity_id":"f07","value":9}`)
	fp := application.ComputeBodyFingerprint(body)

	// Case 1: RenewLease blocked on FOR UPDATE while lease_until expires -> MUST fail with ErrStaleLease!
	k1, _ := application.ParseIdempotencyKey("f07-renew-lease-expiry")
	cmd1, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k1, fp, body, nil, "")
	_, _ = admitSvc.Admit(ctx, cmd1)
	claims1, _ := store.ClaimJobs(ctx, "w-f07-1", 1, 30*time.Second)
	c1 := claims1[0]
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET lease_until = clock_timestamp() + interval '200 milliseconds' WHERE id = $1`, c1.JobID.String())

	lockTx1, _ := migPool.Begin(ctx)
	_, _ = lockTx1.Exec(ctx, `SELECT id FROM eventworks.jobs WHERE id = $1 FOR UPDATE`, c1.JobID.String())
	renewErrCh1 := make(chan error, 1)
	go func() {
		_, err := store.RenewLease(ctx, c1.JobID, c1.LeaseOwner, c1.LeaseFence, 30*time.Second)
		renewErrCh1 <- err
	}()
	time.Sleep(350 * time.Millisecond)
	_ = lockTx1.Rollback(ctx)
	if err := <-renewErrCh1; !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("F07 RenewLease lock-wait crossing lease expiry err = %v, want ErrStaleLease", err)
	}

	// Case 2: RenewLease blocked on FOR UPDATE while processing_deadline expires -> MUST fail with ErrStaleLease!
	k2, _ := application.ParseIdempotencyKey("f07-renew-deadline-expiry")
	cmd2, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k2, fp, body, nil, "")
	_, _ = admitSvc.Admit(ctx, cmd2)
	claims2, _ := store.ClaimJobs(ctx, "w-f07-2", 2, 30*time.Second)
	var c2 application.JobClaim
	for _, x := range claims2 {
		if x.JobID != c1.JobID {
			c2 = x
		}
	}
	_, _ = migPool.Exec(ctx, `
		UPDATE eventworks.jobs
		   SET lease_until = clock_timestamp() + interval '30 seconds',
		       processing_deadline = clock_timestamp() + interval '200 milliseconds'
		 WHERE id = $1`, c2.JobID.String())

	lockTx2, _ := migPool.Begin(ctx)
	_, _ = lockTx2.Exec(ctx, `SELECT id FROM eventworks.jobs WHERE id = $1 FOR UPDATE`, c2.JobID.String())
	renewErrCh2 := make(chan error, 1)
	go func() {
		_, err := store.RenewLease(ctx, c2.JobID, c2.LeaseOwner, c2.LeaseFence, 30*time.Second)
		renewErrCh2 <- err
	}()
	time.Sleep(350 * time.Millisecond)
	_ = lockTx2.Rollback(ctx)
	if err := <-renewErrCh2; !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("F07 RenewLease lock-wait crossing processing_deadline err = %v, want ErrStaleLease", err)
	}
}

// =============================================================================
// F09: Shared Durable Capacity Integrity Gate Across Store A, Store B, T9, Replay & Restart
// =============================================================================
func TestPostgresF09SharedDurableCapacityIntegrityGate(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, storeA := resetAndMigrate(t, env)

	// Open Store B against the exact same clean DB BEFORE any drift injection!
	storeB, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open Store B: %v", err)
	}
	defer storeB.Close()

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 1, 120*time.Second)
	_ = storeA.PutRevision(ctx, rev1)
	_ = storeA.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	limits := execution.AdmissionLimits{MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20}
	admitA, _ := execution.NewAdmissionService(authz, storeA, storeA, compiler, limits)
	admitB, _ := execution.NewAdmissionService(authz, storeB, storeB, compiler, limits)
	requeueB, _ := execution.NewRequeueService(authz, storeB, storeB, storeB, limits)

	alice := makePrincipal(t, "alice", "submitter")
	op := makePrincipal(t, "ops-1", "operator")
	body := []byte(`{"entity_id":"f09","value":10}`)
	fp := application.ComputeBodyFingerprint(body)

	// Admit job 1 (kept ACCEPTED) and job 2 (failed into retryable PROCESSING_FAILED for T9 test).
	k1, _ := application.ParseIdempotencyKey("f09-existing-1")
	cmd1, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k1, fp, body, nil, "")
	out1, err := admitA.Admit(ctx, cmd1)
	if err != nil || out1.Status != application.AdmissionStatusCreated {
		t.Fatalf("admit job 1: (%+v, %v)", out1, err)
	}
	k2, _ := application.ParseIdempotencyKey("f09-failed-2")
	cmd2, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k2, fp, body, nil, "")
	out2, err := admitB.Admit(ctx, cmd2)
	if err != nil {
		t.Fatalf("admit job 2: %v", err)
	}
	claims, _ := storeB.ClaimJobs(ctx, "w-f09", 2, 30*time.Second)
	var failClaim application.JobClaim
	for _, c := range claims {
		if c.JobID == out2.Job.JobID {
			failClaim = c
		}
	}
	if _, err := storeB.RecordProcessingFailure(ctx, application.ProcessingFailureCommit{
		JobID: failClaim.JobID, LeaseOwner: failClaim.LeaseOwner, LeaseFence: failClaim.LeaseFence,
		Retryable: true, FailureCode: "PROCESSOR_TRANSIENT", Backoff: 0, Reason: "exhausted attempt 1",
	}); err != nil {
		t.Fatalf("fail job 2: %v", err)
	}

	// Capture clean capacity counters before drift injection.
	cleanCap, err := storeA.GetCapacity(ctx)
	if err != nil || cleanCap.IntegrityBlocked || cleanCap.ActiveJobs != 1 {
		t.Fatalf("clean capacity = (%+v, %v), want active=1 unblocked", cleanCap, err)
	}

	// Inject controlled accounting drift (+5 active_jobs) via migrator.
	if _, err := migPool.Exec(ctx, `UPDATE eventworks.capacity SET active_jobs = active_jobs + 5 WHERE id = 1`); err != nil {
		t.Fatalf("inject drift: %v", err)
	}

	// Detect drift ONLY through Store A -> must durably commit integrity_blocked=TRUE WITHOUT repairing active_jobs!
	repA, err := storeA.ReconcileCapacity(ctx)
	if !errors.Is(err, application.ErrCapacityDrift) || repA.Consistent || !repA.Persisted.IntegrityBlocked {
		t.Fatalf("Store A ReconcileCapacity = (%+v, %v), want ErrCapacityDrift + persisted integrity_blocked=true", repA, err)
	}
	// Assert actual DB row persisted integrity_blocked=TRUE and left corrupted active_jobs untouched!
	var dbBlocked bool
	var dbActive int64
	if err := migPool.QueryRow(ctx, `SELECT integrity_blocked, active_jobs FROM eventworks.capacity WHERE id = 1`).Scan(&dbBlocked, &dbActive); err != nil {
		t.Fatalf("inspect DB capacity: %v", err)
	}
	if !dbBlocked || dbActive != cleanCap.ActiveJobs+5 {
		t.Fatalf("DB capacity = (blocked=%t, active=%d), want (true, %d) with zero silent repair", dbBlocked, dbActive, cleanCap.ActiveJobs+5)
	}

	// BOTH Store A and Store B (opened BEFORE drift!) MUST reject new admissions!
	kNewA, _ := application.ParseIdempotencyKey("f09-blocked-a")
	cmdNewA, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kNewA, fp, body, nil, "")
	if _, err := admitA.Admit(ctx, cmdNewA); !errors.Is(err, application.ErrCapacityDrift) {
		t.Fatalf("Store A new admission err = %v, want ErrCapacityDrift", err)
	}
	kNewB, _ := application.ParseIdempotencyKey("f09-blocked-b")
	cmdNewB, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kNewB, fp, body, nil, "")
	if _, err := admitB.Admit(ctx, cmdNewB); !errors.Is(err, application.ErrCapacityDrift) {
		t.Fatalf("Store B (pre-opened!) new admission err = %v, want ErrCapacityDrift", err)
	}

	// T9 Requeue MUST fail closed while blocked!
	if _, err := requeueB.RequeueProcessing(ctx, op, out2.Job.JobID, "blocked_requeue"); !errors.Is(err, application.ErrCapacityDrift) {
		t.Fatalf("T9 RequeueProcessing while blocked err = %v, want ErrCapacityDrift", err)
	}

	// Authorized identical replay STILL succeeds on BOTH Store A and Store B!
	if rA, err := admitA.Admit(ctx, cmd1); err != nil || rA.Status != application.AdmissionStatusReplayed || rA.Job.JobID != out1.Job.JobID {
		t.Fatalf("Store A replay while blocked = (%+v, %v)", rA, err)
	}
	if rB, err := admitB.Admit(ctx, cmd1); err != nil || rB.Status != application.AdmissionStatusReplayed || rB.Job.JobID != out1.Job.JobID {
		t.Fatalf("Store B replay while blocked = (%+v, %v)", rB, err)
	}

	// Conflicting replay preserves established 409 conflict semantics!
	diffBody := []byte(`{"entity_id":"f09","value":999}`)
	cmdConflict, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k1, application.ComputeBodyFingerprint(diffBody), diffBody, nil, "")
	if _, err := admitB.Admit(ctx, cmdConflict); !errors.Is(err, application.ErrIdempotencyConflict) {
		t.Fatalf("Store B conflicting replay while blocked err = %v, want ErrIdempotencyConflict", err)
	}

	// Concurrent reconciliation + concurrent admissions cannot bypass the shared gate!
	var wg sync.WaitGroup
	bypassed := make(chan string, 10)
	for i := 0; i < 6; i++ {
		wg.Add(2)
		idx := i
		go func() {
			defer wg.Done()
			ki, _ := application.ParseIdempotencyKey(fmt.Sprintf("f09-race-%02d", idx))
			c, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, ki, fp, body, nil, "")
			if out, e := admitB.Admit(ctx, c); !errors.Is(e, application.ErrCapacityDrift) {
				bypassed <- fmt.Sprintf("admit %d returned (%+v, %v)", idx, out, e)
			}
		}()
		go func() {
			defer wg.Done()
			_, _ = storeA.ReconcileCapacity(ctx)
		}()
	}
	wg.Wait()
	close(bypassed)
	for msg := range bypassed {
		t.Fatalf("concurrent admission bypassed shared integrity gate: %s", msg)
	}

	// Process restart preserves fail-closed behavior (fresh NewStore refuses startup with ErrCapacityDrift).
	if _, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN)); !errors.Is(err, application.ErrCapacityDrift) {
		t.Fatalf("restarted NewStore while drifted err = %v, want ErrCapacityDrift", err)
	}

	// Verify still NO automatic counter repair and ZERO extra jobs admitted!
	var jobCnt int
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.jobs`).Scan(&jobCnt)
	_ = migPool.QueryRow(ctx, `SELECT active_jobs FROM eventworks.capacity WHERE id = 1`).Scan(&dbActive)
	if jobCnt != 2 || dbActive != cleanCap.ActiveJobs+5 {
		t.Fatalf("state before repair: jobs=%d active=%d, want 2 and %d", jobCnt, dbActive, cleanCap.ActiveJobs+5)
	}

	// Authorized out-of-band repair + passing ReconcileCapacity clears the shared gate!
	if _, err := migPool.Exec(ctx, `UPDATE eventworks.capacity SET active_jobs = $1 WHERE id = 1`, cleanCap.ActiveJobs); err != nil {
		t.Fatalf("authorized repair: %v", err)
	}
	repClean, err := storeA.ReconcileCapacity(ctx)
	if err != nil || !repClean.Consistent || repClean.Persisted.IntegrityBlocked {
		t.Fatalf("ReconcileCapacity after repair = (%+v, %v)", repClean, err)
	}

	// BOTH Store A and Store B can now admit eligible new work cleanly!
	if outA, err := admitA.Admit(ctx, cmdNewA); err != nil || outA.Status != application.AdmissionStatusCreated {
		t.Fatalf("Store A admit after repair = (%+v, %v)", outA, err)
	}
	if outB, err := admitB.Admit(ctx, cmdNewB); err != nil || outB.Status != application.AdmissionStatusCreated {
		t.Fatalf("Store B admit after repair = (%+v, %v)", outB, err)
	}
	if finalRep, err := storeB.ReconcileCapacity(ctx); err != nil || !finalRep.Consistent {
		t.Fatalf("final ReconcileCapacity = (%+v, %v)", finalRep, err)
	}
}

// =============================================================================
// F10: Independent Reservation & Lifecycle Artifact Reconciliation + Section 5 T4 Reconcile State Check
// =============================================================================
func TestPostgresF10IndependentReservationAndArtifactReconciliation(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	_ = store.PutRevision(ctx, rev1)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	alice := makePrincipal(t, "alice", "submitter")
	body := []byte(`{"entity_id":"f10","value":3}`)
	fp := application.ComputeBodyFingerprint(body)

	// Admit job 1 (ACCEPTED) and job 2 (run through T4 -> PUBLISH_PENDING).
	k1, _ := application.ParseIdempotencyKey("f10-accepted")
	cmd1, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k1, fp, body, nil, "")
	out1, _ := admitSvc.Admit(ctx, cmd1)

	k2, _ := application.ParseIdempotencyKey("f10-published")
	cmd2, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k2, fp, body, nil, "")
	out2, _ := admitSvc.Admit(ctx, cmd2)

	// Claim and complete job 2 via T4.
	claims, _ := store.ClaimJobs(ctx, "w-f10", 2, 30*time.Second)
	var c1, c2 application.JobClaim
	for _, c := range claims {
		if c.JobID == out1.Job.JobID {
			c1 = c
		} else if c.JobID == out2.Job.JobID {
			c2 = c
		}
	}
	ev2, _ := domain.ParseEventID("evt-f10-2")
	res2 := json.RawMessage(`{"entity_id":"f10","processed_value":3}`)
	if err := store.CommitResultAndOutbox(ctx, application.ResultAndOutboxCommit{
		JobID: c2.JobID, LeaseOwner: c2.LeaseOwner, LeaseFence: c2.LeaseFence,
		Processor: rev1.Processor, ResultBytes: res2, OutputSchemaDigest: rev1.OutputSchemaDigest,
		EventID: ev2, Topic: rev1.Topic, PartitionKey: []byte("f10"),
		EventValueBytes:        json.RawMessage(`{"ok":true}`),
		MaxPublicationAttempts: rev1.MaxPublicationAttempts, PublicationDeadline: rev1.PublicationDeadline,
	}); err != nil {
		t.Fatalf("T4 job 2: %v", err)
	}

	// Baseline clean.
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("baseline F10 reconcile = (%+v, %v)", rep, err)
	}

	// 1. Matching-but-incorrect reservation: lower BOTH jobs.reserved_bytes AND capacity.reserved_logical_bytes by 50!
	// Independent check against pipeline_revisions (max_result_bytes + max_event_value_bytes) MUST catch it!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET reserved_bytes = reserved_bytes - 50 WHERE id = $1`, c1.JobID.String())
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.capacity SET reserved_logical_bytes = reserved_logical_bytes - 50 WHERE id = 1`)
	repRes, err := store.ReconcileCapacity(ctx)
	if !errors.Is(err, application.ErrCapacityDrift) || repRes.Consistent || repRes.PerJobMismatchCount != 1 {
		t.Fatalf("F10 matching-but-incorrect reservation = (%+v, %v), want ErrCapacityDrift mismatch=1", repRes, err)
	}
	// Restore reservation and verify clean again.
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET reserved_bytes = reserved_bytes + 50 WHERE id = $1`, c1.JobID.String())
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.capacity SET reserved_logical_bytes = reserved_logical_bytes + 50 WHERE id = 1`)
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("restore after F10.1 = (%+v, %v)", rep, err)
	}

	// 2. Nonzero reservation on post-T4 PUBLISH_PENDING job (matching capacity row!) MUST be caught!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET reserved_bytes = 100 WHERE id = $1`, c2.JobID.String())
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.capacity SET reserved_logical_bytes = reserved_logical_bytes + 100 WHERE id = 1`)
	if rep, err := store.ReconcileCapacity(ctx); !errors.Is(err, application.ErrCapacityDrift) || rep.PerJobMismatchCount != 1 {
		t.Fatalf("F10 post-T4 nonzero reservation = (%+v, %v), want ErrCapacityDrift mismatch=1", rep, err)
	}
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET reserved_bytes = 0 WHERE id = $1`, c2.JobID.String())
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.capacity SET reserved_logical_bytes = reserved_logical_bytes - 100 WHERE id = 1`)
	if _, err := store.ReconcileCapacity(ctx); err != nil {
		t.Fatalf("restore after F10.2: %v", err)
	}

	// 3. Inappropriate committed artifact during PROCESSING + Section 5 ReconcileResultCommit state filter!
	evBad, _ := domain.ParseEventID("evt-f10-corrupt")
	_, _ = migPool.Exec(ctx, `
		INSERT INTO eventworks.results (job_id, data_bytes, output_schema_digest, processor_id, processor_version)
		VALUES ($1, $2, $3, 'transform', '1.0.0')`, c1.JobID.String(), []byte(res2), rev1.OutputSchemaDigest)
	_, _ = migPool.Exec(ctx, `
		INSERT INTO eventworks.publications (event_id, job_id, topic, partition_key, value_bytes, state, max_attempts, deadline, next_at)
		VALUES ($1, $2, $3, 'f10'::bytea, '{"ok":true}'::bytea, 'PENDING', 3, clock_timestamp() + interval '120s', clock_timestamp())`,
		evBad.String(), c1.JobID.String(), rev1.Topic)

	// Section 5: ReconcileResultCommit MUST NOT treat a PROCESSING job with orphaned artifacts as committed!
	recCorrupt, err := store.ReconcileResultCommit(ctx, c1.JobID, evBad, res2)
	if err != nil || recCorrupt.Status != application.ResultReconcileUnresolved {
		t.Fatalf("Section 5 ReconcileResultCommit on PROCESSING job = (%+v, %v), want UNRESOLVED", recCorrupt, err)
	}
	// F10: ReconcileCapacity MUST flag the inappropriate artifact on PROCESSING job!
	if rep, err := store.ReconcileCapacity(ctx); !errors.Is(err, application.ErrCapacityDrift) || rep.PerJobMismatchCount < 1 {
		t.Fatalf("F10 inappropriate artifact during PROCESSING = (%+v, %v), want ErrCapacityDrift", rep, err)
	}
	_, _ = migPool.Exec(ctx, `DELETE FROM eventworks.publications WHERE job_id = $1`, c1.JobID.String())
	_, _ = migPool.Exec(ctx, `DELETE FROM eventworks.results WHERE job_id = $1`, c1.JobID.String())
	if _, err := store.ReconcileCapacity(ctx); err != nil {
		t.Fatalf("restore after F10.3: %v", err)
	}

	// 4. Missing required publication on PUBLISH_PENDING job MUST be caught!
	_, _ = migPool.Exec(ctx, `DELETE FROM eventworks.publications WHERE job_id = $1`, c2.JobID.String())
	if rep, err := store.ReconcileCapacity(ctx); !errors.Is(err, application.ErrCapacityDrift) || rep.PerJobMismatchCount < 1 {
		t.Fatalf("F10 missing publication on PUBLISH_PENDING = (%+v, %v), want ErrCapacityDrift", rep, err)
	}
}
