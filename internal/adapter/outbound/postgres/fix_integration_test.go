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
	if !store.CapacityDrifted() {
		t.Fatal("expected Store.CapacityDrifted() == true after drift detection")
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
	if store.CapacityDrifted() {
		t.Fatal("expected drift latch cleared after passing ReconcileCapacity")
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
