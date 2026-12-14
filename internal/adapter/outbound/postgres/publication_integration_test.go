package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/application/publication"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
)

func seedPublishPendingJobs(t *testing.T, ctx context.Context, store *postgres.Store, count int) []domain.JobID {
	t.Helper()
	rev1 := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	if err := store.PutRevision(ctx, rev1); err != nil {
		t.Fatalf("PutRevision: %v", err)
	}
	if err := store.SetActivation(ctx, application.PipelineActivation{
		Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true,
	}); err != nil {
		t.Fatalf("SetActivation: %v", err)
	}

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, err := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	alice := makePrincipal(t, "alice", "submitter")
	ids := make([]domain.JobID, 0, count)
	for i := 0; i < count; i++ {
		body := []byte(fmt.Sprintf(`{"entity_id":"pub-%02d","value":%d}`, i, i+1))
		k, _ := application.ParseIdempotencyKey(fmt.Sprintf("pub-seed-%02d", i))
		cmd, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k, application.ComputeBodyFingerprint(body), body, nil, "")
		out, err := admitSvc.Admit(ctx, cmd)
		if err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
		ids = append(ids, out.Job.JobID)
	}

	reg, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: rev1.Processor, Processor: transform.New()},
	})
	wp, err := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "worker-seed", WorkerSlots: 2, ClaimBatchSize: 2,
		PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		MaxLogicalBytes: 512 << 20,
	}, store, store, reg, compiler)
	if err != nil {
		t.Fatal(err)
	}
	processed := 0
	for processed < count {
		n, err := wp.ProcessOnce(ctx)
		if err != nil {
			t.Fatalf("ProcessOnce seed: %v", err)
		}
		if n == 0 {
			break
		}
		processed += n
	}
	if processed != count {
		t.Fatalf("seeded %d PUBLISH_PENDING jobs, want %d", processed, count)
	}
	return ids
}

// TestPostgresPR05PublicationT6T7T8T9AndIntegrityGate verifies real PostgreSQL
// T6 fenced claims & renewals, T7 atomic receipt commit + all 5 rollback hooks +
// ambiguous reconciliation, T8 retries/reaper/terminalization, T9 authorized
// publication requeue, and extended paired-state capacity reconciliation.
func TestPostgresPR05PublicationT6T7T8T9AndIntegrityGate(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	jobIDs := seedPublishPendingJobs(t, ctx, store, 6)

	// 1. Competing T6 claims across two Store instances -> disjoint sets, zero dual owners!
	storeB, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open storeB: %v", err)
	}
	defer storeB.Close()

	var claimsA, claimsB []application.PublicationClaim
	var errA, errB error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		claimsA, errA = store.ClaimPublications(ctx, "relay-A", 3, 30*time.Second)
	}()
	go func() {
		defer wg.Done()
		claimsB, errB = storeB.ClaimPublications(ctx, "relay-B", 3, 30*time.Second)
	}()
	wg.Wait()
	if errA != nil || errB != nil {
		t.Fatalf("competing ClaimPublications errors: A=%v B=%v", errA, errB)
	}
	seen := make(map[domain.EventID]string)
	for _, c := range claimsA {
		seen[c.Record.EventID()] = "A"
	}
	for _, c := range claimsB {
		if prev, dup := seen[c.Record.EventID()]; dup {
			t.Fatalf("dual publication owner for event %s (%s and B)", c.Record.EventID(), prev)
		}
		seen[c.Record.EventID()] = "B"
	}
	if len(seen) != 6 {
		t.Fatalf("total claimed publications = %d, want 6", len(seen))
	}

	// 2. Valid lease renewal + expired unreclaimed stale owner rejection on T6/T7/T8!
	c0 := claimsA[0]
	newUntil, err := store.RenewPublicationLease(ctx, c0.Record.EventID(), c0.Record.JobID(), c0.LeaseOwner, c0.LeaseFence, 30*time.Second)
	if err != nil || !newUntil.After(c0.LeaseUntil) {
		t.Fatalf("valid RenewPublicationLease = (%v, %v)", newUntil, err)
	}

	cExpired := claimsA[1]
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.publications SET lease_until = clock_timestamp() - interval '5 seconds' WHERE event_id=$1`, cExpired.Record.EventID().String())
	if _, err := store.RenewPublicationLease(ctx, cExpired.Record.EventID(), cExpired.Record.JobID(), cExpired.LeaseOwner, cExpired.LeaseFence, 30*time.Second); !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("expired RenewPublicationLease err = %v, want ErrStaleLease", err)
	}
	if err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
		EventID: cExpired.Record.EventID(), JobID: cExpired.Record.JobID(),
		LeaseOwner: cExpired.LeaseOwner, LeaseFence: cExpired.LeaseFence,
		Receipt: application.PublishReceipt{Topic: cExpired.Record.Topic(), Partition: 0, Offset: 10, AckedAt: time.Now().UTC()},
	}); !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("expired T7 CommitPublicationReceipt err = %v, want ErrStaleLease", err)
	}
	if _, err := store.RecordPublicationFailure(ctx, application.PublicationFailureCommit{
		EventID: cExpired.Record.EventID(), JobID: cExpired.Record.JobID(),
		LeaseOwner: cExpired.LeaseOwner, LeaseFence: cExpired.LeaseFence,
		Retryable: true, FailureCode: "STALE", Reason: "stale",
	}); !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("expired T8 RecordPublicationFailure err = %v, want ErrStaleLease", err)
	}

	// 3. All 5 T7 SQL fault-injection rollback points produce ZERO partial writes!
	receipt0 := application.PublishReceipt{Topic: c0.Record.Topic(), Partition: 0, Offset: 101, AckedAt: time.Now().UTC().Truncate(time.Microsecond)}
	t7Faults := []struct {
		name  string
		hooks postgres.FaultHooks
	}{
		{"before_receipt_update", postgres.FaultHooks{BeforeT7ReceiptUpdate: func(context.Context) error { return errors.New("f1") }}},
		{"after_receipt_update", postgres.FaultHooks{AfterT7ReceiptUpdate: func(context.Context) error { return errors.New("f2") }}},
		{"after_job_complete", postgres.FaultHooks{AfterT7JobComplete: func(context.Context) error { return errors.New("f3") }}},
		{"after_history_insert", postgres.FaultHooks{AfterT7HistoryInsert: func(context.Context) error { return errors.New("f4") }}},
		{"after_capacity_before_commit", postgres.FaultHooks{AfterT7CapacityUpdateBeforeCommit: func(context.Context) error { return errors.New("f5") }}},
	}
	for _, tc := range t7Faults {
		t.Run("t7_rollback_"+tc.name, func(t *testing.T) {
			h := tc.hooks
			store.SetFaultHooks(&h)
			defer store.SetFaultHooks(nil)
			err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
				EventID: c0.Record.EventID(), JobID: c0.Record.JobID(),
				LeaseOwner: c0.LeaseOwner, LeaseFence: c0.LeaseFence, Receipt: receipt0,
			})
			if err == nil {
				t.Fatalf("%s: expected fault error", tc.name)
			}
			var pubSt, jobSt string
			var ackOff *int64
			_ = migPool.QueryRow(ctx, `SELECT state, ack_offset FROM eventworks.publications WHERE event_id=$1`, c0.Record.EventID().String()).Scan(&pubSt, &ackOff)
			_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, c0.Record.JobID().String()).Scan(&jobSt)
			if pubSt != "SENDING" || ackOff != nil || jobSt != "PUBLISH_PENDING" {
				t.Fatalf("%s: partial T7 leaked! pub=%s ackOff=%v job=%s", tc.name, pubSt, ackOff, jobSt)
			}
		})
	}

	// 4. T7 Ambiguous Commit + exact receipt reconciliation (CONFIRMED_SAME_RECEIPT & COMMITTED_BY_OTHER_RECEIPT)!
	store.SetFaultHooks(&postgres.FaultHooks{
		AfterT7CommitAmbiguous: func(context.Context) error { return errors.New("drop after commit") },
	})
	err = store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
		EventID: c0.Record.EventID(), JobID: c0.Record.JobID(),
		LeaseOwner: c0.LeaseOwner, LeaseFence: c0.LeaseFence, Receipt: receipt0,
	})
	store.SetFaultHooks(nil)
	if !errors.Is(err, application.ErrAmbiguousCommit) {
		t.Fatalf("AfterT7CommitAmbiguous err = %v, want ErrAmbiguousCommit", err)
	}
	recSame, err := store.ReconcilePublicationReceipt(ctx, c0.Record.JobID(), c0.Record.EventID(), receipt0)
	if err != nil || recSame.Status != application.PublicationReconcileConfirmedSameReceipt || recSame.Receipt.Offset != 101 {
		t.Fatalf("reconcile same receipt = (%+v, %v)", recSame, err)
	}
	otherExp := receipt0
	otherExp.Offset = 999
	recOther, err := store.ReconcilePublicationReceipt(ctx, c0.Record.JobID(), c0.Record.EventID(), otherExp)
	if err != nil || recOther.Status != application.PublicationReconcileCommittedByOtherReceipt || recOther.Receipt.Offset != 101 {
		t.Fatalf("reconcile other receipt = (%+v, %v)", recOther, err)
	}

	// Verify active_jobs decreased from 6 to 5 while retained bytes remain intact and ReconcileCapacity passes!
	capSnap, err := store.GetCapacity(ctx)
	if err != nil || capSnap.ActiveJobs != 5 {
		t.Fatalf("capacity after T7 = (%+v, %v), want active_jobs=5", capSnap, err)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after T7 = (%+v, %v)", rep, err)
	}

	// 5. T8 Permanent failure (ineligible for T9) + T8 Exhausted retryable failure (eligible for T9)!
	cPerm := claimsA[2]
	failRes, err := store.RecordPublicationFailure(ctx, application.PublicationFailureCommit{
		EventID: cPerm.Record.EventID(), JobID: cPerm.Record.JobID(),
		LeaseOwner: cPerm.LeaseOwner, LeaseFence: cPerm.LeaseFence,
		Retryable: false, FailureCode: "KAFKA_RECORD_TOO_LARGE", Reason: "oversized",
	})
	if err != nil || !failRes.Terminal || failRes.PublicationState != domain.PublicationStateFailed || failRes.JobState != domain.JobStatePublishFailed {
		t.Fatalf("T8 permanent fail = (%+v, %v)", failRes, err)
	}
	capSnap, _ = store.GetCapacity(ctx)
	if capSnap.ActiveJobs != 4 {
		t.Fatalf("active_jobs after T8 terminal = %d, want 4", capSnap.ActiveJobs)
	}

	authz := makeTestAuthorizer(t)
	op := makePrincipal(t, "ops", "operator")
	alice := makePrincipal(t, "alice", "submitter")
	reqSvc, err := publication.NewRequeueService(authz, store, store, store, 100)
	if err != nil {
		t.Fatal(err)
	}
	// Non-operator (alice) denied T9 requeue.
	if _, err := reqSvc.RequeuePublication(ctx, alice, cPerm.Record.JobID(), "nope"); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("non-operator T9 pub requeue err = %v, want ErrForbidden", err)
	}
	// Permanent non-retryable failure is rejected as ineligible by T9!
	if _, err := reqSvc.RequeuePublication(ctx, op, cPerm.Record.JobID(), "ineligible"); !errors.Is(err, application.ErrInvalidState) {
		t.Fatalf("permanent failure T9 pub requeue err = %v, want ErrInvalidState", err)
	}

	// Exhaust a retryable failure on claimsB[2] (attempt == max_attempts) -> PUBLISH_FAILED (retryable=true) -> T9 succeeds!
	cRetryExh := claimsB[2]
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.publications SET attempt_total = max_attempts, generation_attempt = max_attempts WHERE event_id=$1`, cRetryExh.Record.EventID().String())
	exhRes, err := store.RecordPublicationFailure(ctx, application.PublicationFailureCommit{
		EventID: cRetryExh.Record.EventID(), JobID: cRetryExh.Record.JobID(),
		LeaseOwner: cRetryExh.LeaseOwner, LeaseFence: cRetryExh.LeaseFence,
		Retryable: true, FailureCode: "KAFKA_BROKER_UNAVAILABLE", Reason: "outage exhausted",
	})
	if err != nil || !exhRes.Terminal || exhRes.JobState != domain.JobStatePublishFailed {
		t.Fatalf("T8 exhausted retryable fail = (%+v, %v)", exhRes, err)
	}
	capSnap, _ = store.GetCapacity(ctx)
	if capSnap.ActiveJobs != 3 {
		t.Fatalf("active_jobs after second T8 terminal = %d, want 3", capSnap.ActiveJobs)
	}

	reqSnap, err := reqSvc.RequeuePublication(ctx, op, cRetryExh.Record.JobID(), "broker recovered")
	if err != nil || reqSnap.Status != domain.JobStatePublishRetrying {
		t.Fatalf("authorized T9 pub requeue = (%+v, %v)", reqSnap, err)
	}
	var pubGen, pubGenAtt int
	var pubEvtID string
	_ = migPool.QueryRow(ctx, `SELECT event_id, generation, generation_attempt FROM eventworks.publications WHERE job_id=$1`, cRetryExh.Record.JobID().String()).Scan(&pubEvtID, &pubGen, &pubGenAtt)
	if pubEvtID != cRetryExh.Record.EventID().String() || pubGen != 2 || pubGenAtt != 0 {
		t.Fatalf("after T9 pub requeue: evt=%s gen=%d genAtt=%d", pubEvtID, pubGen, pubGenAtt)
	}
	capSnap, _ = store.GetCapacity(ctx)
	if capSnap.ActiveJobs != 4 {
		t.Fatalf("active_jobs after T9 pub requeue = %d, want 4", capSnap.ActiveJobs)
	}

	// 6. Reaper recovers cExpired (remaining budget -> RETRYING) and terminalizes exhausted claim!
	cExh := claimsB[0]
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.publications SET lease_until = clock_timestamp() - interval '5 seconds', attempt_total = max_attempts, generation_attempt = max_attempts WHERE event_id=$1`, cExh.Record.EventID().String())
	reapRes, err := store.ReapExpiredAndExhaustedPublications(ctx, 10)
	if err != nil || reapRes.RecoveredExpiredCount != 1 || reapRes.FailedExpiredCount != 1 {
		t.Fatalf("ReapExpiredAndExhaustedPublications = (%+v, %v), want recovered=1 failed=1", reapRes, err)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after reaper = (%+v, %v)", rep, err)
	}

	// 7. Extended paired-state ReconcileCapacity + shared integrity gate blocks T9 pub requeue!
	// Corrupt c0 (COMPLETED) by clearing its publication ack_offset -> paired-state mismatch!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.publications SET state = 'PENDING', ack_topic = NULL, ack_partition = NULL, ack_offset = NULL, ack_at = NULL WHERE event_id = $1`, c0.Record.EventID().String())
	if rep, err := store.ReconcileCapacity(ctx); !errors.Is(err, application.ErrCapacityDrift) || rep.Consistent {
		t.Fatalf("paired-state corruption not detected: (%+v, %v)", rep, err)
	}
	// Shared gate is now blocked across Store B too: T9 publication requeue MUST fail closed!
	reqSvcB, _ := publication.NewRequeueService(authz, storeB, storeB, storeB, 100)
	if _, err := reqSvcB.RequeuePublication(ctx, op, cExh.Record.JobID(), "blocked by gate"); !errors.Is(err, application.ErrCapacityDrift) {
		t.Fatalf("T9 pub requeue under integrity_blocked err = %v, want ErrCapacityDrift", err)
	}
	// Existing admitted work (claimsB[1]) can still drain via T7, and T7 does NOT clear integrity_blocked!
	cDrain := claimsB[1]
	if err := storeB.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
		EventID: cDrain.Record.EventID(), JobID: cDrain.Record.JobID(),
		LeaseOwner: cDrain.LeaseOwner, LeaseFence: cDrain.LeaseFence,
		Receipt: application.PublishReceipt{Topic: cDrain.Record.Topic(), Partition: 0, Offset: 202, AckedAt: time.Now().UTC()},
	}); err != nil {
		t.Fatalf("existing work drain T7 under integrity_blocked failed: %v", err)
	}
	capAfterDrain, _ := storeB.GetCapacity(ctx)
	if !capAfterDrain.IntegrityBlocked {
		t.Fatalf("T7 unexpectedly cleared capacity.integrity_blocked!")
	}
	_ = jobIDs
}

// TestPostgresF05PairedStateAndArtifactIntegrity verifies exact paired-state
// reconciliation (PUBLISH_PENDING vs PUBLISH_RETRYING), receipt topic matching,
// and fail-closed rejection of malformed persisted publication artifacts (F05).
func TestPostgresF05PairedStateAndArtifactIntegrity(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	jobIDs := seedPublishPendingJobs(t, ctx, store, 4)

	// 1. PUBLISH_PENDING paired with publication state RETRYING -> drift detected & T6 skips it!
	t.Run("publish_pending_paired_with_retrying_rejected", func(t *testing.T) {
		_, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET state = 'RETRYING' WHERE job_id = $1`, jobIDs[0].String())
		if err != nil {
			t.Fatal(err)
		}
		rep, err := store.ReconcileCapacity(ctx)
		if !errors.Is(err, application.ErrCapacityDrift) || rep.Consistent || rep.PerJobMismatchCount < 1 {
			t.Fatalf("PUBLISH_PENDING+RETRYING not detected: rep=%+v err=%v", rep, err)
		}
		// Restore cleanly.
		_, _ = migPool.Exec(ctx, `UPDATE eventworks.publications SET state = 'PENDING' WHERE job_id = $1`, jobIDs[0].String())
		if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
			t.Fatalf("restore failed: (%+v, %v)", rep, err)
		}
	})

	// 2. PUBLISH_RETRYING paired with publication state PENDING -> drift detected!
	t.Run("publish_retrying_paired_with_pending_rejected", func(t *testing.T) {
		_, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET status = 'PUBLISH_RETRYING' WHERE id = $1`, jobIDs[1].String())
		if err != nil {
			t.Fatal(err)
		}
		rep, err := store.ReconcileCapacity(ctx)
		if !errors.Is(err, application.ErrCapacityDrift) || rep.Consistent || rep.PerJobMismatchCount < 1 {
			t.Fatalf("PUBLISH_RETRYING+PENDING not detected: rep=%+v err=%v", rep, err)
		}
		_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET status = 'PUBLISH_PENDING' WHERE id = $1`, jobIDs[1].String())
		if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
			t.Fatalf("restore failed: (%+v, %v)", rep, err)
		}
	})

	// 3. COMPLETED + ACKED where ack_topic != stored topic -> drift detected!
	t.Run("acked_receipt_topic_mismatch_rejected", func(t *testing.T) {
		claims, err := store.ClaimPublications(ctx, "relay-f05", 1, 30*time.Second)
		if err != nil || len(claims) != 1 {
			t.Fatalf("claim for ack_topic mismatch: (%d, %v)", len(claims), err)
		}
		c := claims[0]
		if err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
			EventID: c.Record.EventID(), JobID: c.Record.JobID(),
			LeaseOwner: c.LeaseOwner, LeaseFence: c.LeaseFence,
			Receipt: application.PublishReceipt{Topic: c.Record.Topic(), Partition: 0, Offset: 1, AckedAt: time.Now().UTC()},
		}); err != nil {
			t.Fatal(err)
		}
		_, err = migPool.Exec(ctx, `UPDATE eventworks.publications SET ack_topic = 'other.wrong.topic' WHERE event_id = $1`, c.Record.EventID().String())
		if err != nil {
			t.Fatal(err)
		}
		rep, err := store.ReconcileCapacity(ctx)
		if !errors.Is(err, application.ErrCapacityDrift) || rep.Consistent || rep.PerJobMismatchCount < 1 {
			t.Fatalf("ack_topic != topic not detected: rep=%+v err=%v", rep, err)
		}
		_, _ = migPool.Exec(ctx, `UPDATE eventworks.publications SET ack_topic = topic WHERE event_id = $1`, c.Record.EventID().String())
		if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
			t.Fatalf("restore ack_topic failed: (%+v, %v)", rep, err)
		}
	})

	// 4. Corrupt persisted publication value_bytes (mismatched event_id in JSON) -> T6 fails closed without claiming!
	t.Run("corrupt_publication_artifact_rejected_before_claim", func(t *testing.T) {
		// Find remaining PENDING publication and corrupt its value_bytes (preserving length in committed_bytes so only artifact is corrupt).
		var targetJob, targetEvt string
		if err := migPool.QueryRow(ctx, `SELECT job_id, event_id FROM eventworks.publications WHERE state = 'PENDING' ORDER BY next_at, created_at, event_id LIMIT 1`).Scan(&targetJob, &targetEvt); err != nil {
			t.Fatal(err)
		}
		badPayload := []byte(`{"event_id":"wrong_evt_id","job_id":"wrong_job_id"}`)
		_, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, targetEvt, badPayload)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.ClaimPublications(ctx, "relay-f05-corrupt", 1, 30*time.Second); !errors.Is(err, application.ErrInvalidState) {
			t.Fatalf("ClaimPublications on corrupt artifact err = %v, want ErrInvalidState", err)
		}
		// Verify publication stayed PENDING (zero partial claim mutation!).
		var st string
		_ = migPool.QueryRow(ctx, `SELECT state FROM eventworks.publications WHERE event_id = $1`, targetEvt).Scan(&st)
		if st != "PENDING" {
			t.Fatalf("corrupt artifact state mutated to %s, want PENDING", st)
		}
		_ = targetJob
	})
}

// TestPostgresF08RenewalLockWaitAndLastAttemptSuccess verifies post-lock
// RenewPublicationLease expiry rejection and final permitted publication attempt success (F08).
func TestPostgresF08RenewalLockWaitAndLastAttemptSuccess(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	_ = seedPublishPendingJobs(t, ctx, store, 2)

	// 1. Renewal lock-wait crossing lease_until expiry MUST be rejected with ErrStaleLease!
	t.Run("renewal_lock_wait_crossing_expiry_rejected", func(t *testing.T) {
		claims, err := store.ClaimPublications(ctx, "relay-lockwait", 1, 400*time.Millisecond)
		if err != nil || len(claims) != 1 {
			t.Fatalf("claim for lock-wait: (%d, %v)", len(claims), err)
		}
		c := claims[0]

		// Hold FOR UPDATE on the publication row in a separate migrator TX until after lease expires!
		tx, err := migPool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var locked string
		if err := tx.QueryRow(ctx, `SELECT event_id FROM eventworks.publications WHERE event_id = $1 FOR UPDATE`, c.Record.EventID().String()).Scan(&locked); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		renewErrCh := make(chan error, 1)
		go func() {
			_, rErr := store.RenewPublicationLease(ctx, c.Record.EventID(), c.Record.JobID(), c.LeaseOwner, c.LeaseFence, 30*time.Second)
			renewErrCh <- rErr
		}()
		// Hold lock past the 400ms lease expiration, then release.
		time.Sleep(550 * time.Millisecond)
		_ = tx.Rollback(ctx)

		if rErr := <-renewErrCh; !errors.Is(rErr, application.ErrStaleLease) {
			t.Fatalf("RenewPublicationLease after lock-wait expiry = %v, want ErrStaleLease", rErr)
		}
	})

	// 2. Last permitted publication attempt (attempt == max_attempts == 3) succeeds cleanly!
	t.Run("last_permitted_publication_attempt_succeeds", func(t *testing.T) {
		claims, err := store.ClaimPublications(ctx, "relay-last", 1, 30*time.Second)
		if err != nil || len(claims) != 1 {
			t.Fatalf("claim attempt 1: (%d, %v)", len(claims), err)
		}
		c := claims[0]
		// Fail attempts 1 and 2 transiently with zero backoff; max_attempts is 3.
		for att := 1; att < c.MaxAttempts; att++ {
			res, err := store.RecordPublicationFailure(ctx, application.PublicationFailureCommit{
				EventID: c.Record.EventID(), JobID: c.Record.JobID(),
				LeaseOwner: c.LeaseOwner, LeaseFence: c.LeaseFence,
				Retryable: true, FailureCode: "KAFKA_BROKER_UNAVAILABLE", Backoff: 0, Reason: "transient",
			})
			if err != nil || res.Terminal || res.PublicationState != domain.PublicationStateRetrying {
				t.Fatalf("attempt %d transient failure = (%+v, %v)", att, res, err)
			}
			nextClaims, err := store.ClaimPublications(ctx, "relay-last", 1, 30*time.Second)
			if err != nil || len(nextClaims) != 1 {
				t.Fatalf("reclaim for attempt %d = (%d, %v)", att+1, len(nextClaims), err)
			}
			c = nextClaims[0]
		}
		if c.GenerationAttempt != c.MaxAttempts {
			t.Fatalf("final claim attempt = %d, want max_attempts=%d", c.GenerationAttempt, c.MaxAttempts)
		}
		// Final permitted attempt commits T7 successfully!
		if err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
			EventID: c.Record.EventID(), JobID: c.Record.JobID(),
			LeaseOwner: c.LeaseOwner, LeaseFence: c.LeaseFence,
			Receipt: application.PublishReceipt{Topic: c.Record.Topic(), Partition: 0, Offset: 99, AckedAt: time.Now().UTC()},
		}); err != nil {
			t.Fatalf("final permitted attempt T7 commit failed: %v", err)
		}
		var jobSt, pubSt string
		_ = migPool.QueryRow(ctx, `SELECT j.status, p.state FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id = j.id WHERE j.id = $1`, c.Record.JobID().String()).Scan(&jobSt, &pubSt)
		if jobSt != "COMPLETED" || pubSt != "ACKED" {
			t.Fatalf("final attempt state = (%s, %s), want (COMPLETED, ACKED)", jobSt, pubSt)
		}
	})
}
