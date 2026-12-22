package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/application/publication"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/passthrough"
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
	if _, err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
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
			_, err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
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
	// F04-A: Backdate receipt0.AckedAt by 30s so broker ACK timestamp is intentionally distinct
	// from the DB-persisted COMPLETED job_history.at timestamp!
	receipt0.AckedAt = time.Now().UTC().Add(-30 * time.Second)
	store.SetFaultHooks(&postgres.FaultHooks{
		AfterT7CommitAmbiguous: func(context.Context) error { return errors.New("drop after commit") },
	})
	_, err = store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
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
	var dbCompletedAt time.Time
	if err := migPool.QueryRow(ctx, `SELECT at FROM eventworks.job_history WHERE job_id = $1 AND transition = 'COMPLETED' ORDER BY id DESC LIMIT 1`, c0.Record.JobID().String()).Scan(&dbCompletedAt); err != nil {
		t.Fatalf("query COMPLETED history timestamp: %v", err)
	}
	if !recSame.CompletedAt.Equal(dbCompletedAt.UTC()) || recSame.CompletedAt.Sub(recSame.Receipt.AckedAt) < 20*time.Second {
		t.Fatalf("F04-A ReconcilePublicationReceipt CompletedAt=%v db=%v ackAt=%v, want exact DB COMPLETED timestamp distinct from broker AckedAt",
			recSame.CompletedAt, dbCompletedAt.UTC(), recSame.Receipt.AckedAt)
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
	if _, err := storeB.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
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
		if _, err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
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

	// 4. F05/F12: Corrupt persisted publication value_bytes -> NEVER claimed, isolated cleanly,
	// shared integrity gate durably latched, immutable bytes preserved untouched, AND unrelated
	// healthy publications in mixed or subsequent batches remain claimable without poisoning!
	t.Run("corrupt_publication_artifact_isolated_without_poisoning_healthy_batch", func(t *testing.T) {
		// Pick the 2 oldest remaining PENDING publications: corrupt #1, keep #2 healthy.
		rows, err := migPool.Query(ctx, `SELECT job_id, event_id FROM eventworks.publications WHERE state = 'PENDING' ORDER BY next_at, created_at, event_id LIMIT 2`)
		if err != nil {
			t.Fatal(err)
		}
		var jobs, evts []string
		for rows.Next() {
			var j, e string
			if err := rows.Scan(&j, &e); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			jobs = append(jobs, j)
			evts = append(evts, e)
		}
		rows.Close()
		if len(evts) < 2 {
			t.Fatalf("need at least 2 pending publications, got %d", len(evts))
		}
		corruptJob, corruptEvt := jobs[0], evts[0]
		healthyJob, healthyEvt := jobs[1], evts[1]

		badPayload := []byte(`{"event_id":"wrong_evt_id","job_id":"wrong_job_id"}`)
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, corruptEvt, badPayload); err != nil {
			t.Fatal(err)
		}

		// Mixed batch (limit=2): corrupt row MUST NOT poison healthy row!
		claims, err := store.ClaimPublications(ctx, "relay-f12-mixed", 2, 30*time.Second)
		if err != nil {
			t.Fatalf("mixed-batch ClaimPublications failed (corrupt row poisoned healthy batch): %v", err)
		}
		if len(claims) != 1 || claims[0].Record.EventID().String() != healthyEvt || claims[0].Record.JobID().String() != healthyJob {
			t.Fatalf("mixed-batch claims = %+v, want ONLY healthy (%s, %s)", claims, healthyEvt, healthyJob)
		}

		// Verify corrupt row is now FAILED / PUBLISH_FAILED (CORRUPT_PUBLICATION_ARTIFACT, retryable=false)
		// with exact immutable value_bytes untouched and shared capacity.integrity_blocked=TRUE!
		var pState, jState, failCode string
		var failRetryable bool
		var storedVal []byte
		if err := migPool.QueryRow(ctx, `
			SELECT p.state, j.status, p.failure_code, p.failure_retryable, p.value_bytes
			  FROM eventworks.publications p JOIN eventworks.jobs j ON j.id = p.job_id
			 WHERE p.event_id = $1`, corruptEvt,
		).Scan(&pState, &jState, &failCode, &failRetryable, &storedVal); err != nil {
			t.Fatal(err)
		}
		if pState != "FAILED" || jState != "PUBLISH_FAILED" || failCode != "CORRUPT_PUBLICATION_ARTIFACT" || failRetryable {
			t.Fatalf("corrupt row state = (%s, %s, %s, retryable=%t), want (FAILED, PUBLISH_FAILED, CORRUPT_PUBLICATION_ARTIFACT, false)", pState, jState, failCode, failRetryable)
		}
		if !bytes.Equal(storedVal, badPayload) {
			t.Fatalf("corrupt publication value_bytes was mutated!")
		}
		capSnap, err := store.GetCapacity(ctx)
		if err != nil || !capSnap.IntegrityBlocked {
			t.Fatalf("shared capacity.integrity_blocked MUST be durably TRUE after corrupt isolation: snap=%+v err=%v", capSnap, err)
		}

		// Healthy publication completes T7 cleanly while integrity_blocked remains TRUE!
		if _, err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
			EventID: claims[0].Record.EventID(), JobID: claims[0].Record.JobID(),
			LeaseOwner: claims[0].LeaseOwner, LeaseFence: claims[0].LeaseFence,
			Receipt: application.PublishReceipt{Topic: claims[0].Record.Topic(), Partition: 0, Offset: 9, AckedAt: time.Now().UTC()},
		}); err != nil {
			t.Fatalf("healthy T7 after corrupt isolation failed: %v", err)
		}

		// Operator T9 requeue on corrupt publication MUST be rejected!
		opsKey, _ := application.NewPrincipalKey("https://idp.test", "ops-1")
		cJobID, _ := domain.ParseJobID(corruptJob)
		if _, err := store.RequeuePublication(ctx, application.PublicationRequeueRequest{
			JobID: cJobID, Actor: opsKey, Reason: "should reject corrupt", NewDeadline: 600 * time.Second, MaxActiveJobs: 100,
		}); err == nil {
			t.Fatal("expected RequeuePublication on CORRUPT_PUBLICATION_ARTIFACT to be rejected")
		}

		// ReconcileCapacity MUST refuse to clear integrity_blocked while CORRUPT_PUBLICATION_ARTIFACT remains unrepaired!
		if rep, err := store.ReconcileCapacity(ctx); !errors.Is(err, application.ErrCapacityDrift) || rep.Consistent || !rep.Persisted.IntegrityBlocked {
			t.Fatalf("ReconcileCapacity must keep integrity_blocked TRUE while corrupt artifact exists: rep=%+v err=%v", rep, err)
		}
	})

	// 5. F12: Corrupt-only batch isolates the row, latches integrity_blocked, and returns ErrInvalidState.
	t.Run("corrupt_only_batch_isolates_and_returns_invalid_state", func(t *testing.T) {
		var targetEvt string
		if err := migPool.QueryRow(ctx, `SELECT event_id FROM eventworks.publications WHERE state = 'PENDING' LIMIT 1`).Scan(&targetEvt); err != nil {
			t.Fatal(err)
		}
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, targetEvt, []byte(`{not-valid-json`)); err != nil {
			t.Fatal(err)
		}
		if claims, err := store.ClaimPublications(ctx, "relay-f12-only", 1, 30*time.Second); !errors.Is(err, application.ErrInvalidState) || len(claims) != 0 {
			t.Fatalf("corrupt-only ClaimPublications = (%d, %v), want (0, ErrInvalidState)", len(claims), err)
		}
		var pState string
		_ = migPool.QueryRow(ctx, `SELECT state FROM eventworks.publications WHERE event_id = $1`, targetEvt).Scan(&pState)
		if pState != "FAILED" {
			t.Fatalf("corrupt-only row state = %s, want FAILED", pState)
		}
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
		if _, err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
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

// TestPostgresF09ConfigSetFencingAndScopedClaimEligibility verifies all Decision R /
// F09 real PostgreSQL configuration-set fencing, stale running instance admission
// rejection, historical replay preservation, cross-generation T4/T7 completion, and
// scoped T2/T6 claim eligibility invariants.
func TestPostgresF09ConfigSetFencingAndScopedClaimEligibility(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	storeB, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open storeB: %v", err)
	}
	defer storeB.Close()

	makeSnapWith := func(pipe, rev string, proc domain.ProcessorKey, topic string) application.PipelineRevisionSnapshot {
		s := makeTransformSnapshot(t, pipe, rev, 3, 120*time.Second)
		s.Processor = proc
		s.Topic = topic
		if proc == passthrough.Key() {
			s.OutputSchemaID = "pt-out-v1"
			s.OutputSchemaBytes = []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["entity_id","value"]}`)
		}
		fin, fErr := s.Finalize()
		if fErr != nil {
			t.Fatalf("Finalize(%s/%s): %v", pipe, rev, fErr)
		}
		return fin
	}

	pipeA1 := makeSnapWith("pipe-a", "1", transform.Key(), "eventworks.test.topic.a")
	pipeA2 := makeSnapWith("pipe-a", "2", transform.Key(), "eventworks.test.topic.a")
	pipeB1 := makeSnapWith("pipe-b", "1", passthrough.Key(), "eventworks.test.topic.b")
	pipeC1 := makeSnapWith("pipe-c", "1", transform.Key(), "eventworks.test.topic.a")

	// 1. Concurrent initial publication on EMPTY activation table with conflicting gen-1 sets!
	// Singleton config_activation_state lock serializes both: exactly ONE wins, the other gets ErrRevisionConflict.
	gen1SetA := []application.PipelineActivationEntry{
		{Snapshot: pipeA1, Enabled: true},
		{Snapshot: pipeB1, Enabled: true},
	}
	gen1SetConflict := []application.PipelineActivationEntry{
		{Snapshot: pipeA1, Enabled: true},
	}
	var wg sync.WaitGroup
	var err1, err2 error
	wg.Add(2)
	go func() {
		defer wg.Done()
		err1 = store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{Generation: 1, Entries: gen1SetA})
	}()
	go func() {
		defer wg.Done()
		err2 = storeB.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{Generation: 1, Entries: gen1SetConflict})
	}()
	wg.Wait()
	if (err1 == nil && err2 == nil) || (err1 != nil && err2 != nil) {
		t.Fatalf("concurrent conflicting initial publication: err1=%v err2=%v, want exactly 1 winner and 1 conflict", err1, err2)
	}
	if err1 != nil && !errors.Is(err1, application.ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict for loser err1, got %v", err1)
	}
	if err2 != nil && !errors.Is(err2, application.ErrRevisionConflict) {
		t.Fatalf("expected ErrRevisionConflict for loser err2, got %v", err2)
	}

	// Reset cleanly to deterministic gen-1 state (pipe-a@1 enabled, pipe-b@1 enabled).
	migPool, store = resetAndMigrate(t, env)
	if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
		Generation: 1, Entries: gen1SetA,
	}); err != nil {
		t.Fatalf("sync gen 1: %v", err)
	}
	gen1Digest, err := application.ComputeActivationSetDigest(gen1SetA)
	if err != nil {
		t.Fatal(err)
	}

	// 2. Identical generation + identical digest -> idempotent restart succeeds!
	if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
		Generation: 1, Entries: gen1SetA,
	}); err != nil {
		t.Fatalf("idempotent gen-1 restart failed: %v", err)
	}

	// 3. Identical generation + conflicting digest -> ErrRevisionConflict!
	if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
		Generation: 1,
		Entries: []application.PipelineActivationEntry{
			{Snapshot: pipeA1, Enabled: false},
			{Snapshot: pipeB1, Enabled: true},
		},
	}); !errors.Is(err, application.ErrRevisionConflict) {
		t.Fatalf("same-gen conflicting digest err = %v, want ErrRevisionConflict", err)
	}

	// Seed jobs under gen-1: one on pipe-a@1 (transform, topic.a), one on pipe-b@1 (passthrough, topic.b)
	// using AdmissionService fenced to gen-1!
	authz, err := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
		"submitter": {
			Capabilities:      []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob},
			AllowAllPipelines: true,
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitGen1, err := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	admitGen1.WithConfigFence(1, gen1Digest)
	alice := makePrincipal(t, "alice", "submitter")

	bodyA := []byte(`{"entity_id":"ent-f09-a","value":11}`)
	keyA, _ := application.ParseIdempotencyKey("f09-key-a-1")
	cmdA, _ := application.NewAdmissionCommand(alice, pipeA1.Pipeline, keyA, application.ComputeBodyFingerprint(bodyA), bodyA, nil, "")
	outA, err := admitGen1.Admit(ctx, cmdA)
	if err != nil || outA.Status != application.AdmissionStatusCreated {
		t.Fatalf("gen-1 admit pipe-a = (%+v, %v)", outA, err)
	}

	// Ensure monotonic timestamp separation before creating pipeA2.
	time.Sleep(15 * time.Millisecond)

	// Advance to Generation 2:
	// - pipe-a advances to rev 2 (enabled=false -> same/new revision disabled)
	// - pipe-b REMOVED (disabled in DB, historical rev retained)
	// - pipe-c ADDED (enabled=true)
	gen2Set := []application.PipelineActivationEntry{
		{Snapshot: pipeA2, Enabled: false},
		{Snapshot: pipeC1, Enabled: true},
	}
	if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
		Generation: 2, Entries: gen2Set,
	}); err != nil {
		t.Fatalf("sync gen 2: %v", err)
	}
	st2, err := store.GetConfigActivationState(ctx)
	if err != nil || st2.Generation != 2 {
		t.Fatalf("config_activation_state after gen 2 = (%+v, %v)", st2, err)
	}

	// 4, 5, 6, 7: Lower-generation stale startup attempts MUST ALL fail with ErrRevisionConflict!
	// - Same revision enabled-flag rollback (gen 1 trying to re-enable pipe-a@1)
	// - Removed pipeline reactivation (gen 1 trying to re-enable pipe-b@1)
	// - Newly introduced pipeline disabling (gen 1 omitting pipe-c@1)
	for name, staleEntries := range map[string][]application.PipelineActivationEntry{
		"stale_gen1_full_set":          gen1SetA,
		"stale_gen1_reenable_removed":  {{Snapshot: pipeB1, Enabled: true}},
		"stale_gen1_enabled_flag_flip": {{Snapshot: pipeA2, Enabled: true}},
	} {
		if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
			Generation: 1, Entries: staleEntries,
		}); !errors.Is(err, application.ErrRevisionConflict) {
			t.Fatalf("%s err = %v, want ErrRevisionConflict", name, err)
		}
	}
	// Verify gen-2 activations untouched (pipe-a disabled@2, pipe-b disabled@1, pipe-c enabled@1).
	var aRev string
	var aEn, bEn, cEn bool
	_ = migPool.QueryRow(ctx, `SELECT active_revision, enabled FROM eventworks.pipeline_activations WHERE pipeline_id='pipe-a'`).Scan(&aRev, &aEn)
	_ = migPool.QueryRow(ctx, `SELECT enabled FROM eventworks.pipeline_activations WHERE pipeline_id='pipe-b'`).Scan(&bEn)
	_ = migPool.QueryRow(ctx, `SELECT enabled FROM eventworks.pipeline_activations WHERE pipeline_id='pipe-c'`).Scan(&cEn)
	if aRev != "2" || aEn || bEn || !cEn {
		t.Fatalf("stale attempts mutated activations: a=(%s,%t) b=%t c=%t", aRev, aEn, bEn, cEn)
	}

	// 9. Already-running stale instance (fenced to gen 1) attempting NEW admission on active pipe-c -> REJECTED!
	bodyC := []byte(`{"entity_id":"ent-f09-c","value":22}`)
	keyC, _ := application.ParseIdempotencyKey("f09-stale-new-admit")
	cmdC, _ := application.NewAdmissionCommand(alice, pipeC1.Pipeline, keyC, application.ComputeBodyFingerprint(bodyC), bodyC, nil, "")
	if _, err := admitGen1.Admit(ctx, cmdC); !errors.Is(err, application.ErrDependencyUnavailable) {
		t.Fatalf("stale running instance new admission err = %v, want ErrDependencyUnavailable", err)
	}

	// 10. Authorized historical replay (identical -> Replayed) and conflict (different -> ErrIdempotencyConflict)
	// STILL succeed cleanly under the stale running instance!
	repOut, err := admitGen1.Admit(ctx, cmdA)
	if err != nil || repOut.Status != application.AdmissionStatusReplayed || repOut.Job.JobID != outA.Job.JobID {
		t.Fatalf("historical replay under stale gen = (%+v, %v), want Replayed %s", repOut, err, outA.Job.JobID)
	}
	conflictBody := []byte(`{"entity_id":"ent-f09-a","value":999}`)
	cmdAConflict, _ := application.NewAdmissionCommand(alice, pipeA1.Pipeline, keyA, application.ComputeBodyFingerprint(conflictBody), conflictBody, nil, "")
	if _, err := admitGen1.Admit(ctx, cmdAConflict); !errors.Is(err, application.ErrIdempotencyConflict) {
		t.Fatalf("conflicting replay under stale gen err = %v, want ErrIdempotencyConflict", err)
	}

	// 8. Authorized forward-moving rollback:
	// - Gen 3 reverting pipe-a to older rev 1 WITHOUT AllowRevisionRollback -> REJECTED!
	rollbackSet := []application.PipelineActivationEntry{
		{Snapshot: pipeA1, Enabled: true},
		{Snapshot: pipeB1, Enabled: true},
	}
	if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
		Generation: 3, Entries: rollbackSet, AllowRevisionRollback: false,
	}); !errors.Is(err, application.ErrRevisionConflict) {
		t.Fatalf("gen-3 rollback without AllowRevisionRollback err = %v, want ErrRevisionConflict", err)
	}
	// - Gen 3 WITH explicit AllowRevisionRollback=true -> SUCCEEDS!
	if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
		Generation: 3, Entries: rollbackSet, AllowRevisionRollback: true,
	}); err != nil {
		t.Fatalf("authorized forward-moving gen-3 rollback failed: %v", err)
	}
	st3, _ := store.GetConfigActivationState(ctx)
	_ = migPool.QueryRow(ctx, `SELECT active_revision, enabled FROM eventworks.pipeline_activations WHERE pipeline_id='pipe-a'`).Scan(&aRev, &aEn)
	if st3.Generation != 3 || aRev != "1" || !aEn {
		t.Fatalf("after gen-3 rollback: gen=%d pipe-a=(%s,%t), want (3, 1, true)", st3.Generation, aRev, aEn)
	}

	// 11. Compatible in-flight job admitted under gen-1 completes T4 & T7 cleanly across gen 1 -> 2 -> 3!
	// Also test 12, 13, 14: Scoped T2 & T6 claim eligibility & queue head-of-line non-blocking!
	// Admit a passthrough job on pipe-b@1 (topic.b) FIRST (older timestamp), then a transform job on pipe-a@1 (topic.a) SECOND!
	gen3Digest, _ := application.ComputeActivationSetDigest(rollbackSet)
	admitGen3, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	admitGen3.WithConfigFence(3, gen3Digest)

	// Make pipe-b job oldest in queue so it sits AHEAD of pipe-a jobs!
	bodyB := []byte(`{"entity_id":"ent-f09-b","value":33}`)
	keyB, _ := application.ParseIdempotencyKey("f09-key-b-oldest")
	cmdB, _ := application.NewAdmissionCommand(alice, pipeB1.Pipeline, keyB, application.ComputeBodyFingerprint(bodyB), bodyB, nil, "")
	outB, err := admitGen3.Admit(ctx, cmdB)
	if err != nil {
		t.Fatalf("admit pipe-b: %v", err)
	}
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET next_at = now() - interval '10 seconds', created_at = now() - interval '10 seconds' WHERE id = $1`, outB.Job.JobID.String())

	// Empty eligibility sets MUST fail closed!
	if _, err := store.ClaimJobsScoped(ctx, "w-empty", 1, 30*time.Second, application.JobClaimEligibility{}); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("empty JobClaimEligibility err = %v, want ErrInvalidConfig", err)
	}
	if _, err := store.ClaimPublicationsScoped(ctx, "r-empty", 1, 30*time.Second, application.PublicationClaimEligibility{}); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("empty PublicationClaimEligibility err = %v, want ErrInvalidConfig", err)
	}

	// Transform-only worker with limit=1 MUST skip older passthrough job (outB) at head of queue
	// with ZERO attempt/fence mutation on outB, AND claim eligible transform job (outA) behind it!
	tClaims, err := store.ClaimJobsScoped(ctx, "w-transform-only", 1, 30*time.Second, application.JobClaimEligibility{
		Processors: []domain.ProcessorKey{transform.Key()},
	})
	if err != nil || len(tClaims) != 1 || tClaims[0].JobID != outA.Job.JobID {
		t.Fatalf("scoped transform ClaimJobs = (%+v, %v), want ONLY eligible %s behind incompatible %s", tClaims, err, outA.Job.JobID, outB.Job.JobID)
	}
	var bAtt int
	var bFence int64
	var bStatus string
	_ = migPool.QueryRow(ctx, `SELECT status, process_attempt_total, lease_fence FROM eventworks.jobs WHERE id=$1`, outB.Job.JobID.String()).Scan(&bStatus, &bAtt, &bFence)
	if bStatus != "ACCEPTED" || bAtt != 0 || bFence != 0 {
		t.Fatalf("incompatible passthrough job was mutated: status=%s att=%d fence=%d", bStatus, bAtt, bFence)
	}

	// Process both jobs into PUBLISH_PENDING (outB on topic.b, outA on topic.a):
	// First finish T4 for outA (admitted under gen-1, completing under gen-3 -> proves cross-generation T4 works!).
	regFull, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: transform.Key(), Processor: transform.New()},
		{Key: passthrough.Key(), Processor: passthrough.New()},
	})
	wpFull, _ := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "w-transform-only", WorkerSlots: 1, ClaimBatchSize: 1,
		PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		MaxLogicalBytes:     512 << 20,
		RequireScopedClaims: true,
		ClaimEligibility:    application.JobClaimEligibility{Processors: regFull.SupportedKeys()},
	}, store, store, regFull, compiler)
	if err := wpFull.ProcessClaim(ctx, tClaims[0]); err != nil {
		t.Fatalf("cross-generation T4 ProcessClaim failed: %v", err)
	}
	// Now process outB using passthrough-scoped claim.
	ptClaims, err := store.ClaimJobsScoped(ctx, "w-pt-only", 1, 30*time.Second, application.JobClaimEligibility{
		Processors: []domain.ProcessorKey{passthrough.Key()},
	})
	if err != nil || len(ptClaims) != 1 || ptClaims[0].JobID != outB.Job.JobID {
		t.Fatalf("scoped passthrough ClaimJobs = (%+v, %v), want %s", ptClaims, err, outB.Job.JobID)
	}
	if err := wpFull.ProcessClaim(ctx, ptClaims[0]); err != nil {
		t.Fatalf("passthrough ProcessClaim failed: %v", err)
	}

	// Make outB's publication (topic.b) oldest in queue, AHEAD of outA's publication (topic.a)!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.publications SET next_at = now() - interval '10 seconds', created_at = now() - interval '10 seconds' WHERE job_id = $1`, outB.Job.JobID.String())

	// Topic-A-only relay with limit=1 MUST skip topic.b publication (zero attempt/fence mutation!)
	// AND claim eligible topic.a publication behind it!
	pClaimsA, err := store.ClaimPublicationsScoped(ctx, "relay-topic-a", 1, 30*time.Second, application.PublicationClaimEligibility{
		AllowedTopics: []string{"eventworks.test.topic.a"},
	})
	if err != nil || len(pClaimsA) != 1 || pClaimsA[0].Record.JobID() != outA.Job.JobID {
		t.Fatalf("scoped topic.a ClaimPublications = (%+v, %v), want ONLY %s", pClaimsA, err, outA.Job.JobID)
	}
	var pubBState string
	var pubBAtt int
	var pubBFence int64
	_ = migPool.QueryRow(ctx, `SELECT state, attempt_total, lease_fence FROM eventworks.publications WHERE job_id=$1`, outB.Job.JobID.String()).Scan(&pubBState, &pubBAtt, &pubBFence)
	if pubBState != "PENDING" || pubBAtt != 0 || pubBFence != 0 {
		t.Fatalf("incompatible topic.b publication was mutated: state=%s att=%d fence=%d", pubBState, pubBAtt, pubBFence)
	}

	// Advance config generation to 4 BEFORE committing T7 for outA -> proves T7 lease ownership
	// is independent of config_generation advances!
	if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
		Generation: 4, Entries: []application.PipelineActivationEntry{{Snapshot: pipeC1, Enabled: true}},
	}); err != nil {
		t.Fatalf("sync gen 4 during in-flight T7: %v", err)
	}
	if _, err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
		EventID: pClaimsA[0].Record.EventID(), JobID: pClaimsA[0].Record.JobID(),
		LeaseOwner: pClaimsA[0].LeaseOwner, LeaseFence: pClaimsA[0].LeaseFence,
		Receipt: application.PublishReceipt{Topic: pClaimsA[0].Record.Topic(), Partition: 0, Offset: 10, AckedAt: time.Now().UTC()},
	}); err != nil {
		t.Fatalf("cross-generation T7 CommitPublicationReceipt failed: %v", err)
	}

	// Verify capacity accounting remains 100% consistent (active_jobs == 1 for outB still PUBLISH_PENDING).
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent || rep.Persisted.ActiveJobs != 1 {
		t.Fatalf("ReconcileCapacity after F09 tests = (%+v, %v), want consistent active_jobs=1", rep, err)
	}
}

// TestPostgresF13CorruptPublicationIsolationOutcomes verifies all F13 corrupt
// publication isolation error/outcome invariants against real PostgreSQL:
//   - Mixed & corrupt-only confirmed isolation (atomic failure, history, capacity, gate).
//   - Real PostgreSQL lock timeout on capacity (SQLSTATE 55P03) during isolation:
//     healthy claims remain owned & complete T7; no false gate-latched claim; retry isolates cleanly.
//   - Controlled SQL failure after integrity_blocked UPDATE before commit: atomic rollback.
//   - Simulated ambiguous isolation commit ack: reconciled when DB readable, explicit
//     ErrAmbiguousCommit when reconciliation fails, healthy claims preserved, never double-decremented.
//   - RelayPool.ProcessOnce dispatches healthy claims to publisher while never handing corrupt
//     records to publisher and still returning the truthful isolation error.
func TestPostgresF13CorruptPublicationIsolationOutcomes(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()

	// Helper to fetch oldest N PENDING (job_id, event_id) pairs.
	oldestPending := func(t *testing.T, migPool *pgxpool.Pool, n int) ([]string, []string) {
		t.Helper()
		rows, err := migPool.Query(ctx, `SELECT job_id, event_id FROM eventworks.publications WHERE state = 'PENDING' ORDER BY next_at, created_at, event_id LIMIT $1`, n)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var jobs, evts []string
		for rows.Next() {
			var j, e string
			if err := rows.Scan(&j, &e); err != nil {
				t.Fatal(err)
			}
			jobs = append(jobs, j)
			evts = append(evts, e)
		}
		if len(evts) < n {
			t.Fatalf("wanted %d pending publications, got %d", n, len(evts))
		}
		return jobs, evts
	}

	// 1. Real PostgreSQL lock timeout during mixed-batch corrupt isolation (NO fault hook — actual DB lock contention!):
	//    Committed healthy claim MUST remain returned and complete T7, isolation error MUST be surfaced,
	//    integrity_blocked MUST stay FALSE, corrupt row MUST stay PENDING with untouched bytes, and
	//    subsequent retry after lock release MUST isolate cleanly without double-decrement!
	t.Run("real_pg_lock_timeout_preserves_healthy_claim_and_reports_rollback", func(t *testing.T) {
		migPool, store := resetAndMigrate(t, env)
		_ = seedPublishPendingJobs(t, ctx, store, 2)

		jobs, evts := oldestPending(t, migPool, 2)
		corruptJob, corruptEvt := jobs[0], evts[0]
		healthyJob, healthyEvt := jobs[1], evts[1]
		// Open short-lock-timeout runtime store BEFORE injecting storage corruption (matching a running instance).
		shortCfg := testPGConfig(env.runtimeDSN)
		shortCfg.LockTimeout = 150 * time.Millisecond
		shortStore, err := postgres.NewStore(ctx, shortCfg)
		if err != nil {
			t.Fatal(err)
		}
		defer shortStore.Close()

		badBytes := []byte(`{"event_id":"corrupt_mismatch","job_id":"corrupt_job"}`)
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, corruptEvt, badBytes); err != nil {
			t.Fatal(err)
		}

		// Acquire real PostgreSQL lock on capacity (id=1) on a separate transaction!
		blockerTx, err := migPool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer blockerTx.Rollback(ctx)
		var dummy int64
		if err := blockerTx.QueryRow(ctx, `SELECT active_jobs FROM eventworks.capacity WHERE id = 1 FOR UPDATE`).Scan(&dummy); err != nil {
			t.Fatal(err)
		}

		// Mixed batch (limit=2): Tx 1 locks jobs->publications (unblocked by capacity lock) and commits healthyEvt;
		// Tx 2 (isolateCorruptPublication) hits REAL PostgreSQL lock_timeout on capacity (id=1) and rolls back!
		claims, claimErr := shortStore.ClaimPublications(ctx, "relay-f13-lock", 2, 30*time.Second)
		if claimErr == nil {
			t.Fatal("expected non-nil isolation rollback error on real PG lock timeout")
		}
		if errors.Is(claimErr, application.ErrAmbiguousCommit) {
			t.Fatalf("confirmed PG lock timeout rollback must NOT be misclassified as ErrAmbiguousCommit: %v", claimErr)
		}
		if strings.Contains(claimErr.Error(), "confirmed isolated") || strings.Contains(claimErr.Error(), "gate latched") {
			t.Fatalf("failed isolation error falsely claimed isolation/gate latch: %v", claimErr)
		}
		if len(claims) != 1 || claims[0].Record.EventID().String() != healthyEvt || claims[0].Record.JobID().String() != healthyJob {
			t.Fatalf("F13 committed healthy claim was lost/stranded on isolation failure! claims=%+v want %s", claims, healthyEvt)
		}

		// Release the blocking capacity lock and inspect DB state BEFORE retry.
		_ = blockerTx.Rollback(ctx)

		var pState, jState string
		var storedVal []byte
		_ = migPool.QueryRow(ctx, `SELECT p.state, j.status, p.value_bytes FROM eventworks.publications p JOIN eventworks.jobs j ON j.id=p.job_id WHERE p.event_id=$1`, corruptEvt).Scan(&pState, &jState, &storedVal)
		if pState != "PENDING" || jState != "PUBLISH_PENDING" || !bytes.Equal(storedVal, badBytes) {
			t.Fatalf("after rolled-back isolation: state=(%s,%s) bytesMatch=%t, want (PENDING, PUBLISH_PENDING, true)", pState, jState, bytes.Equal(storedVal, badBytes))
		}
		capMid, _ := store.GetCapacity(ctx)
		if capMid.IntegrityBlocked || capMid.ActiveJobs != 2 {
			t.Fatalf("after rolled-back isolation: integrity_blocked=%t active_jobs=%d, want (false, 2)", capMid.IntegrityBlocked, capMid.ActiveJobs)
		}

		// Committed healthy claim STILL holds valid ownership and completes T7 cleanly!
		if _, err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
			EventID: claims[0].Record.EventID(), JobID: claims[0].Record.JobID(),
			LeaseOwner: claims[0].LeaseOwner, LeaseFence: claims[0].LeaseFence,
			Receipt: application.PublishReceipt{Topic: claims[0].Record.Topic(), Partition: 0, Offset: 101, AckedAt: time.Now().UTC()},
		}); err != nil {
			t.Fatalf("healthy claim T7 after sibling isolation rollback failed: %v", err)
		}

		// Subsequent claim cycle now cleanly isolates the corrupt row (no lock contention) -> ErrInvalidState (confirmed)!
		claims2, err2 := store.ClaimPublications(ctx, "relay-f13-retry", 2, 30*time.Second)
		if len(claims2) != 0 || !errors.Is(err2, application.ErrInvalidState) {
			t.Fatalf("retry isolation = (%d, %v), want (0, ErrInvalidState)", len(claims2), err2)
		}
		_ = migPool.QueryRow(ctx, `SELECT p.state, j.status, p.value_bytes FROM eventworks.publications p JOIN eventworks.jobs j ON j.id=p.job_id WHERE p.event_id=$1`, corruptEvt).Scan(&pState, &jState, &storedVal)
		capAfter, _ := store.GetCapacity(ctx)
		if pState != "FAILED" || jState != "PUBLISH_FAILED" || !bytes.Equal(storedVal, badBytes) || !capAfter.IntegrityBlocked || capAfter.ActiveJobs != 0 {
			t.Fatalf("after confirmed retry isolation: state=(%s,%s) bytesMatch=%t blocked=%t active=%d, want (FAILED, PUBLISH_FAILED, true, true, 0)",
				pState, jState, bytes.Equal(storedVal, badBytes), capAfter.IntegrityBlocked, capAfter.ActiveJobs)
		}
		_ = corruptJob
	})

	// 2. Controlled SQL fault AFTER integrity_blocked=TRUE update but BEFORE isolation commit:
	//    Atomicity MUST roll back integrity_blocked=FALSE, leave active_jobs unchanged,
	//    and NEVER report the gate as latched!
	t.Run("failure_after_gate_update_before_commit_rolls_back_atomically", func(t *testing.T) {
		migPool, store := resetAndMigrate(t, env)
		_ = seedPublishPendingJobs(t, ctx, store, 1)

		_, evts := oldestPending(t, migPool, 1)
		corruptEvt := evts[0]
		faultStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
		if err != nil {
			t.Fatal(err)
		}
		defer faultStore.Close()
		faultStore.SetFaultHooks(&postgres.FaultHooks{
			AfterCorruptGateUpdateBeforeCommit: func(context.Context) error {
				return errors.New("simulated SQL failure after integrity_blocked update before commit")
			},
		})

		badBytes := []byte(`{bad-json`)
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, corruptEvt, badBytes); err != nil {
			t.Fatal(err)
		}

		claims, err := faultStore.ClaimPublications(ctx, "relay-f13-after-gate", 1, 30*time.Second)
		if err == nil || len(claims) != 0 {
			t.Fatalf("expected rollback error and 0 claims, got (%d, %v)", len(claims), err)
		}
		if errors.Is(err, application.ErrInvalidState) || errors.Is(err, application.ErrAmbiguousCommit) {
			t.Fatalf("pre-commit SQL failure must report rollback, not confirmed ErrInvalidState or ErrAmbiguousCommit: %v", err)
		}
		capSnap, _ := store.GetCapacity(ctx)
		var pState string
		var histCnt int
		_ = migPool.QueryRow(ctx, `SELECT state FROM eventworks.publications WHERE event_id=$1`, corruptEvt).Scan(&pState)
		_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.job_history WHERE event_id=$1 AND reason='corrupt_immutable_publication_isolated'`, corruptEvt).Scan(&histCnt)
		if capSnap.IntegrityBlocked || capSnap.ActiveJobs != 1 || pState != "PENDING" || histCnt != 0 {
			t.Fatalf("gate/state leaked across rolled-back TX: blocked=%t active=%d state=%s hist=%d",
				capSnap.IntegrityBlocked, capSnap.ActiveJobs, pState, histCnt)
		}
	})

	// 3. Simulated ambiguous isolation commit acknowledgement:
	//    (a) When DB is readable, reconciliation confirms durable isolation without false rollback or double-decrement.
	//    (b) When reconciliation also fails, returns ErrAmbiguousCommit (NEVER claiming gate latched!) AND preserves healthy claims.
	t.Run("simulated_ambiguous_isolation_commit_reconciled_and_unconfirmed", func(t *testing.T) {
		// (a) Ambiguous commit ack -> reconciliation confirms committed isolation cleanly!
		migPool, store := resetAndMigrate(t, env)
		_ = seedPublishPendingJobs(t, ctx, store, 2)
		_, evts := oldestPending(t, migPool, 2)
		corruptEvt, healthyEvt := evts[0], evts[1]
		ambigOKStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
		if err != nil {
			t.Fatal(err)
		}
		defer ambigOKStore.Close()
		ambigOKStore.SetFaultHooks(&postgres.FaultHooks{
			AfterCorruptIsolationCommitAmbiguous: func(context.Context) error {
				return errors.New("simulated lost commit response")
			},
		})

		badBytes := []byte(`{"event_id":"ambig_wrong","job_id":"ambig_job"}`)
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, corruptEvt, badBytes); err != nil {
			t.Fatal(err)
		}
		claims, err := ambigOKStore.ClaimPublications(ctx, "relay-f13-ambig-ok", 2, 30*time.Second)
		if err != nil || len(claims) != 1 || claims[0].Record.EventID().String() != healthyEvt {
			t.Fatalf("ambiguous commit reconciled cleanly should return healthy claim & nil err; got (%d, %v)", len(claims), err)
		}
		capA, _ := store.GetCapacity(ctx)
		if !capA.IntegrityBlocked || capA.ActiveJobs != 1 {
			t.Fatalf("after reconciled ambiguous isolation: blocked=%t active=%d, want (true, 1)", capA.IntegrityBlocked, capA.ActiveJobs)
		}
		// Complete healthy T7 -> active_jobs == 0.
		if _, err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
			EventID: claims[0].Record.EventID(), JobID: claims[0].Record.JobID(),
			LeaseOwner: claims[0].LeaseOwner, LeaseFence: claims[0].LeaseFence,
			Receipt: application.PublishReceipt{Topic: claims[0].Record.Topic(), Partition: 0, Offset: 202, AckedAt: time.Now().UTC()},
		}); err != nil {
			t.Fatal(err)
		}
		// Repeated claim attempt does NOT double-decrement active_jobs (stays 0)!
		if cAgain, errAgain := store.ClaimPublications(ctx, "relay-f13-repeat", 2, 30*time.Second); errAgain != nil || len(cAgain) != 0 {
			t.Fatalf("repeated claim after isolation = (%d, %v), want (0, nil)", len(cAgain), errAgain)
		}
		capZero, _ := store.GetCapacity(ctx)
		if capZero.ActiveJobs != 0 || !capZero.IntegrityBlocked {
			t.Fatalf("capacity after repeated attempt: active=%d blocked=%t, want (0, true)", capZero.ActiveJobs, capZero.IntegrityBlocked)
		}

		// (b) Ambiguous commit ack AND reconciliation read fails -> explicit ErrAmbiguousCommit AND healthy claim preserved!
		migPool2, store2 := resetAndMigrate(t, env)
		_ = seedPublishPendingJobs(t, ctx, store2, 2)
		_, evts2 := oldestPending(t, migPool2, 2)
		corruptEvt2, healthyEvt2 := evts2[0], evts2[1]
		ambigFailStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
		if err != nil {
			t.Fatal(err)
		}
		defer ambigFailStore.Close()
		ambigFailStore.SetFaultHooks(&postgres.FaultHooks{
			AfterCorruptIsolationCommitAmbiguous: func(context.Context) error {
				return errors.New("simulated lost commit response")
			},
			BeforeCorruptIsolationReconcile: func(context.Context) error {
				return errors.New("simulated reconciliation read unavailable")
			},
		})
		if _, err := migPool2.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, corruptEvt2, badBytes); err != nil {
			t.Fatal(err)
		}
		claims2, err2 := ambigFailStore.ClaimPublications(ctx, "relay-f13-ambig-unconf", 2, 30*time.Second)
		if !errors.Is(err2, application.ErrAmbiguousCommit) {
			t.Fatalf("unconfirmed ambiguous isolation err = %v, want ErrAmbiguousCommit", err2)
		}
		if len(claims2) != 1 || claims2[0].Record.EventID().String() != healthyEvt2 {
			t.Fatalf("unconfirmed ambiguous isolation dropped healthy claim: claims=%+v want %s", claims2, healthyEvt2)
		}
		// Healthy claim STILL completes T7 cleanly!
		if _, err := store2.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
			EventID: claims2[0].Record.EventID(), JobID: claims2[0].Record.JobID(),
			LeaseOwner: claims2[0].LeaseOwner, LeaseFence: claims2[0].LeaseFence,
			Receipt: application.PublishReceipt{Topic: claims2[0].Record.Topic(), Partition: 0, Offset: 303, AckedAt: time.Now().UTC()},
		}); err != nil {
			t.Fatalf("healthy claim T7 after unconfirmed ambiguous isolation failed: %v", err)
		}
	})

	// 4. End-to-end RelayPool.ProcessOnce with real PG mixed batch + isolation rollback:
	//    Healthy publication reaches publisher and commits T7 COMPLETED; corrupt publication
	//    NEVER reaches publisher; ProcessOnce returns (1, isolationErr) truthfully!
	t.Run("relay_pool_process_once_publishes_healthy_never_publishes_corrupt_and_returns_isolation_error", func(t *testing.T) {
		migPool, store := resetAndMigrate(t, env)
		_ = seedPublishPendingJobs(t, ctx, store, 2)
		_, evts := oldestPending(t, migPool, 2)
		corruptEvt, healthyEvt := evts[0], evts[1]
		faultStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
		if err != nil {
			t.Fatal(err)
		}
		defer faultStore.Close()
		faultStore.SetFaultHooks(&postgres.FaultHooks{
			BeforeCorruptIsolation: func(context.Context) error {
				return errors.New("simulated transient isolation failure")
			},
		})

		badBytes := []byte(`{"event_id":"never_send_to_kafka","job_id":"bad"}`)
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, corruptEvt, badBytes); err != nil {
			t.Fatal(err)
		}

		var publishedEvts []string
		pub := &recordingPublisher{
			onPublish: func(rec application.PublicationRecord) (application.PublishReceipt, error) {
				publishedEvts = append(publishedEvts, rec.EventID().String())
				return application.PublishReceipt{Topic: rec.Topic(), Partition: 0, Offset: 404, AckedAt: time.Now().UTC()}, nil
			},
		}
		relay, err := publication.NewRelayPool(publication.RelayPoolConfig{
			RelayOwner: "relay-f13-e2e", RelaySlots: 2, ClaimBatchSize: 2,
			PollInterval: 20 * time.Millisecond, DeliveryTimeout: 5 * time.Second,
			LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
			RetryBaseDelay: 0, RetryMaxDelay: 0, CommitTimeout: 2 * time.Second,
			RequireScopedClaims: true,
			ClaimEligibility:    application.PublicationClaimEligibility{AllowedTopics: []string{"eventworks.data.processed"}},
		}, faultStore, pub)
		if err != nil {
			t.Fatal(err)
		}

		n, pErr := relay.ProcessOnce(ctx)
		if n != 1 || pErr == nil {
			t.Fatalf("RelayPool.ProcessOnce = (%d, %v), want (1, non-nil isolation error)", n, pErr)
		}
		if len(publishedEvts) != 1 || publishedEvts[0] != healthyEvt {
			t.Fatalf("published events = %v, want ONLY healthy %s (corrupt %s must NEVER reach publisher)", publishedEvts, healthyEvt, corruptEvt)
		}
		var hState string
		_ = migPool.QueryRow(ctx, `SELECT state FROM eventworks.publications WHERE event_id=$1`, healthyEvt).Scan(&hState)
		if hState != "ACKED" {
			t.Fatalf("healthy publication state = %s, want ACKED", hState)
		}
	})

	// 5. F13-A: Observing unresolved active states (PENDING, RETRYING, SENDING) through an
	//    ordinary read after an uncertain commit MUST remain ambiguous (ErrAmbiguousCommit),
	//    NEVER misclassified as proven rollback or confirmed isolation/gate latch.
	t.Run("f13a_ambiguous_commit_observing_unresolved_active_state_remains_ambiguous", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			jobStatus string
			pubState  string
		}{
			{name: "pending", jobStatus: "PUBLISH_PENDING", pubState: "PENDING"},
			{name: "retrying", jobStatus: "PUBLISH_RETRYING", pubState: "RETRYING"},
			{name: "sending_expired", jobStatus: "PUBLISH_PENDING", pubState: "SENDING"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				migPool, store := resetAndMigrate(t, env)
				_ = seedPublishPendingJobs(t, ctx, store, 2)
				jobs, evts := oldestPending(t, migPool, 2)
				corruptJob, corruptEvt := jobs[0], evts[0]
				healthyEvt := evts[1]

				ambigStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
				if err != nil {
					t.Fatal(err)
				}
				defer ambigStore.Close()
				// Simulated uncertain commit outcome where the database still shows the active state.
				ambigStore.SetFaultHooks(&postgres.FaultHooks{
					AfterCorruptGateUpdateBeforeCommit: func(context.Context) error {
						return fmt.Errorf("simulated uncertain commit response: %w", application.ErrAmbiguousCommit)
					},
				})

				badBytes := []byte(`{"event_id":"f13a_unresolved","job_id":"bad"}`)
				if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, corruptEvt, badBytes); err != nil {
					t.Fatal(err)
				}
				switch tc.pubState {
				case "RETRYING":
					if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET status = 'PUBLISH_RETRYING' WHERE id = $1`, corruptJob); err != nil {
						t.Fatal(err)
					}
					if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET state = 'RETRYING', next_at = clock_timestamp() - interval '1 second' WHERE event_id = $1`, corruptEvt); err != nil {
						t.Fatal(err)
					}
				case "SENDING":
					if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET state = 'SENDING', lease_owner = 'expired-relay', lease_fence = 1, lease_until = clock_timestamp() - interval '1 second' WHERE event_id = $1`, corruptEvt); err != nil {
						t.Fatal(err)
					}
				}

				claims, claimErr := ambigStore.ClaimPublications(ctx, "relay-f13a-ambig", 2, 30*time.Second)
				if !errors.Is(claimErr, application.ErrAmbiguousCommit) {
					t.Fatalf("observing %s after uncertain commit: err = %v, want ErrAmbiguousCommit", tc.pubState, claimErr)
				}
				if strings.Contains(claimErr.Error(), "isolation rolled back") || strings.Contains(claimErr.Error(), "confirmed isolated") {
					t.Fatalf("unresolved active state %s must NOT claim rollback proven or isolation confirmed: %v", tc.pubState, claimErr)
				}
				if len(claims) != 1 || claims[0].Record.EventID().String() != healthyEvt {
					t.Fatalf("healthy claim lost during ambiguous reconciliation: claims=%+v want %s", claims, healthyEvt)
				}

				// Verify corrupt immutable bytes untouched and healthy claim still completes T7 cleanly.
				var gotBytes []byte
				_ = migPool.QueryRow(ctx, `SELECT value_bytes FROM eventworks.publications WHERE event_id=$1`, corruptEvt).Scan(&gotBytes)
				if !bytes.Equal(gotBytes, badBytes) {
					t.Fatalf("immutable bytes mutated")
				}
				if _, err := store.CommitPublicationReceipt(ctx, application.PublicationReceiptCommit{
					EventID: claims[0].Record.EventID(), JobID: claims[0].Record.JobID(),
					LeaseOwner: claims[0].LeaseOwner, LeaseFence: claims[0].LeaseFence,
					Receipt: application.PublishReceipt{Topic: claims[0].Record.Topic(), Partition: 0, Offset: 505, AckedAt: time.Now().UTC()},
				}); err != nil {
					t.Fatalf("healthy claim T7 failed: %v", err)
				}
			})
		}
	})

	// 6. F13-A: Distinguish a committed no-op isolation transaction (e.g. concurrent repair or
	//    transition to non-corrupt terminal state) from confirmed artifact isolation; confirm
	//    concurrent already-isolated CORRUPT_PUBLICATION_ARTIFACT without double-decrement.
	t.Run("f13a_noop_isolation_distinguished_from_confirmed_isolation", func(t *testing.T) {
		// (a) Row concurrently transitions to ACKED/COMPLETED before isolation TX runs -> NO-OP (NOT confirmed isolation, gate NOT latched).
		migPool, store := resetAndMigrate(t, env)
		_ = seedPublishPendingJobs(t, ctx, store, 1)
		jobs, evts := oldestPending(t, migPool, 1)
		corruptJob, corruptEvt := jobs[0], evts[0]

		noOpStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
		if err != nil {
			t.Fatal(err)
		}
		defer noOpStore.Close()
		noOpStore.SetFaultHooks(&postgres.FaultHooks{
			BeforeCorruptIsolation: func(hctx context.Context) error {
				// Concurrently mark job COMPLETED / publication ACKED before isolation TX begins.
				if _, err := migPool.Exec(hctx, `
					UPDATE eventworks.publications
					   SET state = 'ACKED', ack_topic = topic, ack_partition = 0, ack_offset = 77, ack_at = clock_timestamp()
					 WHERE event_id = $1`, corruptEvt); err != nil {
					return err
				}
				if _, err := migPool.Exec(hctx, `UPDATE eventworks.jobs SET status = 'COMPLETED' WHERE id = $1`, corruptJob); err != nil {
					return err
				}
				if _, err := migPool.Exec(hctx, `UPDATE eventworks.capacity SET active_jobs = 0 WHERE id = 1`); err != nil {
					return err
				}
				return nil
			},
		})

		badBytes := []byte(`{"event_id":"f13a_noop","job_id":"bad"}`)
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, corruptEvt, badBytes); err != nil {
			t.Fatal(err)
		}

		claims, err := noOpStore.ClaimPublications(ctx, "relay-f13a-noop", 1, 30*time.Second)
		if len(claims) != 0 || err == nil {
			t.Fatalf("no-op isolation = (%d, %v), want (0, non-nil no-op error)", len(claims), err)
		}
		if errors.Is(err, application.ErrInvalidState) || errors.Is(err, application.ErrAmbiguousCommit) {
			t.Fatalf("no-op isolation must NOT return confirmed ErrInvalidState or ErrAmbiguousCommit: %v", err)
		}
		if !strings.Contains(err.Error(), "no-op") || strings.Contains(err.Error(), "confirmed isolated") {
			t.Fatalf("no-op isolation error must report no-op without claiming confirmed isolation: %v", err)
		}
		capSnap, _ := store.GetCapacity(ctx)
		if capSnap.IntegrityBlocked || capSnap.ActiveJobs != 0 {
			t.Fatalf("no-op isolation must not spuriously latch gate or mutate active_jobs: blocked=%t active=%d", capSnap.IntegrityBlocked, capSnap.ActiveJobs)
		}

		// (b) Row concurrently ALREADY isolated as CORRUPT_PUBLICATION_ARTIFACT -> confirms idempotently without double-decrement!
		migPool2, store2 := resetAndMigrate(t, env)
		_ = seedPublishPendingJobs(t, ctx, store2, 1)
		jobs2, evts2 := oldestPending(t, migPool2, 1)
		corruptJob2, corruptEvt2 := jobs2[0], evts2[0]

		idempStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
		if err != nil {
			t.Fatal(err)
		}
		defer idempStore.Close()
		idempStore.SetFaultHooks(&postgres.FaultHooks{
			BeforeCorruptIsolation: func(hctx context.Context) error {
				if _, err := migPool2.Exec(hctx, `
					UPDATE eventworks.publications
					   SET state = 'FAILED', failure_code = 'CORRUPT_PUBLICATION_ARTIFACT', failure_retryable = FALSE
					 WHERE event_id = $1`, corruptEvt2); err != nil {
					return err
				}
				if _, err := migPool2.Exec(hctx, `
					UPDATE eventworks.jobs
					   SET status = 'PUBLISH_FAILED', failure_code = 'CORRUPT_PUBLICATION_ARTIFACT', failure_retryable = FALSE
					 WHERE id = $1`, corruptJob2); err != nil {
					return err
				}
				if _, err := migPool2.Exec(hctx, `UPDATE eventworks.capacity SET active_jobs = 0, integrity_blocked = TRUE, integrity_blocked_at = clock_timestamp(), integrity_checked_at = clock_timestamp() WHERE id = 1`); err != nil {
					return err
				}
				return nil
			},
		})
		if _, err := migPool2.Exec(ctx, `UPDATE eventworks.publications SET value_bytes = $2 WHERE event_id = $1`, corruptEvt2, badBytes); err != nil {
			t.Fatal(err)
		}
		claims2, err2 := idempStore.ClaimPublications(ctx, "relay-f13a-idemp", 1, 30*time.Second)
		if len(claims2) != 0 || !errors.Is(err2, application.ErrInvalidState) {
			t.Fatalf("already-isolated corrupt row = (%d, %v), want (0, confirmed ErrInvalidState)", len(claims2), err2)
		}
		capSnap2, _ := store2.GetCapacity(ctx)
		if !capSnap2.IntegrityBlocked || capSnap2.ActiveJobs != 0 {
			t.Fatalf("idempotent confirmation mutated capacity unexpectedly: blocked=%t active=%d", capSnap2.IntegrityBlocked, capSnap2.ActiveJobs)
		}
	})
}

type recordingPublisher struct {
	onPublish func(application.PublicationRecord) (application.PublishReceipt, error)
}

func (p *recordingPublisher) Publish(_ context.Context, rec application.PublicationRecord) (application.PublishReceipt, error) {
	return p.onPublish(rec)
}

func (p *recordingPublisher) Close() {}
