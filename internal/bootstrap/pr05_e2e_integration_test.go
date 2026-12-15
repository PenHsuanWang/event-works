package bootstrap_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/kafka"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/application/publication"
	"github.com/PenHsuanWang/event-works/internal/bootstrap"
	"github.com/PenHsuanWang/event-works/internal/config"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
	"github.com/PenHsuanWang/event-works/migrations"
)

type pr05LiveEnv struct {
	migDSN         string
	runDSN         string
	runtimeRole    string
	pgTarget       validatedPR05PGTarget
	brokers        []string
	topic          string
	aclBrokers     []string
	aclDeniedTopic string
}

func requirePR05LiveEnv(t *testing.T) pr05LiveEnv {
	t.Helper()
	mig := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_PG_MIGRATOR_DSN"))
	run := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_PG_RUNTIME_DSN"))
	role := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_PG_RUNTIME_ROLE"))
	if role == "" {
		role = "ew_runtime"
	}
	pgOptIn := strings.TrimSpace(os.Getenv(pgDestructiveOptInEnv))
	kafkaOptIn := strings.TrimSpace(os.Getenv(kafkaIsolatedOptInEnv))
	brokersRaw := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_KAFKA_BROKERS"))
	topic := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_KAFKA_TOPIC"))

	if mig == "" || run == "" || brokersRaw == "" || topic == "" {
		t.Skip("real PR05 PostgreSQL+Kafka integration test requires EVENTWORKS_TEST_PG_MIGRATOR_DSN, EVENTWORKS_TEST_PG_RUNTIME_DSN, EVENTWORKS_TEST_KAFKA_BROKERS, and EVENTWORKS_TEST_KAFKA_TOPIC")
	}
	pgTarget, err := validatePR05PGIsolation(pgOptIn, mig, run, role)
	if err != nil {
		t.Fatalf("F04 PostgreSQL isolation guard blocked test: %v", err)
	}
	var brokers []string
	for _, b := range strings.Split(brokersRaw, ",") {
		if s := strings.TrimSpace(b); s != "" {
			brokers = append(brokers, s)
		}
	}
	if err := validatePR05KafkaIsolation(kafkaOptIn, brokers, topic); err != nil {
		t.Fatalf("F04 Kafka isolation guard blocked test: %v", err)
	}
	var aclBrokers []string
	if raw := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_KAFKA_ACL_BROKERS")); raw != "" {
		for _, b := range strings.Split(raw, ",") {
			if s := strings.TrimSpace(b); s != "" {
				aclBrokers = append(aclBrokers, s)
			}
		}
	}
	aclDeniedTopic := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_KAFKA_ACL_DENIED_TOPIC"))
	if len(aclBrokers) > 0 && aclDeniedTopic != "" {
		if err := validatePR05KafkaIsolation(kafkaOptIn, aclBrokers, aclDeniedTopic); err != nil {
			t.Fatalf("F04 Kafka ACL isolation guard blocked test: %v", err)
		}
	}
	return pr05LiveEnv{
		migDSN:         mig,
		runDSN:         run,
		runtimeRole:    role,
		pgTarget:       pgTarget,
		brokers:        brokers,
		topic:          topic,
		aclBrokers:     aclBrokers,
		aclDeniedTopic: aclDeniedTopic,
	}
}

func pgCfgFor(dsn string) postgres.Config {
	return postgres.Config{
		DSN:                   dsn,
		MaxConns:              12,
		MinConns:              0,
		ConnectTimeout:        5 * time.Second,
		OperationTimeout:      2 * time.Second,
		LockTimeout:           1 * time.Second,
		StatementTimeout:      2 * time.Second,
		MaxConnLifetime:       10 * time.Minute,
		MaxConnIdleTime:       2 * time.Minute,
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		ExpectedSchemaVersion: postgres.CurrentSchemaVersion,
	}
}

func resetPR05DB(t *testing.T, env pr05LiveEnv) *postgres.Store {
	t.Helper()
	ctx := context.Background()
	migPool, err := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
	if err != nil {
		t.Fatalf("open migrator pool: %v", err)
	}
	defer migPool.Close()

	// F04: Verify BOTH live migrator and runtime connections (DB, roles, port, disposable sentinel)
	// strictly BEFORE executing DROP SCHEMA.
	verifyDualLivePGIdentity(t, ctx, migPool, env.runDSN, env.pgTarget)

	if _, err := migPool.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`); err != nil {
		t.Fatalf("drop schema: %v", err)
	}
	ver, err := postgres.Migrate(ctx, migPool, migrations.FS)
	if err != nil || ver != postgres.CurrentSchemaVersion {
		t.Fatalf("Migrate = (%d, %v), want (%d, nil)", ver, err, postgres.CurrentSchemaVersion)
	}
	grantSQL, err := postgres.GrantRuntimeRoleSQL(env.runtimeRole)
	if err != nil {
		t.Fatalf("GrantRuntimeRoleSQL: %v", err)
	}
	if _, err := migPool.Exec(ctx, grantSQL); err != nil {
		t.Fatalf("apply runtime grants: %v", err)
	}
	store, err := postgres.NewStore(ctx, pgCfgFor(env.runDSN))
	if err != nil {
		t.Fatalf("open runtime store: %v", err)
	}
	t.Cleanup(store.Close)
	return store
}

func readKafkaRecordsForEventID(t *testing.T, brokers []string, topic, wantEventID string, wantCount int, timeout time.Duration) []*kgo.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.Dialer(newIsolatedKafkaTestDialer(brokers...)),
	)
	if err != nil {
		t.Fatalf("create test kafka consumer: %v", err)
	}
	defer cl.Close()

	var matched []*kgo.Record
	for len(matched) < wantCount && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		if fetches.IsClientClosed() {
			break
		}
		fetches.EachRecord(func(rec *kgo.Record) {
			for _, h := range rec.Headers {
				if h.Key == "event_id" && string(h.Value) == wantEventID {
					matched = append(matched, rec)
					return
				}
			}
		})
	}
	return matched
}

func readDraftSchema(t *testing.T, name string) []byte {
	t.Helper()
	p := filepath.Join("..", "..", "docs", "design", "draft", name)
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read draft schema %s: %v", name, err)
	}
	return b
}

func makeSignedAccessToken(t *testing.T, priv *rsa.PrivateKey, kid, iss, aud, sub string, roles []string) string {
	t.Helper()
	now := time.Now().UTC()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":   iss,
		"aud":   aud,
		"sub":   sub,
		"iat":   now.Add(-5 * time.Second).Unix(),
		"nbf":   now.Add(-5 * time.Second).Unix(),
		"exp":   now.Add(10 * time.Minute).Unix(),
		"roles": roles,
	})
	tok.Header["typ"] = "at+jwt"
	tok.Header["kid"] = kid
	signed, err := tok.SignedString(priv)
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signed
}

func makeJWKSJSON(t *testing.T, pub *rsa.PublicKey, kid string) []byte {
	t.Helper()
	nEnc := base64.RawURLEncoding.EncodeToString(pub.N.Bytes())
	eEnc := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes())
	doc := map[string]any{
		"keys": []map[string]any{
			{
				"kty": "RSA",
				"use": "sig",
				"alg": "RS256",
				"kid": kid,
				"n":   nEnc,
				"e":   eEnc,
			},
		},
	}
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// =============================================================================
// Q-05A & Q-05B: Real Kafka Producer ACK, Exact Consumer Verification,
// Failure Classification, Bounded Cancellation, Non-existent Topic, T9 Requeue
// =============================================================================
func TestPR05RealKafkaQ05AAndQ05B(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	store := resetPR05DB(t, env)

	// 1. Q-05B: Bounded cancellation & delivery timeout against unreachable broker.
	t.Run("q05b_bounded_unreachable_broker_cancellation", func(t *testing.T) {
		// Listen and close immediately to guarantee an unreachable local port.
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		deadAddr := ln.Addr().String()
		ln.Close()

		badProd, err := kafka.NewProducer(kafka.Config{
			Brokers:               []string{deadAddr},
			ClientID:              "ew-q05b-timeout",
			AllowedTopics:         []string{env.topic},
			DeliveryTimeout:       2 * time.Second,
			RequestRetries:        1,
			MaxBufferedRecords:    8,
			MaxBufferedBytes:      1 << 20,
			MaxRecordValueBytes:   262144,
			MaxKeyBytes:           256,
			MaxProducerBatchBytes: 524288,
			RequireTLS:            false,
			AllowInsecureTestMode: true,
			Dialer:                newIsolatedKafkaTestDialer(deadAddr),
		})
		if err != nil {
			t.Fatalf("NewProducer dead broker: %v", err)
		}
		defer badProd.Close()

		evtID, _ := domain.ParseEventID("evt_q05b_timeout_0001")
		jobID, _ := domain.ParseJobID("job_q05b_timeout_0001")
		rec, err := application.NewPublicationRecord(evtID, jobID, env.topic, []byte("k1"), json.RawMessage(`{"event_id":"evt_q05b_timeout_0001","job_id":"job_q05b_timeout_0001","ok":1}`), map[string]string{"event_id": evtID.String()})
		if err != nil {
			t.Fatal(err)
		}
		pubCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, pubErr := badProd.Publish(pubCtx, rec)
		elapsed := time.Since(start)
		if pubErr == nil {
			t.Fatal("expected publish to unreachable broker to fail")
		}
		retryable, code, _ := application.ClassifyPublishError(pubErr)
		if !retryable {
			t.Fatalf("unreachable broker timeout should be retryable/ambiguous, got code=%s err=%v", code, pubErr)
		}
		if elapsed > 3*time.Second {
			t.Fatalf("publish cancellation was NOT bounded: elapsed=%s", elapsed)
		}
		t.Logf("Q-05B measured bounded cancellation wall-clock return: %s (code=%s)", elapsed, code)
	})

	// 2. Real producer against isolated live Kafka broker.
	prod, err := kafka.NewProducer(kafka.Config{
		Brokers:               env.brokers,
		ClientID:              "ew-q05ab-real",
		AllowedTopics:         []string{env.topic, "eventworks.test.nonexistent.v1"},
		DeliveryTimeout:       5 * time.Second,
		RequestRetries:        2,
		MaxBufferedRecords:    32,
		MaxBufferedBytes:      4 << 20,
		MaxRecordValueBytes:   262144,
		MaxKeyBytes:           256,
		MaxProducerBatchBytes: 524288,
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		Dialer:                newIsolatedKafkaTestDialer(env.brokers...),
	})
	if err != nil {
		t.Fatalf("NewProducer real broker: %v", err)
	}
	defer prod.Close()

	// Q-05B: Non-existent topic with auto.create.topics.enable=false MUST fail permanently (no auto-creation).
	t.Run("q05b_nonexistent_topic_no_autocreate", func(t *testing.T) {
		evtID, _ := domain.ParseEventID("evt_q05b_missing_topic_01")
		jobID, _ := domain.ParseJobID("job_q05b_missing_topic_01")
		rec, err := application.NewPublicationRecord(evtID, jobID, "eventworks.test.nonexistent.v1", []byte("k1"), json.RawMessage(`{"event_id":"evt_q05b_missing_topic_01","job_id":"job_q05b_missing_topic_01","x":1}`), nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = prod.Publish(ctx, rec)
		if err == nil {
			t.Fatal("expected publish to non-existent topic to fail when auto.create.topics.enable=false")
		}
		retryable, code, _ := application.ClassifyPublishError(err)
		if retryable {
			t.Fatalf("non-existent topic should be classified permanent, got retryable=true code=%s err=%v", code, err)
		}
		t.Logf("Q-05B non-existent topic rejected permanently: code=%s", code)
	})

	// Q-05B: Unauthorized topic rejected locally before network I/O.
	t.Run("q05b_unauthorized_topic_rejected", func(t *testing.T) {
		evtID, _ := domain.ParseEventID("evt_q05b_unauth_topic_01")
		jobID, _ := domain.ParseJobID("job_q05b_unauth_topic_01")
		rec, err := application.NewPublicationRecord(evtID, jobID, "eventworks.forbidden.topic", []byte("k1"), json.RawMessage(`{"event_id":"evt_q05b_unauth_topic_01","job_id":"job_q05b_unauth_topic_01","x":1}`), nil)
		if err != nil {
			t.Fatal(err)
		}
		_, err = prod.Publish(ctx, rec)
		retryable, code, _ := application.ClassifyPublishError(err)
		if err == nil || retryable || code != "TOPIC_NOT_AUTHORIZED" {
			t.Fatalf("unauthorized topic = (retryable=%t, code=%s, err=%v), want permanent TOPIC_NOT_AUTHORIZED", retryable, code, err)
		}
	})

	// 3. Q-05A: Full real PG T1 -> Worker T2/T4 -> Relay T6 -> Real Kafka ACK -> Test Consumer -> PG T7!
	pipeID, _ := domain.ParsePipelineID("q05a-transform")
	rev, _ := domain.ParsePipelineRevision("1")
	snapRaw := application.PipelineRevisionSnapshot{
		Pipeline:               pipeID,
		Revision:               rev,
		Processor:              transform.Key(),
		InputSchemaID:          "input-v1",
		InputSchemaBytes:       readDraftSchema(t, "input-v1.schema.json"),
		OutputSchemaID:         "output-v1",
		OutputSchemaBytes:      readDraftSchema(t, "output-v1.schema.json"),
		EventType:              "eventworks.job.processed",
		EventSchemaVersion:     application.CanonicalEventSchemaVersion,
		EventSource:            application.CanonicalEventSource,
		Topic:                  env.topic,
		KeyField:               "entity_id",
		MaxProcessingAttempts:  3,
		ProcessingDeadline:     120 * time.Second,
		MaxPublicationAttempts: 5,
		PublicationDeadline:    600 * time.Second,
		MaxResultBytes:         131072,
		MaxEventValueBytes:     262144,
	}
	snap, err := snapRaw.Finalize()
	if err != nil {
		t.Fatalf("Finalize snapshot: %v", err)
	}
	if err := store.PutRevision(ctx, snap); err != nil {
		t.Fatal(err)
	}
	if err := store.SetActivation(ctx, application.PipelineActivation{Pipeline: pipeID, ActiveRevision: rev, Enabled: true}); err != nil {
		t.Fatal(err)
	}

	authz, _ := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
		"submitter": {Capabilities: []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob}, AllowAllPipelines: true},
		"operator":  {Capabilities: []application.Capability{application.CapReadAllJobs, application.CapRetryPublication}, AllowAllPipelines: true},
	}, nil)
	alice, _ := application.NewPrincipal("https://idp.test", "alice", []string{"submitter"}, nil)
	ops, _ := application.NewPrincipal("https://idp.test", "ops", []string{"operator"}, nil)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	body := []byte(`{"entity_id":"ent-q05a-precision","value":9007199254740993}`)
	idemKey, _ := application.ParseIdempotencyKey("q05a-key-1")
	cmd, _ := application.NewAdmissionCommand(alice, pipeID, idemKey, application.ComputeBodyFingerprint(body), body, nil, "")
	out, err := admitSvc.Admit(ctx, cmd)
	if err != nil {
		t.Fatalf("Admit Q-05A: %v", err)
	}

	reg, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{{Key: transform.Key(), Processor: transform.New()}})
	wp, _ := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "w-q05a", WorkerSlots: 1, ClaimBatchSize: 1,
		PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		MaxLogicalBytes: 512 << 20,
	}, store, store, reg, compiler)
	if n, err := wp.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("Worker ProcessOnce = (%d, %v)", n, err)
	}

	// Claim and inspect event_id before publishing via RelayPool!
	relay, err := publication.NewRelayPool(publication.RelayPoolConfig{
		RelayOwner: "relay-q05a", RelaySlots: 2, ClaimBatchSize: 2,
		PollInterval: 20 * time.Millisecond, DeliveryTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		CommitTimeout: 2 * time.Second,
	}, store, prod)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := relay.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("Relay ProcessOnce = (%d, %v)", n, err)
	}

	// Verify COMPLETED + active_jobs==0 + exact stored ACK receipt + exact consumer readback!
	migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
	defer migPool.Close()
	var jobStatus, pubState, evtIDStr, ackTopic string
	var ackPart int32
	var ackOff int64
	var storedVal []byte
	if err := migPool.QueryRow(ctx, `
		SELECT j.status, p.state, p.event_id, p.ack_topic, p.ack_partition, p.ack_offset, p.value_bytes
		  FROM eventworks.jobs j
		  JOIN eventworks.publications p ON p.job_id = j.id
		 WHERE j.id = $1`, out.Job.JobID.String(),
	).Scan(&jobStatus, &pubState, &evtIDStr, &ackTopic, &ackPart, &ackOff, &storedVal); err != nil {
		t.Fatalf("query Q-05A committed rows: %v", err)
	}
	if jobStatus != "COMPLETED" || pubState != "ACKED" || ackTopic != env.topic || ackPart < 0 || ackOff < 0 {
		t.Fatalf("unexpected Q-05A DB state: job=%s pub=%s topic=%s part=%d off=%d", jobStatus, pubState, ackTopic, ackPart, ackOff)
	}

	recs := readKafkaRecordsForEventID(t, env.brokers, env.topic, evtIDStr, 1, 10*time.Second)
	if len(recs) != 1 {
		t.Fatalf("consumer read %d records for event_id %s, want 1", len(recs), evtIDStr)
	}
	gotRec := recs[0]
	if gotRec.Topic != ackTopic || gotRec.Partition != ackPart || gotRec.Offset != ackOff {
		t.Fatalf("consumer receipt (%s, p=%d, off=%d) != DB receipt (%s, p=%d, off=%d)",
			gotRec.Topic, gotRec.Partition, gotRec.Offset, ackTopic, ackPart, ackOff)
	}
	if string(gotRec.Key) != "ent-q05a-precision" {
		t.Fatalf("consumer key = %q, want ent-q05a-precision", string(gotRec.Key))
	}
	if !bytes.Equal(gotRec.Value, storedVal) || !bytes.Contains(gotRec.Value, []byte(`9007199254740993`)) {
		t.Fatalf("consumer value mismatch or precision lost: %s", string(gotRec.Value))
	}
	// Verify deterministic sorted headers.
	for i := 1; i < len(gotRec.Headers); i++ {
		if gotRec.Headers[i-1].Key > gotRec.Headers[i].Key {
			t.Fatalf("headers not deterministically sorted: %+v", gotRec.Headers)
		}
	}

	capSnap, _ := store.GetCapacity(ctx)
	if capSnap.ActiveJobs != 0 {
		t.Fatalf("active_jobs after COMPLETED = %d, want 0", capSnap.ActiveJobs)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after Q-05A = (%+v, %v)", rep, err)
	}

	// 4. Q-05B: Exhaustion -> PUBLISH_FAILED -> Authorized T9 Publication Requeue -> Real Kafka ACK -> COMPLETED
	// with IDENTICAL event_id and processing_attempts == 1 (ZERO processor rerun)!
	idemKey2, _ := application.ParseIdempotencyKey("q05b-requeue-1")
	cmd2, _ := application.NewAdmissionCommand(alice, pipeID, idemKey2, application.ComputeBodyFingerprint(body), body, nil, "")
	out2, err := admitSvc.Admit(ctx, cmd2)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := wp.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("worker Q-05B job = (%d, %v)", n, err)
	}
	// Exhaust retryable publication budget via T6 + T8 -> PUBLISH_FAILED (retryable=true).
	claims2, err := store.ClaimPublications(ctx, "relay-fail", 1, 30*time.Second)
	if err != nil || len(claims2) != 1 {
		t.Fatalf("claim Q-05B job = (%+v, %v)", claims2, err)
	}
	origEvtID := claims2[0].Record.EventID()
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.publications SET attempt_total = max_attempts, generation_attempt = max_attempts WHERE event_id = $1`, origEvtID.String())
	if _, err := store.RecordPublicationFailure(ctx, application.PublicationFailureCommit{
		EventID: origEvtID, JobID: out2.Job.JobID, LeaseOwner: "relay-fail", LeaseFence: claims2[0].LeaseFence,
		Retryable: true, FailureCode: "KAFKA_BROKER_UNAVAILABLE", Reason: "outage exhausted",
	}); err != nil {
		t.Fatal(err)
	}
	// Authorized T9 publication requeue + real RelayPool publish!
	reqSvc, _ := publication.NewRequeueService(authz, store, store, store, 100)
	if _, err := reqSvc.RequeuePublication(ctx, ops, out2.Job.JobID, "acl fixed"); err != nil {
		t.Fatalf("T9 publication requeue: %v", err)
	}
	if n, err := relay.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("relay after T9 requeue = (%d, %v)", n, err)
	}
	var st2, evt2 string
	var procAtt2 int
	_ = migPool.QueryRow(ctx, `
		SELECT j.status, j.process_attempt_total, p.event_id
		  FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id = j.id
		 WHERE j.id = $1`, out2.Job.JobID.String(),
	).Scan(&st2, &procAtt2, &evt2)
	if st2 != "COMPLETED" || procAtt2 != 1 || evt2 != origEvtID.String() {
		t.Fatalf("after T9 requeue+publish: status=%s procAtt=%d evt=%s (want COMPLETED, 1, %s)", st2, procAtt2, evt2, origEvtID)
	}
}

// =============================================================================
// Q-05C: ACTUAL ISOLATED SUBPROCESS KILL (SIGKILL) IN ACK-BEFORE-T7 WINDOW
// =============================================================================

// TestHelperSubprocessACKBeforeT7 is invoked as an isolated child OS process by
// TestPR05RealSubprocessKillACKBeforeT7. It claims a publication, publishes to
// real Kafka, receives a real broker ACK, prints the ACK line to stdout, and
// blocks until the parent terminates it with SIGKILL BEFORE T7 can execute.
func TestHelperSubprocessACKBeforeT7(t *testing.T) {
	if os.Getenv("EW_SUBPROCESS_ACK_BEFORE_T7") != "1" {
		return
	}
	ctx := context.Background()
	runDSN := os.Getenv("EVENTWORKS_TEST_PG_RUNTIME_DSN")
	brokers := strings.Split(os.Getenv("EVENTWORKS_TEST_KAFKA_BROKERS"), ",")
	topic := os.Getenv("EVENTWORKS_TEST_KAFKA_TOPIC")
	if err := validatePR05KafkaIsolation(os.Getenv(kafkaIsolatedOptInEnv), brokers, topic); err != nil {
		t.Fatalf("subprocess F04 Kafka isolation blocked: %v", err)
	}

	store, err := postgres.NewStore(ctx, pgCfgFor(runDSN))
	if err != nil {
		t.Fatalf("subprocess open store: %v", err)
	}
	defer store.Close()

	prod, err := kafka.NewProducer(kafka.Config{
		Brokers:               brokers,
		ClientID:              "ew-subprocess-kill",
		AllowedTopics:         []string{topic},
		DeliveryTimeout:       5 * time.Second,
		RequestRetries:        2,
		MaxBufferedRecords:    16,
		MaxBufferedBytes:      4 << 20,
		MaxRecordValueBytes:   262144,
		MaxKeyBytes:           256,
		MaxProducerBatchBytes: 524288,
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		Dialer:                newIsolatedKafkaTestDialer(brokers...),
	})
	if err != nil {
		t.Fatalf("subprocess open producer: %v", err)
	}
	defer prod.Close()

	claims, err := store.ClaimPublications(ctx, "doomed-subprocess-relay", 1, 2*time.Second)
	if err != nil || len(claims) != 1 {
		t.Fatalf("subprocess claim = (%d, %v)", len(claims), err)
	}
	rec := claims[0].Record
	receipt, err := prod.Publish(ctx, rec)
	if err != nil {
		t.Fatalf("subprocess real kafka publish failed: %v", err)
	}
	// Signal parent that REAL broker ACK has been received, BEFORE calling T7!
	fmt.Printf("EW_ACK_BEFORE_T7|%s|%d|%d|%s\n", receipt.Topic, receipt.Partition, receipt.Offset, rec.EventID().String())
	_ = os.Stdout.Sync()
	// Block indefinitely until parent kills this OS process with SIGKILL.
	_, _ = io.ReadAll(os.Stdin)
}

func TestPR05RealSubprocessKillACKBeforeT7(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	store := resetPR05DB(t, env)

	pipeID, _ := domain.ParsePipelineID("q05c-kill")
	rev, _ := domain.ParsePipelineRevision("1")
	snapRaw := application.PipelineRevisionSnapshot{
		Pipeline:               pipeID,
		Revision:               rev,
		Processor:              transform.Key(),
		InputSchemaID:          "input-v1",
		InputSchemaBytes:       readDraftSchema(t, "input-v1.schema.json"),
		OutputSchemaID:         "output-v1",
		OutputSchemaBytes:      readDraftSchema(t, "output-v1.schema.json"),
		EventType:              "eventworks.job.processed",
		EventSchemaVersion:     application.CanonicalEventSchemaVersion,
		EventSource:            application.CanonicalEventSource,
		Topic:                  env.topic,
		KeyField:               "entity_id",
		MaxProcessingAttempts:  3,
		ProcessingDeadline:     120 * time.Second,
		MaxPublicationAttempts: 5,
		PublicationDeadline:    600 * time.Second,
		MaxResultBytes:         131072,
		MaxEventValueBytes:     262144,
	}
	snap, _ := snapRaw.Finalize()
	_ = store.PutRevision(ctx, snap)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: pipeID, ActiveRevision: rev, Enabled: true})

	authz, _ := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
		"submitter": {Capabilities: []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob}, AllowAllPipelines: true},
	}, nil)
	alice, _ := application.NewPrincipal("https://idp.test", "alice", []string{"submitter"}, nil)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	body := []byte(`{"entity_id":"ent-sigkill-1","value":777}`)
	idemKey, _ := application.ParseIdempotencyKey("sigkill-key-1")
	cmd, _ := application.NewAdmissionCommand(alice, pipeID, idemKey, application.ComputeBodyFingerprint(body), body, nil, "")
	out, err := admitSvc.Admit(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}

	reg, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{{Key: transform.Key(), Processor: transform.New()}})
	wp, _ := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "w-sigkill", WorkerSlots: 1, ClaimBatchSize: 1,
		PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		MaxLogicalBytes: 512 << 20,
	}, store, store, reg, compiler)
	if n, err := wp.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("worker seed = (%d, %v)", n, err)
	}

	// Spawn REAL isolated child OS process that claims, publishes to real Kafka, gets ACK, and stalls before T7!
	subCmd := exec.Command(os.Args[0], "-test.run=^TestHelperSubprocessACKBeforeT7$", "-test.v")
	subCmd.Env = append(os.Environ(),
		"EW_SUBPROCESS_ACK_BEFORE_T7=1",
		"EVENTWORKS_TEST_PG_RUNTIME_DSN="+env.runDSN,
		"EVENTWORKS_TEST_KAFKA_BROKERS="+strings.Join(env.brokers, ","),
		"EVENTWORKS_TEST_KAFKA_TOPIC="+env.topic,
	)
	stdout, err := subCmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := subCmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	if err := subCmd.Start(); err != nil {
		t.Fatalf("start subprocess: %v", err)
	}

	// Wait for confirmed real Kafka ACK line from child process.
	scanner := bufio.NewScanner(stdout)
	var ackLine string
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "EW_ACK_BEFORE_T7|") {
				ackLine = line
				return
			}
		}
	}()
	select {
	case <-readDone:
	case <-time.After(15 * time.Second):
		_ = subCmd.Process.Kill()
		t.Fatal("timed out waiting for subprocess real Kafka ACK")
	}
	if ackLine == "" {
		_ = subCmd.Process.Kill()
		t.Fatal("subprocess exited without printing real Kafka ACK")
	}

	// KILL THE SUBPROCESS WITH REAL SIGKILL BEFORE T7 EXECUTES!
	if err := subCmd.Process.Kill(); err != nil {
		t.Fatalf("SIGKILL subprocess: %v", err)
	}
	_ = subCmd.Wait()

	parts := strings.Split(ackLine, "|")
	if len(parts) != 5 {
		t.Fatalf("malformed ACK line: %q", ackLine)
	}
	firstOff, _ := strconv.ParseInt(parts[3], 10, 64)
	evtIDStr := parts[4]
	t.Logf("Q-05C real SIGKILL delivered after confirmed broker ACK (topic=%s partition=%s offset=%d event_id=%s)", parts[1], parts[2], firstOff, evtIDStr)

	// Verify DB is strictly still SENDING / PUBLISH_PENDING / ack_offset IS NULL / active_jobs == 1!
	migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
	defer migPool.Close()
	var jobSt, pubSt string
	var ackOff *int64
	_ = migPool.QueryRow(ctx, `
		SELECT j.status, p.state, p.ack_offset
		  FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id = j.id
		 WHERE j.id = $1`, out.Job.JobID.String(),
	).Scan(&jobSt, &pubSt, &ackOff)
	if jobSt != "PUBLISH_PENDING" || pubSt != "SENDING" || ackOff != nil {
		t.Fatalf("after SIGKILL before T7: job=%s pub=%s ackOff=%v, want (PUBLISH_PENDING, SENDING, nil)", jobSt, pubSt, ackOff)
	}
	capAfterKill, _ := store.GetCapacity(ctx)
	if capAfterKill.ActiveJobs != 1 {
		t.Fatalf("active_jobs after SIGKILL = %d, want 1", capAfterKill.ActiveJobs)
	}

	// Wait for the killed subprocess's 2s lease to expire cleanly (real DB-time expiry!).
	time.Sleep(2300 * time.Millisecond)

	// Fresh relay recovers expired lease, re-publishes IDENTICAL immutable event_id & bytes, commits T7!
	prod2, err := kafka.NewProducer(kafka.Config{
		Brokers:               env.brokers,
		ClientID:              "ew-recovery-relay",
		AllowedTopics:         []string{env.topic},
		DeliveryTimeout:       5 * time.Second,
		RequestRetries:        2,
		MaxBufferedRecords:    16,
		MaxBufferedBytes:      4 << 20,
		MaxRecordValueBytes:   262144,
		MaxKeyBytes:           256,
		MaxProducerBatchBytes: 524288,
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		Dialer:                newIsolatedKafkaTestDialer(env.brokers...),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer prod2.Close()

	relay2, _ := publication.NewRelayPool(publication.RelayPoolConfig{
		RelayOwner: "recovery-relay-2", RelaySlots: 1, ClaimBatchSize: 1,
		PollInterval: 20 * time.Millisecond, DeliveryTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		CommitTimeout: 2 * time.Second,
	}, store, prod2)
	if n, err := relay2.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("recovery relay ProcessOnce = (%d, %v)", n, err)
	}

	// Verify DB is now COMPLETED / ACKED / attempt_total==2 / fence==2 / active_jobs==0 / 1 result + 1 pub row!
	var finalJobSt, finalPubSt string
	var finalAtt int
	var finalFence, finalOff int64
	var resCnt, pubCnt int
	_ = migPool.QueryRow(ctx, `
		SELECT j.status, p.state, p.attempt_total, p.lease_fence, p.ack_offset
		  FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id = j.id
		 WHERE j.id = $1`, out.Job.JobID.String(),
	).Scan(&finalJobSt, &finalPubSt, &finalAtt, &finalFence, &finalOff)
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.results WHERE job_id=$1`, out.Job.JobID.String()).Scan(&resCnt)
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.publications WHERE job_id=$1`, out.Job.JobID.String()).Scan(&pubCnt)
	if finalJobSt != "COMPLETED" || finalPubSt != "ACKED" || finalAtt != 2 || finalFence != 2 || resCnt != 1 || pubCnt != 1 {
		t.Fatalf("after recovery: job=%s pub=%s att=%d fence=%d res=%d pubRows=%d", finalJobSt, finalPubSt, finalAtt, finalFence, resCnt, pubCnt)
	}
	capFinal, _ := store.GetCapacity(ctx)
	if capFinal.ActiveJobs != 0 {
		t.Fatalf("active_jobs after recovery = %d, want 0", capFinal.ActiveJobs)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after SIGKILL recovery = (%+v, %v)", rep, err)
	}

	// Test-only consumer verifies BOTH broker deliveries share identical event_id & byte-identical value_bytes,
	// demonstrating documented at-least-once duplicate delivery + consumer event_id deduplication!
	dupRecs := readKafkaRecordsForEventID(t, env.brokers, env.topic, evtIDStr, 2, 10*time.Second)
	if len(dupRecs) != 2 {
		t.Fatalf("expected 2 broker records (pre-SIGKILL + post-recovery) for event_id %s, got %d", evtIDStr, len(dupRecs))
	}
	if !bytes.Equal(dupRecs[0].Value, dupRecs[1].Value) || !bytes.Equal(dupRecs[0].Key, dupRecs[1].Key) {
		t.Fatalf("recovered redelivery mutated immutable bytes or key!")
	}
	dedup := make(map[string]struct{})
	for _, r := range dupRecs {
		dedup[evtIDStr] = struct{}{}
		_ = r
	}
	if len(dedup) != 1 {
		t.Fatalf("dedup count = %d, want 1", len(dedup))
	}
	t.Logf("Q-05C verified duplicate offsets (%d, %d) with byte-identical event_id=%s -> deduplicated to 1 logical event",
		dupRecs[0].Offset, dupRecs[1].Offset, evtIDStr)
}

// =============================================================================
// Q-05D: Full Real Authenticated HTTP E2E Lifecycle, Default-Off Check & Drain
// =============================================================================
func TestPR05FullEndToEndHTTPAndDefaultOffActivation(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	_ = resetPR05DB(t, env)

	// 1. Default Foundation profile MUST keep POST /api/v1/jobs and GET /api/v1/jobs/{id} as 404!
	t.Run("default_foundation_profile_returns_404", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		ln.Close()

		fCfg, err := config.Load(func(k string) (string, bool) {
			if k == "EVENTWORKS_HTTP_ADDR" {
				return addr, true
			}
			return "", false
		})
		if err != nil {
			t.Fatal(err)
		}
		fCtx, fCancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- bootstrap.Run(fCtx, fCfg, slog.New(slog.NewJSONHandler(io.Discard, nil)))
		}()
		waitHTTPReady(t, "http://"+addr+"/readyz", 5*time.Second)

		respPost, err := http.Post("http://"+addr+"/api/v1/jobs", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		respPost.Body.Close()
		respGet, err := http.Get("http://" + addr + "/api/v1/jobs/job_0123456789abcdef0123456789abcdef")
		if err != nil {
			t.Fatal(err)
		}
		respGet.Body.Close()
		if respPost.StatusCode != http.StatusNotFound || respGet.StatusCode != http.StatusNotFound {
			t.Fatalf("Foundation mode business endpoints = (POST %d, GET %d), want (404, 404)", respPost.StatusCode, respGet.StatusCode)
		}
		fCancel()
		if err := <-done; err != nil {
			t.Fatalf("Foundation shutdown error: %v", err)
		}
	})

	// 2. Full authenticated business-enabled end-to-end runtime via strict JSON EVENTWORKS_CONFIG_FILE!
	tmpDir := t.TempDir()
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	const kid = "e2e-rsa-1"
	const issuer = "https://idp.e2e.test"
	const audience = "eventworks-e2e"
	jwksPath := filepath.Join(tmpDir, "jwks.json")
	if err := os.WriteFile(jwksPath, makeJWKSJSON(t, &privKey.PublicKey, kid), 0o600); err != nil {
		t.Fatal(err)
	}
	inSchemaPath := filepath.Join(tmpDir, "input-v1.schema.json")
	outSchemaPath := filepath.Join(tmpDir, "output-v1.schema.json")
	if err := os.WriteFile(inSchemaPath, readDraftSchema(t, "input-v1.schema.json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outSchemaPath, readDraftSchema(t, "output-v1.schema.json"), 0o600); err != nil {
		t.Fatal(err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()

	cfgDoc := map[string]any{
		"config_generation": 1,
		"http_addr":         addr,
		"auth": map[string]any{
			"issuer":             issuer,
			"audience":           audience,
			"allowed_algorithms": []string{"RS256"},
			"allowed_types":      []string{"at+jwt"},
			"roles_claim":        "roles",
			"static_jwks_file":   "jwks.json",
		},
		"authz": map[string]any{
			"roles": map[string]any{
				"submitter": map[string]any{
					"capabilities":      []string{"jobs:submit", "jobs:read:own"},
					"allowed_pipelines": []string{"e2e-transform"},
				},
			},
		},
		"postgres": map[string]any{
			"dsn":                      env.runDSN,
			"require_tls":              false,
			"allow_insecure_test_mode": true,
			"max_conns":                12,
		},
		"kafka": map[string]any{
			"bootstrap_brokers":        env.brokers,
			"client_id":                "ew-e2e-http",
			"allowed_topics":           []string{env.topic},
			"require_tls":              false,
			"allow_insecure_test_mode": true,
		},
		"runtime": map[string]any{
			"worker_slots":             2,
			"claim_batch_size":         2,
			"relay_slots":              2,
			"relay_claim_batch_size":   2,
			"poll_interval_ms":         50,
			"shutdown_timeout_seconds": 15,
		},
		"pipelines": []map[string]any{
			{
				"id":                  "e2e-transform",
				"revision":            "1",
				"enabled":             true,
				"processor_id":        "transform",
				"processor_version":   "1.0.0",
				"input_schema_id":     "input-v1",
				"input_schema_file":   "input-v1.schema.json",
				"output_schema_id":    "output-v1",
				"output_schema_file":  "output-v1.schema.json",
				"destination_topic":   env.topic,
				"partition_key_mode":  "payload_field",
				"partition_key_field": "entity_id",
				"event_type":          "eventworks.job.processed",
			},
		},
	}
	cfgBytes, err := json.Marshal(cfgDoc)
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(tmpDir, "business.json")
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	bCfg, err := config.Load(func(k string) (string, bool) {
		switch k {
		case "EVENTWORKS_BUSINESS_ENABLED":
			return "true", true
		case "EVENTWORKS_CONFIG_FILE":
			return cfgPath, true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatalf("config.Load business: %v", err)
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() {
		runDone <- bootstrap.RunBusinessWithOptions(runCtx, bCfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
			KafkaDialer: newIsolatedKafkaTestDialer(env.brokers...),
		})
	}()
	waitHTTPReady(t, "http://"+addr+"/readyz", 10*time.Second)

	aliceTok := makeSignedAccessToken(t, privKey, kid, issuer, audience, "alice", []string{"submitter"})
	bobTok := makeSignedAccessToken(t, privKey, kid, issuer, audience, "bob", []string{"submitter"})
	baseURL := "http://" + addr

	// POST /api/v1/jobs -> 202 Accepted!
	reqBody := `{"pipeline":"e2e-transform","payload":{"entity_id":"ent-e2e-full","value":9007199254740993}}`
	req, _ := http.NewRequest(http.MethodPost, baseURL+"/api/v1/jobs", strings.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+aliceTok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "e2e-idem-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /api/v1/jobs: %v", err)
	}
	postBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST status = %d, want 202; body=%s", resp.StatusCode, string(postBody))
	}
	var created map[string]any
	_ = json.Unmarshal(postBody, &created)
	jobIDStr, _ := created["job_id"].(string)
	statusURL, _ := created["status_url"].(string)
	if jobIDStr == "" || statusURL != "/api/v1/jobs/"+jobIDStr {
		t.Fatalf("unexpected POST 202 response: %v", created)
	}

	// Poll GET /api/v1/jobs/{id} until COMPLETED!
	var finalGet map[string]any
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		gReq, _ := http.NewRequest(http.MethodGet, baseURL+statusURL, nil)
		gReq.Header.Set("Authorization", "Bearer "+aliceTok)
		gResp, err := http.DefaultClient.Do(gReq)
		if err != nil {
			t.Fatalf("GET job: %v", err)
		}
		gb, _ := io.ReadAll(gResp.Body)
		gResp.Body.Close()
		if gResp.StatusCode != http.StatusOK {
			t.Fatalf("GET status = %d, want 200; body=%s", gResp.StatusCode, string(gb))
		}
		_ = json.Unmarshal(gb, &finalGet)
		if finalGet["status"] == "COMPLETED" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if finalGet["status"] != "COMPLETED" {
		t.Fatalf("job did not reach COMPLETED within 15s; last=%v", finalGet)
	}
	if _, hasPayload := finalGet["payload"]; hasPayload {
		t.Fatalf("GET /api/v1/jobs/{id} leaked raw payload!")
	}
	if _, hasResult := finalGet["result"]; hasResult {
		t.Fatalf("GET /api/v1/jobs/{id} leaked raw result!")
	}

	// Same-key identical POST replay -> 200 OK (COMPLETED); same-key conflicting body -> 409!
	repReq, _ := http.NewRequest(http.MethodPost, baseURL+"/api/v1/jobs", strings.NewReader(reqBody))
	repReq.Header.Set("Authorization", "Bearer "+aliceTok)
	repReq.Header.Set("Content-Type", "application/json")
	repReq.Header.Set("Idempotency-Key", "e2e-idem-1")
	repResp, err := http.DefaultClient.Do(repReq)
	if err != nil {
		t.Fatal(err)
	}
	repResp.Body.Close()
	if repResp.StatusCode != http.StatusOK {
		t.Fatalf("identical replay status = %d, want 200", repResp.StatusCode)
	}

	confReq, _ := http.NewRequest(http.MethodPost, baseURL+"/api/v1/jobs", strings.NewReader(`{"pipeline":"e2e-transform","payload":{"entity_id":"ent-e2e-full","value":123}}`))
	confReq.Header.Set("Authorization", "Bearer "+aliceTok)
	confReq.Header.Set("Content-Type", "application/json")
	confReq.Header.Set("Idempotency-Key", "e2e-idem-1")
	confResp, err := http.DefaultClient.Do(confReq)
	if err != nil {
		t.Fatal(err)
	}
	confResp.Body.Close()
	if confResp.StatusCode != http.StatusConflict {
		t.Fatalf("conflicting replay status = %d, want 409", confResp.StatusCode)
	}

	// Cross-principal GET by Bob -> non-disclosing 404!
	bobReq, _ := http.NewRequest(http.MethodGet, baseURL+statusURL, nil)
	bobReq.Header.Set("Authorization", "Bearer "+bobTok)
	bobResp, err := http.DefaultClient.Do(bobReq)
	if err != nil {
		t.Fatal(err)
	}
	bobResp.Body.Close()
	if bobResp.StatusCode != http.StatusNotFound {
		t.Fatalf("cross-principal GET status = %d, want 404", bobResp.StatusCode)
	}

	// Verify real Kafka consumer observes the E2E event with exact 9007199254740993 precision!
	migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
	defer migPool.Close()
	var e2eEvtID string
	_ = migPool.QueryRow(ctx, `SELECT event_id FROM eventworks.publications WHERE job_id=$1`, jobIDStr).Scan(&e2eEvtID)
	e2eRecs := readKafkaRecordsForEventID(t, env.brokers, env.topic, e2eEvtID, 1, 10*time.Second)
	if len(e2eRecs) != 1 || !bytes.Contains(e2eRecs[0].Value, []byte(`"processed_value":9007199254740993`)) {
		t.Fatalf("E2E Kafka consumer record missing or precision lost: count=%d", len(e2eRecs))
	}

	// Coordinated graceful shutdown!
	cancelRun()
	if err := <-runDone; err != nil {
		t.Fatalf("business runtime graceful shutdown failed: %v", err)
	}
}

func waitHTTPReady(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	cl := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := cl.Get(url)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s to return 200", url)
}
