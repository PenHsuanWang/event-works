package bootstrap_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/kafka"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/application/publication"
	"github.com/PenHsuanWang/event-works/internal/bootstrap"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
)

// =============================================================================
// F09 Live Runtime: Stale Running Instance Readiness + Admission Rejection + Replay
// =============================================================================
func TestPR05F09LiveStaleRunningInstanceReadinessAndAdmissionFence(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	store := resetPR05DB(t, env)
	fix := makeFixFixture(t)

	pipeV1 := map[string]any{
		"id": "pipe-f09-live", "revision": "1", "enabled": true,
		"processor_id": "transform", "processor_version": "1.0.0",
		"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
		"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
		"destination_topic": env.topic, "partition_key_mode": "payload_field",
		"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
	}
	addr1 := freeLocalAddr(t)
	doc1 := baseBusinessDoc(fix, addr1, env.runDSN, env.brokers, env.topic, []map[string]any{pipeV1})
	doc1["config_generation"] = 1
	cfg1 := writeBusinessConfig(t, fix.dir, "cfgF09Gen1.json", doc1)

	ctx1, cancel1 := context.WithCancel(ctx)
	done1 := make(chan error, 1)
	go func() {
		done1 <- bootstrap.RunBusinessWithOptions(ctx1, cfg1, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
			ReadinessInterval: 50 * time.Millisecond,
			KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
		})
	}()
	baseURL1 := "http://" + addr1
	waitHTTPStatus(t, baseURL1+"/readyz", http.StatusOK, 10*time.Second)

	// Admit historical job under gen 1.
	histBody := `{"pipeline":"pipe-f09-live","payload":{"entity_id":"ent-f09-live","value":55}}`
	httpClient := &http.Client{Timeout: 5 * time.Second}
	postJob := func(url, key, body string) int {
		req, _ := http.NewRequest(http.MethodPost, url+"/api/v1/jobs", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s (%s): %v", url, key, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	if st := postJob(baseURL1, "f09-live-hist", histBody); st != http.StatusAccepted {
		t.Fatalf("gen-1 POST status = %d, want 202", st)
	}

	// Advance shared PostgreSQL activation fence to generation 2 while Runtime 1 is STILL RUNNING!
	pipeID, _ := domain.ParsePipelineID("pipe-f09-live")
	rev2, _ := domain.ParsePipelineRevision("2")
	snap2, err := (application.PipelineRevisionSnapshot{
		Pipeline: pipeID, Revision: rev2, Processor: transform.Key(),
		InputSchemaID: "input-v1", InputSchemaBytes: readDraftSchema(t, "input-v1.schema.json"),
		OutputSchemaID: "output-v1", OutputSchemaBytes: readDraftSchema(t, "output-v1.schema.json"),
		EventType: "eventworks.job.processed", EventSchemaVersion: application.CanonicalEventSchemaVersion,
		EventSource: application.CanonicalEventSource, Topic: env.topic, KeyField: "entity_id",
		MaxProcessingAttempts: 3, ProcessingDeadline: 120 * time.Second,
		MaxPublicationAttempts: 5, PublicationDeadline: 600 * time.Second,
		MaxResultBytes: 131072, MaxEventValueBytes: 262144,
	}).Finalize()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
		Generation: 2,
		Entries:    []application.PipelineActivationEntry{{Snapshot: snap2, Enabled: true}},
	}); err != nil {
		t.Fatalf("advance to gen 2: %v", err)
	}

	// 1. Runtime 1's /readyz MUST flip to 503 while /healthz remains 200!
	waitHTTPStatus(t, baseURL1+"/readyz", http.StatusServiceUnavailable, 3*time.Second)
	waitHTTPStatus(t, baseURL1+"/healthz", http.StatusOK, 1*time.Second)

	// 2. Runtime 1 attempting NEW admission MUST return 503 DEPENDENCY_UNAVAILABLE (stale generation)!
	if st := postJob(baseURL1, "f09-live-new-under-stale", histBody); st != http.StatusServiceUnavailable {
		t.Fatalf("stale running instance new POST status = %d, want 503", st)
	}

	// 3. Historical authorized replay (200) and conflict (409) STILL work on Runtime 1!
	if st := postJob(baseURL1, "f09-live-hist", histBody); st != http.StatusOK {
		t.Fatalf("historical replay under stale gen status = %d, want 200", st)
	}
	if st := postJob(baseURL1, "f09-live-hist", `{"pipeline":"pipe-f09-live","payload":{"entity_id":"ent-f09-live","value":999}}`); st != http.StatusConflict {
		t.Fatalf("conflicting replay under stale gen status = %d, want 409", st)
	}

	cancel1()
	if err := <-done1; err != nil {
		t.Fatalf("Runtime 1 shutdown failed: %v", err)
	}
}

// =============================================================================
// F10: Explicit Unsuccessful Shutdown Errors (Producer Close Timeout & Noncooperative
// Processor) + Actual Isolated Subprocess Bounded Termination
// =============================================================================

type nonCooperativeProcessor struct {
	key       domain.ProcessorKey
	startedCh chan domain.JobID
	unblockCh <-chan struct{}
}

func (p *nonCooperativeProcessor) Key() domain.ProcessorKey { return p.key }

func (p *nonCooperativeProcessor) Process(_ context.Context, in application.ProcessInput) (application.ProcessResult, error) {
	select {
	case p.startedCh <- in.JobID():
	default:
	}
	// Deliberately ignores ctx.Done() until unblockCh closes (or OS process terminates).
	<-p.unblockCh
	return application.ProcessResult{}, errors.New("noncooperative processor released after test")
}

type barrierPublisher struct {
	inner             application.EventPublisher
	beforeReturnACK   func(rec application.PublicationRecord, receipt application.PublishReceipt)
	beforeClose       func()
	realBrokerACKSeen atomic.Int32
}

func (b *barrierPublisher) Publish(ctx context.Context, record application.PublicationRecord) (application.PublishReceipt, error) {
	receipt, err := b.inner.Publish(ctx, record)
	if err != nil {
		return receipt, err
	}
	b.realBrokerACKSeen.Add(1)
	if b.beforeReturnACK != nil {
		b.beforeReturnACK(record, receipt)
	}
	return receipt, nil
}

func (b *barrierPublisher) Close() {
	if b.beforeClose != nil {
		b.beforeClose()
	}
	b.inner.Close()
}

func TestPR05F10ShutdownResourceErrorsAndBoundedBudget(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	fix := makeFixFixture(t)

	// 1. Producer Close() exceeding shutdown budget MUST return an explicit non-nil error (NEVER silent nil)!
	t.Run("producer_close_timeout_returns_explicit_error", func(t *testing.T) {
		_ = resetPR05DB(t, env)
		releaseClose := make(chan struct{})
		defer close(releaseClose)

		addr := freeLocalAddr(t)
		pipe := map[string]any{
			"id": "pipe-f10-prod", "revision": "1", "enabled": true,
			"processor_id": "transform", "processor_version": "1.0.0",
			"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
			"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
			"destination_topic": env.topic, "partition_key_mode": "payload_field",
			"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
		}
		doc := baseBusinessDoc(fix, addr, env.runDSN, env.brokers, env.topic, []map[string]any{pipe})
		doc["runtime"].(map[string]any)["shutdown_timeout_seconds"] = 5
		cfg := writeBusinessConfig(t, fix.dir, "cfgF10Prod.json", doc)

		runCtx, cancelRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- bootstrap.RunBusinessWithOptions(runCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
				ReadinessInterval: 50 * time.Millisecond,
				KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
				WrapPublisher: func(p application.EventPublisher) application.EventPublisher {
					return &barrierPublisher{
						inner: p,
						beforeClose: func() {
							<-releaseClose
						},
					}
				},
			})
		}()
		waitHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK, 10*time.Second)

		start := time.Now()
		cancelRun()
		shutdownErr := <-done
		elapsed := time.Since(start)
		if shutdownErr == nil || !errors.Is(shutdownErr, context.DeadlineExceeded) || !strings.Contains(shutdownErr.Error(), "kafka producer close") {
			t.Fatalf("producer close timeout returned (%v), want explicit kafka producer close DeadlineExceeded", shutdownErr)
		}
		if elapsed > 6*time.Second {
			t.Fatalf("shutdown exceeded 5s absolute budget: %s", elapsed)
		}
		t.Logf("F10 producer close timeout explicitly reported in %s: %v", elapsed, shutdownErr)
	})

	// 2. Noncooperative processor ignoring ctx.Done() MUST return non-nil worker timeout error within absolute budget!
	t.Run("noncooperative_processor_returns_explicit_timeout_and_preserves_durable_state", func(t *testing.T) {
		_ = resetPR05DB(t, env)
		migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
		defer migPool.Close()

		ncID, _ := domain.ParseProcessorID("noncoop-proc")
		ncVer, _ := domain.ParseProcessorVersion("1.0.0")
		ncKey, _ := domain.NewProcessorKey(ncID, ncVer)
		startedCh := make(chan domain.JobID, 2)
		unblockCh := make(chan struct{})
		defer close(unblockCh)

		addr := freeLocalAddr(t)
		pipe := map[string]any{
			"id": "pipe-f10-nc", "revision": "1", "enabled": true,
			"processor_id": "noncoop-proc", "processor_version": "1.0.0",
			"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
			"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
			"destination_topic": env.topic, "partition_key_mode": "payload_field",
			"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
		}
		doc := baseBusinessDoc(fix, addr, env.runDSN, env.brokers, env.topic, []map[string]any{pipe})
		rt := doc["runtime"].(map[string]any)
		rt["worker_slots"] = 1
		rt["claim_batch_size"] = 1
		rt["shutdown_timeout_seconds"] = 5
		cfg := writeBusinessConfig(t, fix.dir, "cfgF10NC.json", doc)

		runCtx, cancelRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- bootstrap.RunBusinessWithOptions(runCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
				ReadinessInterval: 50 * time.Millisecond,
				KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
				ExtraProcessors: []application.ProcessorRegistration{{
					Key:       ncKey,
					Processor: &nonCooperativeProcessor{key: ncKey, startedCh: startedCh, unblockCh: unblockCh},
				}},
			})
		}()
		waitHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK, 10*time.Second)

		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/jobs", strings.NewReader(`{"pipeline":"pipe-f10-nc","payload":{"entity_id":"ent-nc","value":7}}`))
		req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "f10-nc-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusAccepted {
			t.Fatalf("admit nc job = (%v, %v)", resp, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		jobID := m["job_id"].(string)

		<-startedCh
		start := time.Now()
		cancelRun()
		shutdownErr := <-done
		elapsed := time.Since(start)
		if shutdownErr == nil || !errors.Is(shutdownErr, context.DeadlineExceeded) {
			t.Fatalf("noncooperative shutdown returned (%v), want non-nil DeadlineExceeded", shutdownErr)
		}
		if elapsed > 6*time.Second {
			t.Fatalf("noncooperative shutdown exceeded 5s absolute budget: %s", elapsed)
		}
		var st string
		_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, jobID).Scan(&st)
		if st != "PROCESSING" {
			t.Fatalf("durable state after noncooperative shutdown = %s, want recoverable PROCESSING", st)
		}
		t.Logf("F10 noncooperative shutdown bounded in %s with explicit error (%v) and recoverable state=%s", elapsed, shutdownErr, st)
	})
}

// TestHelperSubprocessBoundedShutdown runs in an isolated child OS process with a
// noncooperative processor and ShutdownTimeout=5s, receives real SIGTERM, and exits
// non-zero boundedly (matching cmd/eventworks/main.go's os.Exit(1) fallback).
func TestHelperSubprocessBoundedShutdown(t *testing.T) {
	if os.Getenv("EW_SUBPROCESS_BOUNDED_SHUTDOWN") != "1" {
		return
	}
	runDSN := os.Getenv("EVENTWORKS_TEST_PG_RUNTIME_DSN")
	brokers := strings.Split(os.Getenv("EVENTWORKS_TEST_KAFKA_BROKERS"), ",")
	topic := os.Getenv("EVENTWORKS_TEST_KAFKA_TOPIC")
	if err := validatePR05KafkaIsolation(os.Getenv(kafkaIsolatedOptInEnv), brokers, topic); err != nil {
		t.Fatalf("subprocess F11 Kafka isolation blocked: %v", err)
	}
	fix := makeFixFixture(t)
	ncID, _ := domain.ParseProcessorID("subproc-noncoop")
	ncVer, _ := domain.ParseProcessorVersion("1.0.0")
	ncKey, _ := domain.NewProcessorKey(ncID, ncVer)
	startedCh := make(chan domain.JobID, 2)
	neverUnblock := make(chan struct{})

	addr := freeLocalAddr(t)
	pipe := map[string]any{
		"id": "pipe-subproc-nc", "revision": "1", "enabled": true,
		"processor_id": "subproc-noncoop", "processor_version": "1.0.0",
		"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
		"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
		"destination_topic": topic, "partition_key_mode": "payload_field",
		"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
	}
	doc := baseBusinessDoc(fix, addr, runDSN, brokers, topic, []map[string]any{pipe})
	rt := doc["runtime"].(map[string]any)
	rt["worker_slots"] = 1
	rt["claim_batch_size"] = 1
	rt["shutdown_timeout_seconds"] = 5
	cfg := writeBusinessConfig(t, fix.dir, "cfgSubprocNC.json", doc)

	sigCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	go func() {
		<-sigCh
		cancel()
	}()
	// Register SIGTERM handler directly in subprocess.
	signal.Notify(sigCh, syscall.SIGTERM)

	runDone := make(chan error, 1)
	go func() {
		runDone <- bootstrap.RunBusinessWithOptions(sigCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
			ReadinessInterval: 50 * time.Millisecond,
			KafkaDialer:       newIsolatedKafkaTestDialer(brokers...),
			ExtraProcessors: []application.ProcessorRegistration{{
				Key:       ncKey,
				Processor: &nonCooperativeProcessor{key: ncKey, startedCh: startedCh, unblockCh: neverUnblock},
			}},
		})
	}()
	waitHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK, 10*time.Second)

	// Admit 1 job so the noncooperative processor is actively wedged inside Process().
	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/jobs", strings.NewReader(`{"pipeline":"pipe-subproc-nc","payload":{"entity_id":"ent-sub-nc","value":1}}`))
	req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "f10-subproc-nc-1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("subprocess admit failed: %v %v", resp, err)
	}
	resp.Body.Close()

	jobID := <-startedCh
	fmt.Printf("EW_SUBPROC_WEDGED|%s\n", jobID.String())
	_ = os.Stdout.Sync()

	runErr := <-runDone
	if runErr != nil {
		// Mirror cmd/eventworks/main.go bounded exit fallback: os.Exit(1) terminates any wedged goroutine.
		os.Exit(1)
	}
}

func TestPR05F10SubprocessBoundedTerminationOnNoncooperativeProcessor(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	_ = resetPR05DB(t, env)

	subCmd := exec.Command(os.Args[0], "-test.run=^TestHelperSubprocessBoundedShutdown$", "-test.v")
	subCmd.Env = append(os.Environ(),
		"EW_SUBPROCESS_BOUNDED_SHUTDOWN=1",
		"EVENTWORKS_TEST_PG_RUNTIME_DSN="+env.runDSN,
		"EVENTWORKS_TEST_KAFKA_BROKERS="+strings.Join(env.brokers, ","),
		"EVENTWORKS_TEST_KAFKA_TOPIC="+env.topic,
	)
	stdout, err := subCmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := subCmd.Start(); err != nil {
		t.Fatalf("start bounded-shutdown subprocess: %v", err)
	}

	var jobID string
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "EW_SUBPROC_WEDGED|") {
				jobID = strings.TrimPrefix(line, "EW_SUBPROC_WEDGED|")
				return
			}
		}
	}()
	select {
	case <-readDone:
	case <-time.After(15 * time.Second):
		_ = subCmd.Process.Kill()
		t.Fatal("timed out waiting for subprocess to wedge noncooperative processor")
	}
	if jobID == "" {
		_ = subCmd.Process.Kill()
		t.Fatal("subprocess exited before reporting wedged job")
	}

	// Send real SIGTERM and assert bounded OS termination with non-zero exit code within ~6s!
	termStart := time.Now()
	if err := subCmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	waitErr := subCmd.Wait()
	elapsed := time.Since(termStart)
	if waitErr == nil {
		t.Fatal("expected non-zero exit code from bounded noncooperative shutdown fallback")
	}
	if elapsed > 6500*time.Millisecond {
		t.Fatalf("subprocess exceeded bounded 5s shutdown budget: %s", elapsed)
	}

	// Verify durable DB state remains intact and recoverable (PROCESSING, active_jobs=1).
	migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
	defer migPool.Close()
	var st string
	var active int64
	_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, jobID).Scan(&st)
	_ = migPool.QueryRow(ctx, `SELECT active_jobs FROM eventworks.capacity WHERE id=1`).Scan(&active)
	if st != "PROCESSING" || active != 1 {
		t.Fatalf("post-SIGTERM durable state = (status=%s, active_jobs=%d), want (PROCESSING, 1)", st, active)
	}
	t.Logf("F10 real SIGTERM bounded subprocess termination completed in %s (exit=%v, recoverable status=%s, active_jobs=%d)",
		elapsed, waitErr, st, active)
}

// =============================================================================
// F12: Direct Real-Infra Shutdown Drain Tests (Active HTTP, In-Flight Kafka,
// Confirmed ACK Held Before T7 [Grace Pass & Grace Expiry]) + Confirmed
// Produce-RPC-Specific Broker ACK Stall
// =============================================================================

func TestPR05F12DirectActiveHTTPAndKafkaACKDrainAndProduceStall(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	fix := makeFixFixture(t)

	// 1. Active HTTP POST /api/v1/jobs request in-flight BEFORE response completes during shutdown!
	t.Run("active_http_request_drains_complete_202_during_shutdown", func(t *testing.T) {
		_ = resetPR05DB(t, env)
		httpEntered := make(chan struct{})
		releaseHTTP := make(chan struct{})
		var enteredOnce sync.Once

		addr := freeLocalAddr(t)
		pipe := map[string]any{
			"id": "pipe-f12-http", "revision": "1", "enabled": true,
			"processor_id": "transform", "processor_version": "1.0.0",
			"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
			"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
			"destination_topic": env.topic, "partition_key_mode": "payload_field",
			"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
		}
		doc := baseBusinessDoc(fix, addr, env.runDSN, env.brokers, env.topic, []map[string]any{pipe})
		doc["runtime"].(map[string]any)["shutdown_timeout_seconds"] = 8
		cfg := writeBusinessConfig(t, fix.dir, "cfgF12HTTP.json", doc)

		runCtx, cancelRun := context.WithCancel(ctx)
		runDone := make(chan error, 1)
		go func() {
			runDone <- bootstrap.RunBusinessWithOptions(runCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
				ReadinessInterval: 50 * time.Millisecond,
				KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
				WrapHTTPHandler: func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.Method == http.MethodPost && r.URL.Path == "/api/v1/jobs" {
							enteredOnce.Do(func() { close(httpEntered) })
							<-releaseHTTP
						}
						next.ServeHTTP(w, r)
					})
				},
			})
		}()
		waitHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK, 10*time.Second)

		// Start real HTTP POST /api/v1/jobs and wait until handler is actively executing BEFORE writing response!
		type httpRes struct {
			status int
			body   []byte
			err    error
		}
		httpCh := make(chan httpRes, 1)
		go func() {
			req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/jobs", strings.NewReader(`{"pipeline":"pipe-f12-http","payload":{"entity_id":"ent-http-drain","value":88}}`))
			req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "f12-http-drain-1")
			resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
			if err != nil {
				httpCh <- httpRes{err: err}
				return
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			httpCh <- httpRes{status: resp.StatusCode, body: b}
		}()

		<-httpEntered
		// Trigger graceful shutdown WHILE the HTTP admission request is actively in-flight!
		cancelRun()
		time.Sleep(150 * time.Millisecond)

		// Release HTTP barrier within grace -> client MUST receive complete HTTP 202 response AND durable row!
		close(releaseHTTP)
		hr := <-httpCh
		if hr.err != nil || hr.status != http.StatusAccepted {
			t.Fatalf("in-flight HTTP request during shutdown = (status=%d, err=%v, body=%s), want 202", hr.status, hr.err, string(hr.body))
		}
		if err := <-runDone; err != nil {
			t.Fatalf("active HTTP drain shutdown failed: %v", err)
		}
		var created map[string]any
		_ = json.Unmarshal(hr.body, &created)
		jobID, _ := created["job_id"].(string)
		migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
		defer migPool.Close()
		var cnt int
		_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.jobs WHERE id=$1`, jobID).Scan(&cnt)
		if cnt != 1 {
			t.Fatalf("drained HTTP job %q not found durably in PostgreSQL", jobID)
		}
		t.Logf("F12 verified active in-flight HTTP POST drained cleanly to 202 (job_id=%s) during graceful shutdown", jobID)
	})

	// 1b. Actual in-flight Kafka Produce RPC during shutdown -> released within grace -> ACK + T7 COMPLETED!
	t.Run("inflight_real_kafka_produce_drains_and_commits_during_shutdown", func(t *testing.T) {
		_ = resetPR05DB(t, env)
		interceptor := newProduceACKStallInterceptor(newIsolatedKafkaTestDialer(env.brokers...))
		interceptor.SetStallProduceACK(true)

		addr := freeLocalAddr(t)
		pipe := map[string]any{
			"id": "pipe-f12-inflight-kafka", "revision": "1", "enabled": true,
			"processor_id": "transform", "processor_version": "1.0.0",
			"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
			"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
			"destination_topic": env.topic, "partition_key_mode": "payload_field",
			"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
		}
		doc := baseBusinessDoc(fix, addr, env.runDSN, env.brokers, env.topic, []map[string]any{pipe})
		doc["runtime"].(map[string]any)["shutdown_timeout_seconds"] = 8
		cfg := writeBusinessConfig(t, fix.dir, "cfgF12InflightKafka.json", doc)

		runCtx, cancelRun := context.WithCancel(ctx)
		runDone := make(chan error, 1)
		go func() {
			runDone <- bootstrap.RunBusinessWithOptions(runCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
				ReadinessInterval: 50 * time.Millisecond,
				KafkaDialer:       interceptor.Dial,
			})
		}()
		waitHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK, 10*time.Second)

		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/jobs", strings.NewReader(`{"pipeline":"pipe-f12-inflight-kafka","payload":{"entity_id":"ent-inflight-k","value":77}}`))
		req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "f12-inflight-kafka-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusAccepted {
			t.Fatalf("admit inflight-kafka job = (%v, %v)", resp, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		jobID := m["job_id"].(string)

		// Wait until Produce RPC is actively in-flight on the wire awaiting broker ACK!
		waitDeadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(waitDeadline) && interceptor.BrokerProduceACKsStalled() == 0 {
			time.Sleep(20 * time.Millisecond)
		}
		if interceptor.BrokerProduceACKsStalled() == 0 {
			t.Fatal("timed out waiting for in-flight Produce RPC ACK on wire")
		}

		// Trigger graceful shutdown WHILE Kafka Produce RPC is actively in-flight!
		cancelRun()
		time.Sleep(150 * time.Millisecond)

		// Release wire ACK inside grace window -> Produce finishes + T7 commits COMPLETED before shutdown returns!
		interceptor.SetStallProduceACK(false)
		if err := <-runDone; err != nil {
			t.Fatalf("in-flight Kafka drain shutdown failed: %v", err)
		}

		migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
		defer migPool.Close()
		var jSt, pSt string
		_ = migPool.QueryRow(ctx, `SELECT j.status, p.state FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id=j.id WHERE j.id=$1`, jobID).Scan(&jSt, &pSt)
		if jSt != "COMPLETED" || pSt != "ACKED" {
			t.Fatalf("in-flight Kafka drain final state = (%s, %s), want (COMPLETED, ACKED)", jSt, pSt)
		}
		t.Logf("F12 verified actual in-flight Kafka Produce RPC drained to COMPLETED/ACKED during graceful shutdown")
	})

	// 2. Real in-flight Kafka publication + confirmed real broker ACK held BEFORE T7 during shutdown:
	//    Subtest A: released within grace period -> T7 commits COMPLETED/ACKED before PG closes!
	t.Run("confirmed_real_kafka_ack_held_before_t7_commits_within_grace", func(t *testing.T) {
		_ = resetPR05DB(t, env)
		ackHeld := make(chan application.PublishReceipt, 1)
		releaseT7 := make(chan struct{})
		var ackOnce sync.Once

		addr := freeLocalAddr(t)
		pipe := map[string]any{
			"id": "pipe-f12-ack-ok", "revision": "1", "enabled": true,
			"processor_id": "transform", "processor_version": "1.0.0",
			"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
			"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
			"destination_topic": env.topic, "partition_key_mode": "payload_field",
			"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
		}
		doc := baseBusinessDoc(fix, addr, env.runDSN, env.brokers, env.topic, []map[string]any{pipe})
		doc["runtime"].(map[string]any)["shutdown_timeout_seconds"] = 8
		cfg := writeBusinessConfig(t, fix.dir, "cfgF12AckOK.json", doc)

		runCtx, cancelRun := context.WithCancel(ctx)
		runDone := make(chan error, 1)
		go func() {
			runDone <- bootstrap.RunBusinessWithOptions(runCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
				ReadinessInterval: 50 * time.Millisecond,
				KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
				WrapPublisher: func(p application.EventPublisher) application.EventPublisher {
					return &barrierPublisher{
						inner: p,
						beforeReturnACK: func(_ application.PublicationRecord, rcpt application.PublishReceipt) {
							ackOnce.Do(func() { ackHeld <- rcpt })
							<-releaseT7
						},
					}
				},
			})
		}()
		waitHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK, 10*time.Second)

		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/jobs", strings.NewReader(`{"pipeline":"pipe-f12-ack-ok","payload":{"entity_id":"ent-ack-grace","value":123}}`))
		req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "f12-ack-grace-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusAccepted {
			t.Fatalf("admit ack-grace job = (%v, %v)", resp, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		jobID := m["job_id"].(string)

		// Wait until REAL Kafka broker has ACKed and relay is paused right BEFORE T7!
		var realReceipt application.PublishReceipt
		select {
		case realReceipt = <-ackHeld:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for real Kafka broker ACK")
		}

		// Trigger shutdown WHILE confirmed real ACK is waiting to commit T7!
		cancelRun()
		time.Sleep(150 * time.Millisecond)

		// Release barrier inside grace window -> PG MUST stay open and T7 MUST commit COMPLETED!
		close(releaseT7)
		if err := <-runDone; err != nil {
			t.Fatalf("graceful shutdown with in-flight ACK->T7 failed: %v", err)
		}

		migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
		defer migPool.Close()
		var jSt, pSt string
		var ackOff int64
		var active int64
		_ = migPool.QueryRow(ctx, `SELECT j.status, p.state, p.ack_offset FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id=j.id WHERE j.id=$1`, jobID).Scan(&jSt, &pSt, &ackOff)
		_ = migPool.QueryRow(ctx, `SELECT active_jobs FROM eventworks.capacity WHERE id=1`).Scan(&active)
		if jSt != "COMPLETED" || pSt != "ACKED" || ackOff != realReceipt.Offset || active != 0 {
			t.Fatalf("post-drain T7 state = (%s, %s, off=%d, active=%d), want (COMPLETED, ACKED, off=%d, active=0)", jSt, pSt, ackOff, active, realReceipt.Offset)
		}
		t.Logf("F12 verified confirmed real Kafka ACK (offset=%d) held before T7 committed COMPLETED cleanly during graceful shutdown", ackOff)
	})

	// 3. Confirmed real broker ACK held past grace expiry -> explicit shutdown timeout error,
	//    NO false COMPLETED, recoverable SENDING/PUBLISH_PENDING state in PostgreSQL!
	t.Run("confirmed_real_kafka_ack_grace_expiry_stays_recoverable_without_false_completed", func(t *testing.T) {
		_ = resetPR05DB(t, env)
		ackHeld := make(chan application.PublishReceipt, 1)
		releaseAfterShutdown := make(chan struct{})
		defer close(releaseAfterShutdown)
		var ackOnce sync.Once

		addr := freeLocalAddr(t)
		pipe := map[string]any{
			"id": "pipe-f12-ack-exp", "revision": "1", "enabled": true,
			"processor_id": "transform", "processor_version": "1.0.0",
			"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
			"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
			"destination_topic": env.topic, "partition_key_mode": "payload_field",
			"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
		}
		doc := baseBusinessDoc(fix, addr, env.runDSN, env.brokers, env.topic, []map[string]any{pipe})
		doc["runtime"].(map[string]any)["shutdown_timeout_seconds"] = 5
		cfg := writeBusinessConfig(t, fix.dir, "cfgF12AckExp.json", doc)

		runCtx, cancelRun := context.WithCancel(ctx)
		runDone := make(chan error, 1)
		go func() {
			runDone <- bootstrap.RunBusinessWithOptions(runCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
				ReadinessInterval: 50 * time.Millisecond,
				KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
				WrapPublisher: func(p application.EventPublisher) application.EventPublisher {
					return &barrierPublisher{
						inner: p,
						beforeReturnACK: func(_ application.PublicationRecord, rcpt application.PublishReceipt) {
							ackOnce.Do(func() { ackHeld <- rcpt })
							<-releaseAfterShutdown
						},
					}
				},
			})
		}()
		waitHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK, 10*time.Second)

		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/jobs", strings.NewReader(`{"pipeline":"pipe-f12-ack-exp","payload":{"entity_id":"ent-ack-exp","value":456}}`))
		req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "f12-ack-exp-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusAccepted {
			t.Fatalf("admit ack-exp job = (%v, %v)", resp, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		jobID := m["job_id"].(string)

		select {
		case <-ackHeld:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for real Kafka ACK before grace expiry")
		}

		start := time.Now()
		cancelRun()
		shutdownErr := <-runDone
		elapsed := time.Since(start)
		if shutdownErr == nil || !errors.Is(shutdownErr, context.DeadlineExceeded) {
			t.Fatalf("grace expiry with held ACK returned (%v), want non-nil DeadlineExceeded", shutdownErr)
		}
		if elapsed > 6500*time.Millisecond {
			t.Fatalf("grace expiry exceeded 5s budget: %s", elapsed)
		}

		migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
		defer migPool.Close()
		var jSt, pSt string
		var ackOff *int64
		_ = migPool.QueryRow(ctx, `SELECT j.status, p.state, p.ack_offset FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id=j.id WHERE j.id=$1`, jobID).Scan(&jSt, &pSt, &ackOff)
		if jSt != "PUBLISH_PENDING" || pSt != "SENDING" || ackOff != nil {
			t.Fatalf("post-grace-expiry DB state = (%s, %s, ackOff=%v), want recoverable (PUBLISH_PENDING, SENDING, nil)", jSt, pSt, ackOff)
		}
		t.Logf("F12 verified grace expiry with held ACK in %s -> explicit error (%v), zero false COMPLETED, recoverable (%s/%s)", elapsed, shutdownErr, jSt, pSt)
	})

	// 4. Confirmed Produce-RPC (apiKey=0) specific broker ACK stall against REAL Apache Kafka 3.9.0!
	//    Proves ApiVersions/Metadata/InitProducerId flow normally, real Produce RPC reaches Kafka,
	//    real broker Produce ACK arrives and is stalled on the wire, relay times out boundedly as
	//    AMBIGUOUS -> RETRYING, and subsequent retry delivers identical event_id to COMPLETED!
	t.Run("confirmed_produce_rpc_specific_ack_stall_and_recovery", func(t *testing.T) {
		store := resetPR05DB(t, env)
		pipeID, _ := domain.ParsePipelineID("f12-produce-stall")
		rev, _ := domain.ParsePipelineRevision("1")
		snap, err := (application.PipelineRevisionSnapshot{
			Pipeline: pipeID, Revision: rev, Processor: transform.Key(),
			InputSchemaID: "input-v1", InputSchemaBytes: readDraftSchema(t, "input-v1.schema.json"),
			OutputSchemaID: "output-v1", OutputSchemaBytes: readDraftSchema(t, "output-v1.schema.json"),
			EventType: "eventworks.job.processed", EventSchemaVersion: application.CanonicalEventSchemaVersion,
			EventSource: application.CanonicalEventSource, Topic: env.topic, KeyField: "entity_id",
			MaxProcessingAttempts: 3, ProcessingDeadline: 120 * time.Second,
			MaxPublicationAttempts: 5, PublicationDeadline: 600 * time.Second,
			MaxResultBytes: 131072, MaxEventValueBytes: 262144,
		}).Finalize()
		if err != nil {
			t.Fatal(err)
		}
		if err := store.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
			Generation: 1, Entries: []application.PipelineActivationEntry{{Snapshot: snap, Enabled: true}},
		}); err != nil {
			t.Fatal(err)
		}
		authz, _ := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
			"submitter": {Capabilities: []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob}, AllowAllPipelines: true},
		}, nil)
		alice, _ := application.NewPrincipal("https://idp.test", "alice", []string{"submitter"}, nil)
		body := []byte(`{"entity_id":"ent-prod-rpc-stall","value":321}`)
		idemKey, _ := application.ParseIdempotencyKey("f12-produce-rpc-stall-1")
		cmd, _ := application.NewAdmissionCommand(alice, pipeID, idemKey, application.ComputeBodyFingerprint(body), body, nil, "")
		admitSvc, _ := execution.NewAdmissionService(authz, store, store, newSchemaCompiler(), execution.AdmissionLimits{
			MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
		})
		out, err := admitSvc.Admit(ctx, cmd)
		if err != nil {
			t.Fatal(err)
		}
		reg, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{{Key: transform.Key(), Processor: transform.New()}})
		wp, _ := execution.NewWorkerPool(execution.WorkerPoolConfig{
			WorkerOwner: "w-f12-stall", WorkerSlots: 1, ClaimBatchSize: 1,
			PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
			LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
			RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
			MaxLogicalBytes:     512 << 20,
			RequireScopedClaims: true,
			ClaimEligibility:    application.JobClaimEligibility{Processors: reg.SupportedKeys()},
		}, store, store, reg, newSchemaCompiler())
		if n, err := wp.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("worker seed = (%d, %v)", n, err)
		}

		interceptor := newProduceACKStallInterceptor(newIsolatedKafkaTestDialer(env.brokers...))
		interceptor.SetStallProduceACK(true)

		prod, err := kafka.NewProducer(kafka.Config{
			Brokers: env.brokers, ClientID: "ew-f12-produce-stall",
			AllowedTopics: []string{env.topic}, DeliveryTimeout: 5 * time.Second,
			RequestTimeout: 1500 * time.Millisecond, RequestRetries: 0,
			MaxBufferedRecords: 16, MaxBufferedBytes: 4 << 20,
			MaxRecordValueBytes: 262144, MaxKeyBytes: 256, MaxProducerBatchBytes: 524288,
			RequireTLS: false, AllowInsecureTestMode: true,
			Dialer: interceptor.Dial,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer prod.Close()

		relay, _ := publication.NewRelayPool(publication.RelayPoolConfig{
			RelayOwner: "relay-f12-produce-stall", RelaySlots: 1, ClaimBatchSize: 1,
			PollInterval: 20 * time.Millisecond, DeliveryTimeout: 1200 * time.Millisecond,
			LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
			RetryBaseDelay: 0, RetryMaxDelay: 0, CommitTimeout: 2 * time.Second,
			RequireScopedClaims: true,
			ClaimEligibility:    application.PublicationClaimEligibility{AllowedTopics: []string{env.topic}},
		}, store, prod)

		// Attempt 1: Metadata & InitProducerId succeed normally; Produce (apiKey=0) reaches real Kafka,
		// real broker Produce ACK arrives and is stalled on wire -> bounded AMBIGUOUS -> RETRYING!
		start := time.Now()
		if n, err := relay.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("Produce-stalled ProcessOnce = (%d, %v)", n, err)
		}
		elapsed := time.Since(start)
		if interceptor.ProduceRequestsSeen() < 1 || interceptor.BrokerProduceACKsStalled() < 1 {
			t.Fatalf("expected confirmed Produce RPC & stalled broker ACK, got produceReqs=%d stalledACKs=%d",
				interceptor.ProduceRequestsSeen(), interceptor.BrokerProduceACKsStalled())
		}
		migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
		defer migPool.Close()
		var jobSt, pubSt, evtID string
		_ = migPool.QueryRow(ctx, `SELECT j.status, p.state, p.event_id FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id=j.id WHERE j.id=$1`, out.Job.JobID.String()).Scan(&jobSt, &pubSt, &evtID)
		if jobSt != "PUBLISH_RETRYING" || pubSt != "RETRYING" {
			t.Fatalf("after Produce-ACK stall: (%s, %s), want (PUBLISH_RETRYING, RETRYING)", jobSt, pubSt)
		}

		// Disable Produce ACK stall -> Attempt 2 delivers cleanly to COMPLETED with processing_attempts=1 & identical event_id!
		interceptor.SetStallProduceACK(false)
		relay2, _ := publication.NewRelayPool(publication.RelayPoolConfig{
			RelayOwner: "relay-f12-produce-recover", RelaySlots: 1, ClaimBatchSize: 1,
			PollInterval: 20 * time.Millisecond, DeliveryTimeout: 5 * time.Second,
			LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
			RetryBaseDelay: 0, RetryMaxDelay: 0, CommitTimeout: 2 * time.Second,
			RequireScopedClaims: true,
			ClaimEligibility:    application.PublicationClaimEligibility{AllowedTopics: []string{env.topic}},
		}, store, prod)
		if n, err := relay2.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("recovered Produce ProcessOnce = (%d, %v)", n, err)
		}
		var procAtt, pubAtt int
		var evtAfter string
		_ = migPool.QueryRow(ctx, `SELECT j.status, j.process_attempt_total, p.state, p.attempt_total, p.event_id FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id=j.id WHERE j.id=$1`, out.Job.JobID.String()).Scan(&jobSt, &procAtt, &pubSt, &pubAtt, &evtAfter)
		if jobSt != "COMPLETED" || pubSt != "ACKED" || procAtt != 1 || pubAtt != 2 || evtAfter != evtID {
			t.Fatalf("after Produce-ACK recovery: job=%s procAtt=%d pub=%s pubAtt=%d evt=%s", jobSt, procAtt, pubSt, pubAtt, evtAfter)
		}
		t.Logf("F12 verified CONFIRMED Produce-RPC (apiKey=0) broker ACK stall (%s, produceReqs=%d, stalledACKs=%d) -> durable retry COMPLETED (procAtt=1, pubAtt=2, event_id=%s)",
			elapsed, interceptor.ProduceRequestsSeen(), interceptor.BrokerProduceACKsStalled(), evtID)
	})
}

// produceACKStallInterceptor wraps an isolated loopback Kafka dialer with a
// Kafka-wire-frame-aware net.Conn that lets ApiVersions/Metadata/InitProducerId
// flow unhindered while detecting actual Produce RPCs (apiKey == 0) and stalling
// ONLY the matching real broker Produce ACK response frame on the wire (F12).
type produceACKStallInterceptor struct {
	baseDial        func(ctx context.Context, network, addr string) (net.Conn, error)
	stallProduceACK atomic.Bool
	produceReqs     atomic.Int32
	stalledACKs     atomic.Int32
	mu              sync.Mutex
	releaseCh       chan struct{}
}

func newProduceACKStallInterceptor(base func(ctx context.Context, network, addr string) (net.Conn, error)) *produceACKStallInterceptor {
	return &produceACKStallInterceptor{
		baseDial:  base,
		releaseCh: make(chan struct{}),
	}
}

func (p *produceACKStallInterceptor) SetStallProduceACK(on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	wasOn := p.stallProduceACK.Swap(on)
	if wasOn && !on {
		close(p.releaseCh)
		p.releaseCh = make(chan struct{})
	}
}

func (p *produceACKStallInterceptor) ProduceRequestsSeen() int32      { return p.produceReqs.Load() }
func (p *produceACKStallInterceptor) BrokerProduceACKsStalled() int32 { return p.stalledACKs.Load() }

func (p *produceACKStallInterceptor) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	raw, err := p.baseDial(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return &produceFrameConn{
		Conn:           raw,
		parent:         p,
		produceCorrIDs: make(map[int32]struct{}),
	}, nil
}

type produceFrameConn struct {
	net.Conn
	parent         *produceACKStallInterceptor
	mu             sync.Mutex
	produceCorrIDs map[int32]struct{}
	writeBuf       []byte
	readBuf        []byte
	readDeadline   time.Time
}

func (c *produceFrameConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(t)
}

func (c *produceFrameConn) Write(p []byte) (int, error) {
	// Inspect Kafka request frames [4B len][2B apiKey][2B apiVer][4B corrID] to record Produce (apiKey=0) corrIDs.
	c.mu.Lock()
	c.writeBuf = append(c.writeBuf, p...)
	for len(c.writeBuf) >= 4 {
		frameLen := int(binary.BigEndian.Uint32(c.writeBuf[0:4]))
		if len(c.writeBuf) < 4+frameLen {
			break
		}
		if frameLen >= 8 {
			apiKey := int16(binary.BigEndian.Uint16(c.writeBuf[4:6]))
			corrID := int32(binary.BigEndian.Uint32(c.writeBuf[8:12]))
			if apiKey == 0 { // Kafka Produce RPC
				c.produceCorrIDs[corrID] = struct{}{}
				c.parent.produceReqs.Add(1)
			}
		}
		c.writeBuf = c.writeBuf[4+frameLen:]
	}
	c.mu.Unlock()
	return c.Conn.Write(p)
}

func (c *produceFrameConn) Read(p []byte) (int, error) {
	if len(c.readBuf) > 0 {
		n := copy(p, c.readBuf)
		c.readBuf = c.readBuf[n:]
		return n, nil
	}
	// Read one complete Kafka response frame [4B len][4B corrID][payload...]
	var lenHdr [4]byte
	if _, err := io.ReadFull(c.Conn, lenHdr[:]); err != nil {
		return 0, err
	}
	frameLen := int(binary.BigEndian.Uint32(lenHdr[:]))
	if frameLen < 4 || frameLen > 16<<20 {
		return 0, fmt.Errorf("unexpected kafka frame length %d", frameLen)
	}
	frame := make([]byte, 4+frameLen)
	copy(frame[0:4], lenHdr[:])
	if _, err := io.ReadFull(c.Conn, frame[4:]); err != nil {
		return 0, err
	}
	corrID := int32(binary.BigEndian.Uint32(frame[4:8]))
	c.mu.Lock()
	_, isProduce := c.produceCorrIDs[corrID]
	if isProduce {
		delete(c.produceCorrIDs, corrID)
	}
	dl := c.readDeadline
	c.mu.Unlock()

	if isProduce && c.parent.stallProduceACK.Load() {
		c.parent.stalledACKs.Add(1)
		c.parent.mu.Lock()
		rel := c.parent.releaseCh
		c.parent.mu.Unlock()
		var timerCh <-chan time.Time
		if !dl.IsZero() {
			rem := time.Until(dl)
			if rem <= 0 {
				return 0, os.ErrDeadlineExceeded
			}
			tm := time.NewTimer(rem)
			defer tm.Stop()
			timerCh = tm.C
		}
		select {
		case <-rel:
		case <-timerCh:
			return 0, os.ErrDeadlineExceeded
		}
	}
	n := copy(p, frame)
	if n < len(frame) {
		c.readBuf = frame[n:]
	}
	return n, nil
}
