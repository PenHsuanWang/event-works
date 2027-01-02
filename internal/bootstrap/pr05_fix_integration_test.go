package bootstrap_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
)

// tcpFaultProxy is a lightweight localhost-only TCP forwarder for deterministic
// real-network disconnect, reconnect, and response-stall tests against real
// PostgreSQL 16.13 and real Apache Kafka 3.9.0 containers.
type tcpFaultProxy struct {
	target      string
	ln          net.Listener
	rejectNew   atomic.Bool
	stallResp   atomic.Bool
	mu          sync.Mutex
	activeConns map[net.Conn]struct{}
	closed      bool
}

func startTCPFaultProxy(t *testing.T, target string) *tcpFaultProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &tcpFaultProxy{
		target:      target,
		ln:          ln,
		activeConns: make(map[net.Conn]struct{}),
	}
	go p.acceptLoop()
	t.Cleanup(p.Close)
	return p
}

func (p *tcpFaultProxy) Addr() string { return p.ln.Addr().String() }

func (p *tcpFaultProxy) SetBlackout(on bool) {
	p.rejectNew.Store(on)
	if on {
		p.dropActive()
	}
}

func (p *tcpFaultProxy) SetStallResponses(on bool) {
	p.stallResp.Store(on)
}

func (p *tcpFaultProxy) dropActive() {
	p.mu.Lock()
	conns := make([]net.Conn, 0, len(p.activeConns))
	for c := range p.activeConns {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (p *tcpFaultProxy) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()
	_ = p.ln.Close()
	p.dropActive()
}

func (p *tcpFaultProxy) track(c net.Conn) {
	p.mu.Lock()
	p.activeConns[c] = struct{}{}
	p.mu.Unlock()
}

func (p *tcpFaultProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.activeConns, c)
	p.mu.Unlock()
}

func (p *tcpFaultProxy) acceptLoop() {
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		if p.rejectNew.Load() {
			_ = client.Close()
			continue
		}
		upstream, err := net.DialTimeout("tcp", p.target, 2*time.Second)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.track(client)
		p.track(upstream)
		go func() {
			defer func() {
				p.untrack(client)
				p.untrack(upstream)
				_ = client.Close()
				_ = upstream.Close()
			}()
			done := make(chan struct{}, 2)
			go func() {
				_, _ = io.Copy(upstream, client)
				done <- struct{}{}
			}()
			go func() {
				buf := make([]byte, 32*1024)
				for {
					n, rErr := upstream.Read(buf)
					if n > 0 {
						for p.stallResp.Load() {
							time.Sleep(25 * time.Millisecond)
							if p.rejectNew.Load() {
								done <- struct{}{}
								return
							}
						}
						if _, wErr := client.Write(buf[:n]); wErr != nil {
							break
						}
					}
					if rErr != nil {
						break
					}
				}
				done <- struct{}{}
			}()
			<-done
		}()
	}
}

func freeLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

type fixFixture struct {
	dir           string
	privKey       *rsa.PrivateKey
	kid           string
	issuer        string
	audience      string
	aliceTok      string
	inSchemaFile  string
	outSchemaFile string
}

func makeFixFixture(t *testing.T) fixFixture {
	t.Helper()
	dir := t.TempDir()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	const kid = "fix-rsa-1"
	const iss = "https://idp.fix.test"
	const aud = "eventworks-fix"
	if err := os.WriteFile(filepath.Join(dir, "jwks.json"), makeJWKSJSON(t, &priv.PublicKey, kid), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "input-v1.schema.json"), readDraftSchema(t, "input-v1.schema.json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "output-v1.schema.json"), readDraftSchema(t, "output-v1.schema.json"), 0o600); err != nil {
		t.Fatal(err)
	}
	return fixFixture{
		dir:           dir,
		privKey:       priv,
		kid:           kid,
		issuer:        iss,
		audience:      aud,
		aliceTok:      makeSignedAccessToken(t, priv, kid, iss, aud, "alice", []string{"submitter"}),
		inSchemaFile:  "input-v1.schema.json",
		outSchemaFile: "output-v1.schema.json",
	}
}

func writeBusinessConfig(t *testing.T, dir, name string, doc map[string]any) config.Config {
	t.Helper()
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(func(k string) (string, bool) {
		switch k {
		case "EVENTWORKS_BUSINESS_ENABLED":
			return "true", true
		case "EVENTWORKS_CONFIG_FILE":
			return p, true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatalf("config.Load %s: %v", name, err)
	}
	return cfg
}

func baseBusinessDoc(fix fixFixture, addr, pgDSN string, brokers []string, topic string, pipelines []map[string]any) map[string]any {
	return map[string]any{
		"config_generation": 1,
		"http_addr":         addr,
		"auth": map[string]any{
			"issuer":             fix.issuer,
			"audience":           fix.audience,
			"allowed_algorithms": []string{"RS256"},
			"allowed_types":      []string{"at+jwt"},
			"roles_claim":        "roles",
			"static_jwks_file":   "jwks.json",
		},
		"authz": map[string]any{
			"roles": map[string]any{
				"submitter": map[string]any{
					"capabilities":        []string{"jobs:submit", "jobs:read:own"},
					"allow_all_pipelines": true,
				},
			},
		},
		"postgres": map[string]any{
			"dsn":                      pgDSN,
			"require_tls":              false,
			"allow_insecure_test_mode": true,
			"max_conns":                12,
		},
		"kafka": map[string]any{
			"bootstrap_brokers":        brokers,
			"client_id":                "ew-pr05-fix",
			"allowed_topics":           []string{topic},
			"require_tls":              false,
			"allow_insecure_test_mode": true,
			"delivery_timeout_seconds": 5,
			"request_timeout_seconds":  2,
		},
		"runtime": map[string]any{
			"worker_slots":             2,
			"claim_batch_size":         2,
			"relay_slots":              2,
			"relay_claim_batch_size":   2,
			"poll_interval_ms":         30,
			"shutdown_timeout_seconds": 8,
		},
		"pipelines": pipelines,
	}
}

// =============================================================================
// F01: Startup Pipeline Activation Consistency, Stale Rollback Guard, Removed Pipelines
// =============================================================================
func TestPR05F01StartupPipelineActivationConsistency(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	_ = resetPR05DB(t, env)
	fix := makeFixFixture(t)

	migPool, err := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
	if err != nil {
		t.Fatal(err)
	}
	defer migPool.Close()

	// Write a broken JSON Schema file for partial-failure tests.
	if err := os.WriteFile(filepath.Join(fix.dir, "broken.schema.json"), []byte(`{"$schema":"https://json-schema.org/draft-07/schema#","type":"object"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	pipeA_v1 := map[string]any{
		"id": "pipe-a", "revision": "1", "enabled": true,
		"processor_id": "transform", "processor_version": "1.0.0",
		"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
		"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
		"destination_topic": env.topic, "partition_key_mode": "payload_field",
		"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
	}
	pipeB_v1 := map[string]any{
		"id": "pipe-b", "revision": "1", "enabled": true,
		"processor_id": "transform", "processor_version": "1.0.0",
		"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
		"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
		"destination_topic": env.topic, "partition_key_mode": "payload_field",
		"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
	}

	// 1. Start healthy Runtime A with pipe-a@1 + pipe-b@1 and admit a job on pipe-b@1!
	addrA := freeLocalAddr(t)
	cfgA := writeBusinessConfig(t, fix.dir, "cfgA.json", baseBusinessDoc(fix, addrA, env.runDSN, env.brokers, env.topic, []map[string]any{pipeA_v1, pipeB_v1}))
	ctxA, cancelA := context.WithCancel(ctx)
	doneA := make(chan error, 1)
	go func() {
		doneA <- bootstrap.RunBusinessWithOptions(ctxA, cfgA, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
			ReadinessInterval: 50 * time.Millisecond,
			KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
		})
	}()
	waitHTTPReady(t, "http://"+addrA+"/readyz", 10*time.Second)

	// Admit a historical job on pipe-b@1 to prove historical authorized replay survives later removal!
	bodyB := `{"pipeline":"pipe-b","payload":{"entity_id":"ent-f01-b","value":101}}`
	reqB, _ := http.NewRequest(http.MethodPost, "http://"+addrA+"/api/v1/jobs", strings.NewReader(bodyB))
	reqB.Header.Set("Authorization", "Bearer "+fix.aliceTok)
	reqB.Header.Set("Content-Type", "application/json")
	reqB.Header.Set("Idempotency-Key", "f01-hist-b-1")
	respB, err := http.DefaultClient.Do(reqB)
	if err != nil || respB.StatusCode != http.StatusAccepted {
		t.Fatalf("admit pipe-b@1 = (%v, %v)", respB, err)
	}
	respB.Body.Close()

	// 2. Candidate Runtime B has pipe-a@2 (valid) + pipe-b@2 (INVALID Draft-07 schema)!
	// Must fail BEFORE touching PostgreSQL; pipe-a MUST remain at revision "1"!
	pipeA_v2 := map[string]any{
		"id": "pipe-a", "revision": "2", "enabled": true,
		"processor_id": "transform", "processor_version": "1.0.0",
		"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
		"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
		"destination_topic": env.topic, "partition_key_mode": "payload_field",
		"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
	}
	pipeB_bad := map[string]any{
		"id": "pipe-b", "revision": "2", "enabled": true,
		"processor_id": "transform", "processor_version": "1.0.0",
		"input_schema_id": "broken-v1", "input_schema_file": "broken.schema.json",
		"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
		"destination_topic": env.topic, "partition_key_mode": "payload_field",
		"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
	}
	cfgBadSchema := writeBusinessConfig(t, fix.dir, "cfgBadSchema.json", baseBusinessDoc(fix, freeLocalAddr(t), env.runDSN, env.brokers, env.topic, []map[string]any{pipeA_v2, pipeB_bad}))
	if err := bootstrap.RunBusinessWithOptions(ctx, cfgBadSchema, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{}); err == nil {
		t.Fatal("expected broken second pipeline to fail startup")
	}
	var activeRevA string
	var rev2Count int
	_ = migPool.QueryRow(ctx, `SELECT active_revision FROM eventworks.pipeline_activations WHERE pipeline_id='pipe-a'`).Scan(&activeRevA)
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.pipeline_revisions WHERE pipeline_id='pipe-a' AND revision='2'`).Scan(&rev2Count)
	if activeRevA != "1" || rev2Count != 0 {
		t.Fatalf("F01 partial startup mutated DB! activeRevA=%q rev2Count=%d (want 1, 0)", activeRevA, rev2Count)
	}

	// 3. Candidate Runtime with Kafka TLS CA file missing -> fails BEFORE mutating PostgreSQL!
	badKafkaDoc := baseBusinessDoc(fix, freeLocalAddr(t), env.runDSN, env.brokers, env.topic, []map[string]any{pipeA_v2})
	badKafkaDoc["kafka"] = map[string]any{
		"bootstrap_brokers": env.brokers,
		"client_id":         "ew-bad-tls",
		"allowed_topics":    []string{env.topic},
		"require_tls":       true,
		"tls_ca_file":       "nonexistent-ca.pem",
	}
	cfgBadKafka := writeBusinessConfig(t, fix.dir, "cfgBadKafka.json", badKafkaDoc)
	if err := bootstrap.RunBusinessWithOptions(ctx, cfgBadKafka, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{}); err == nil {
		t.Fatal("expected missing Kafka TLS CA file to fail startup")
	}
	_ = migPool.QueryRow(ctx, `SELECT active_revision FROM eventworks.pipeline_activations WHERE pipeline_id='pipe-a'`).Scan(&activeRevA)
	if activeRevA != "1" {
		t.Fatalf("F01 Kafka config failure mutated pipe-a active_revision to %q", activeRevA)
	}

	// Stop Runtime A cleanly, then roll forward to pipe-a@2 ONLY (removing pipe-b!).
	cancelA()
	if err := <-doneA; err != nil {
		t.Fatalf("Runtime A shutdown error: %v", err)
	}

	// Ensure monotonic timestamp separation on fast local DB clocks.
	time.Sleep(15 * time.Millisecond)

	addrV2 := freeLocalAddr(t)
	v2Doc := baseBusinessDoc(fix, addrV2, env.runDSN, env.brokers, env.topic, []map[string]any{pipeA_v2})
	v2Doc["config_generation"] = 2
	cfgV2 := writeBusinessConfig(t, fix.dir, "cfgV2.json", v2Doc)
	ctxV2, cancelV2 := context.WithCancel(ctx)
	doneV2 := make(chan error, 1)
	go func() {
		doneV2 <- bootstrap.RunBusinessWithOptions(ctxV2, cfgV2, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
			ReadinessInterval: 50 * time.Millisecond,
			KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
		})
	}()
	waitHTTPReady(t, "http://"+addrV2+"/readyz", 10*time.Second)

	// Verify pipe-a activated at rev 2, pipe-b disabled (enabled=false), historical rev 1 retained!
	var pipeBEnabled bool
	var histRevCount int
	_ = migPool.QueryRow(ctx, `SELECT active_revision FROM eventworks.pipeline_activations WHERE pipeline_id='pipe-a'`).Scan(&activeRevA)
	_ = migPool.QueryRow(ctx, `SELECT enabled FROM eventworks.pipeline_activations WHERE pipeline_id='pipe-b'`).Scan(&pipeBEnabled)
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.pipeline_revisions WHERE pipeline_id='pipe-b' AND revision='1'`).Scan(&histRevCount)
	if activeRevA != "2" || pipeBEnabled || histRevCount != 1 {
		t.Fatalf("F01 v2 rollout DB state = (pipeA=%q, pipeBEnabled=%t, histRev=%d), want (2, false, 1)", activeRevA, pipeBEnabled, histRevCount)
	}

	// Historical authorized replay on removed/disabled pipe-b STILL returns HTTP 200!
	repB, _ := http.NewRequest(http.MethodPost, "http://"+addrV2+"/api/v1/jobs", strings.NewReader(bodyB))
	repB.Header.Set("Authorization", "Bearer "+fix.aliceTok)
	repB.Header.Set("Content-Type", "application/json")
	repB.Header.Set("Idempotency-Key", "f01-hist-b-1")
	repResp, err := http.DefaultClient.Do(repB)
	if err != nil || repResp.StatusCode != http.StatusOK {
		t.Fatalf("historical replay on removed pipe-b = (%v, %v), want 200", repResp, err)
	}
	repResp.Body.Close()

	// New submission to removed/disabled pipe-b returns HTTP 409 PIPELINE_DISABLED!
	newB, _ := http.NewRequest(http.MethodPost, "http://"+addrV2+"/api/v1/jobs", strings.NewReader(bodyB))
	newB.Header.Set("Authorization", "Bearer "+fix.aliceTok)
	newB.Header.Set("Content-Type", "application/json")
	newB.Header.Set("Idempotency-Key", "f01-new-b-rejected")
	newBResp, err := http.DefaultClient.Do(newB)
	if err != nil || newBResp.StatusCode != http.StatusConflict {
		t.Fatalf("new submission on removed pipe-b = (%v, %v), want 409", newBResp, err)
	}
	newBResp.Body.Close()

	// 4. Older instance attempting silent rollback to pipe-a@1 MUST fail closed with ErrRevisionConflict!
	cfgStale := writeBusinessConfig(t, fix.dir, "cfgStale.json", baseBusinessDoc(fix, freeLocalAddr(t), env.runDSN, env.brokers, env.topic, []map[string]any{pipeA_v1}))
	staleErr := bootstrap.RunBusinessWithOptions(ctx, cfgStale, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{})
	if !errors.Is(staleErr, application.ErrRevisionConflict) {
		t.Fatalf("stale rollback attempt err = %v, want ErrRevisionConflict", staleErr)
	}
	_ = migPool.QueryRow(ctx, `SELECT active_revision FROM eventworks.pipeline_activations WHERE pipeline_id='pipe-a'`).Scan(&activeRevA)
	if activeRevA != "2" {
		t.Fatalf("stale instance reverted pipe-a to %q, want 2", activeRevA)
	}

	// 5. Same approved revision (pipe-a@2) rolling restart succeeds cleanly!
	cancelV2()
	if err := <-doneV2; err != nil {
		t.Fatalf("Runtime V2 shutdown error: %v", err)
	}
	addrV2b := freeLocalAddr(t)
	v2bDoc := baseBusinessDoc(fix, addrV2b, env.runDSN, env.brokers, env.topic, []map[string]any{pipeA_v2})
	v2bDoc["config_generation"] = 2
	cfgV2b := writeBusinessConfig(t, fix.dir, "cfgV2b.json", v2bDoc)
	ctxV2b, cancelV2b := context.WithCancel(ctx)
	doneV2b := make(chan error, 1)
	go func() {
		doneV2b <- bootstrap.RunBusinessWithOptions(ctxV2b, cfgV2b, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
			ReadinessInterval: 50 * time.Millisecond,
			KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
		})
	}()
	waitHTTPReady(t, "http://"+addrV2b+"/readyz", 10*time.Second)
	cancelV2b()
	if err := <-doneV2b; err != nil {
		t.Fatalf("same-revision restart shutdown error: %v", err)
	}
}

// =============================================================================
// F02: Business Admission Readiness (Integrity Gate, PG Outage/Recovery, Kafka Outage)
// =============================================================================
func TestPR05F02BusinessAdmissionReadiness(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	store := resetPR05DB(t, env)
	fix := makeFixFixture(t)

	migPool, err := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
	if err != nil {
		t.Fatal(err)
	}
	defer migPool.Close()

	// Route runtime's PostgreSQL traffic through local TCP proxy so we can inject REAL PG outage + recovery!
	pgTargetAddr := net.JoinHostPort(env.pgTarget.Host, strconv.Itoa(int(env.pgTarget.Port)))
	pgProxy := startTCPFaultProxy(t, pgTargetAddr)
	proxiedRunDSN := strings.Replace(env.runDSN, pgTargetAddr, pgProxy.Addr(), 1)
	if proxiedRunDSN == env.runDSN {
		t.Fatalf("failed to route runtime DSN through PG TCP fault proxy (target=%s)", pgTargetAddr)
	}

	// Point Kafka at an unreachable closed port to prove transient Kafka outage does NOT break admission readiness!
	deadKafkaAddr := freeLocalAddr(t)

	addr := freeLocalAddr(t)
	pipe := map[string]any{
		"id": "pipe-ready", "revision": "1", "enabled": true,
		"processor_id": "transform", "processor_version": "1.0.0",
		"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
		"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
		"destination_topic": env.topic, "partition_key_mode": "payload_field",
		"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
	}
	cfg := writeBusinessConfig(t, fix.dir, "cfgReady.json", baseBusinessDoc(fix, addr, proxiedRunDSN, []string{deadKafkaAddr}, env.topic, []map[string]any{pipe}))

	runCtx, cancelRun := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- bootstrap.RunBusinessWithOptions(runCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
			ReadinessInterval: 60 * time.Millisecond,
			KafkaDialer:       newIsolatedKafkaTestDialer(deadKafkaAddr),
		})
	}()
	stopped := false
	t.Cleanup(func() {
		cancelRun()
		if !stopped {
			<-done
		}
	})
	baseURL := "http://" + addr

	// 1. Even with Kafka unreachable, business /readyz is 200 and durable POST /api/v1/jobs succeeds (202)!
	waitHTTPStatus(t, baseURL+"/readyz", http.StatusOK, 10*time.Second)
	waitHTTPStatus(t, baseURL+"/healthz", http.StatusOK, 2*time.Second)

	req, _ := http.NewRequest(http.MethodPost, baseURL+"/api/v1/jobs", strings.NewReader(`{"pipeline":"pipe-ready","payload":{"entity_id":"ent-r1","value":5}}`))
	req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "f02-kafka-down-admit")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("durable admission while Kafka down = (%v, %v), want 202", resp, err)
	}
	resp.Body.Close()

	// 2. Shared capacity integrity gate becomes blocked -> /readyz becomes 503 while /healthz stays 200!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.capacity SET active_jobs = active_jobs + 9 WHERE id = 1`)
	if _, err := store.ReconcileCapacity(ctx); !errors.Is(err, application.ErrCapacityDrift) {
		t.Fatalf("expected ErrCapacityDrift, got %v", err)
	}
	waitHTTPStatus(t, baseURL+"/readyz", http.StatusServiceUnavailable, 3*time.Second)
	waitHTTPStatus(t, baseURL+"/healthz", http.StatusOK, 1*time.Second)

	// 3. Authorized repair + ReconcileCapacity clears gate -> /readyz recovers to 200!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.capacity SET active_jobs = active_jobs - 9 WHERE id = 1`)
	if _, err := store.ReconcileCapacity(ctx); err != nil {
		t.Fatalf("ReconcileCapacity after repair: %v", err)
	}
	waitHTTPStatus(t, baseURL+"/readyz", http.StatusOK, 3*time.Second)

	// 4. Real PostgreSQL becomes unavailable (proxy blackout) -> /readyz drops to 503 while /healthz stays 200!
	pgProxy.SetBlackout(true)
	waitHTTPStatus(t, baseURL+"/readyz", http.StatusServiceUnavailable, 5*time.Second)
	waitHTTPStatus(t, baseURL+"/healthz", http.StatusOK, 1*time.Second)

	// 5. Real PostgreSQL recovers -> /readyz automatically recovers to 200!
	pgProxy.SetBlackout(false)
	waitHTTPStatus(t, baseURL+"/readyz", http.StatusOK, 5*time.Second)

	// 6. Shutdown immediately flips readiness false and exits cleanly!
	cancelRun()
	runErr := <-done
	stopped = true
	if runErr != nil {
		t.Fatalf("F02 shutdown error: %v", runErr)
	}
}

// cooperativeSlowProcessor blocks inside Process until released or ctx is canceled,
// enabling deterministic F03 active-drain and grace-deadline tests.
type cooperativeSlowProcessor struct {
	key        domain.ProcessorKey
	inner      *transform.Processor
	startedCh  chan domain.JobID
	releaseCh  <-chan struct{}
	canceledCh chan domain.JobID
}

func (p *cooperativeSlowProcessor) Key() domain.ProcessorKey { return p.key }

func (p *cooperativeSlowProcessor) Process(ctx context.Context, in application.ProcessInput) (application.ProcessResult, error) {
	select {
	case p.startedCh <- in.JobID():
	default:
	}
	select {
	case <-p.releaseCh:
		return p.inner.Process(ctx, in)
	case <-ctx.Done():
		select {
		case p.canceledCh <- in.JobID():
		default:
		}
		return application.ProcessResult{}, ctx.Err()
	}
}

// =============================================================================
// F03: Stop-Claim Barrier, Active Drain Completion, and Grace Deadline Expiry
// =============================================================================
func TestPR05F03ActiveDrainStopClaimAndGraceExpiry(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	_ = resetPR05DB(t, env)
	fix := makeFixFixture(t)

	slowID, _ := domain.ParseProcessorID("slow-transform")
	slowVer, _ := domain.ParseProcessorVersion("1.0.0")
	slowKey, _ := domain.NewProcessorKey(slowID, slowVer)

	migPool, err := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
	if err != nil {
		t.Fatal(err)
	}
	defer migPool.Close()

	// Part 1: Cooperative active processor drains cleanly during shutdown while stop-claim prevents job 2!
	t.Run("stop_claim_and_active_drain_completes", func(t *testing.T) {
		startedCh := make(chan domain.JobID, 4)
		releaseCh := make(chan struct{})
		canceledCh := make(chan domain.JobID, 4)
		slowProc := &cooperativeSlowProcessor{
			key: slowKey, inner: transform.New(),
			startedCh: startedCh, releaseCh: releaseCh, canceledCh: canceledCh,
		}

		addr := freeLocalAddr(t)
		pipe := map[string]any{
			"id": "pipe-drain", "revision": "1", "enabled": true,
			"processor_id": "slow-transform", "processor_version": "1.0.0",
			"input_schema_id": "input-v1", "input_schema_file": fix.inSchemaFile,
			"output_schema_id": "output-v1", "output_schema_file": fix.outSchemaFile,
			"destination_topic": env.topic, "partition_key_mode": "payload_field",
			"partition_key_field": "entity_id", "event_type": "eventworks.job.processed",
		}
		doc := baseBusinessDoc(fix, addr, env.runDSN, env.brokers, env.topic, []map[string]any{pipe})
		rt := doc["runtime"].(map[string]any)
		rt["worker_slots"] = 1
		rt["claim_batch_size"] = 1
		rt["shutdown_timeout_seconds"] = 8
		cfg := writeBusinessConfig(t, fix.dir, "cfgDrain.json", doc)

		runCtx, cancelRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- bootstrap.RunBusinessWithOptions(runCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
				ReadinessInterval: 50 * time.Millisecond,
				ExtraProcessors:   []application.ProcessorRegistration{{Key: slowKey, Processor: slowProc}},
				KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
			})
		}()
		waitHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK, 10*time.Second)

		// Admit 2 jobs: worker_slots=1 so job 1 starts processing while job 2 stays ACCEPTED.
		admitJob := func(key string) string {
			req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/jobs", strings.NewReader(`{"pipeline":"pipe-drain","payload":{"entity_id":"ent-d","value":12}}`))
			req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", key)
			resp, err := http.DefaultClient.Do(req)
			if err != nil || resp.StatusCode != http.StatusAccepted {
				t.Fatalf("admit %s = (%v, %v)", key, resp, err)
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			var m map[string]any
			_ = json.Unmarshal(b, &m)
			return m["job_id"].(string)
		}
		job1 := admitJob("f03-drain-1")
		job2 := admitJob("f03-drain-2")

		// Wait for job1 to enter active Process().
		select {
		case got := <-startedCh:
			if got.String() != job1 {
				t.Fatalf("started job = %s, want %s", got, job1)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for job1 to start")
		}

		// Trigger shutdown while job1 is actively executing!
		shutdownStart := time.Now()
		cancelRun()
		time.Sleep(150 * time.Millisecond)

		// Release job1 during drain window -> job1 MUST finish T4 (PUBLISH_PENDING or COMPLETED),
		// while job2 MUST stay ACCEPTED (stop-claim barrier prevented new claims!).
		close(releaseCh)
		if err := <-done; err != nil {
			t.Fatalf("clean drain shutdown failed: %v", err)
		}
		elapsed := time.Since(shutdownStart)

		var st1, st2 string
		_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, job1).Scan(&st1)
		_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, job2).Scan(&st2)
		if st1 != "PUBLISH_PENDING" && st1 != "COMPLETED" {
			t.Fatalf("drained job1 status = %s, want PUBLISH_PENDING or COMPLETED", st1)
		}
		if st2 != "ACCEPTED" {
			t.Fatalf("stop-claim barrier violated: job2 status = %s, want ACCEPTED", st2)
		}
		t.Logf("F03 active drain completed in %s (job1=%s, job2=%s)", elapsed, st1, st2)
	})

	// Part 2: Grace deadline expiry cancels blocked cooperative processor boundedly and leaves recoverable DB state!
	t.Run("grace_deadline_expiry_cancels_and_stays_recoverable", func(t *testing.T) {
		_ = resetPR05DB(t, env)
		startedCh := make(chan domain.JobID, 4)
		neverRelease := make(chan struct{})
		canceledCh := make(chan domain.JobID, 4)
		slowProc := &cooperativeSlowProcessor{
			key: slowKey, inner: transform.New(),
			startedCh: startedCh, releaseCh: neverRelease, canceledCh: canceledCh,
		}

		addr := freeLocalAddr(t)
		pipe := map[string]any{
			"id": "pipe-grace", "revision": "1", "enabled": true,
			"processor_id": "slow-transform", "processor_version": "1.0.0",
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
		cfg := writeBusinessConfig(t, fix.dir, "cfgGrace.json", doc)

		runCtx, cancelRun := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- bootstrap.RunBusinessWithOptions(runCtx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)), bootstrap.BusinessOptions{
				ReadinessInterval: 50 * time.Millisecond,
				ExtraProcessors:   []application.ProcessorRegistration{{Key: slowKey, Processor: slowProc}},
				KafkaDialer:       newIsolatedKafkaTestDialer(env.brokers...),
			})
		}()
		waitHTTPStatus(t, "http://"+addr+"/readyz", http.StatusOK, 10*time.Second)

		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/api/v1/jobs", strings.NewReader(`{"pipeline":"pipe-grace","payload":{"entity_id":"ent-g","value":9}}`))
		req.Header.Set("Authorization", "Bearer "+fix.aliceTok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "f03-grace-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusAccepted {
			t.Fatalf("admit grace job = (%v, %v)", resp, err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		jobID := m["job_id"].(string)

		<-startedCh
		start := time.Now()
		cancelRun()
		if err := <-done; err != nil {
			t.Fatalf("grace expiry cooperative cancellation returned error: %v", err)
		}
		elapsed := time.Since(start)
		if elapsed > 6500*time.Millisecond {
			t.Fatalf("shutdown exceeded bounded 5s grace budget: %s", elapsed)
		}
		select {
		case <-canceledCh:
		default:
			t.Fatal("blocked cooperative processor was not canceled at grace deadline")
		}
		var st string
		_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, jobID).Scan(&st)
		if st != "PROCESSING" {
			t.Fatalf("grace-canceled job status = %s, want recoverable PROCESSING (never false COMPLETED/FAILED)", st)
		}
		t.Logf("F03 grace deadline expiry canceled cooperatively in %s (recoverable status=%s)", elapsed, st)
	})
}

// =============================================================================
// F08: Real Kafka Response Stall, Broker Outage/Recovery, Buffer Pressure, Broker ACL
// =============================================================================
func TestPR05F08KafkaResponseStallBufferPressureOutageAndACL(t *testing.T) {
	env := requirePR05LiveEnv(t)
	ctx := context.Background()
	store := resetPR05DB(t, env)

	// 1. Controlled in-flight ACK response stall + broker outage/recovery via TCP proxy to real Kafka 3.9.0!
	t.Run("inflight_response_stall_and_broker_outage_durable_retry", func(t *testing.T) {
		kafkaProxy := startTCPFaultProxy(t, env.brokers[0])

		// Seed one PUBLISH_PENDING job in real PostgreSQL.
		pipeID, _ := domain.ParsePipelineID("f08-pipe")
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
		_ = store.PutRevision(ctx, snap)
		_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: pipeID, ActiveRevision: rev, Enabled: true})

		// Admit & process to PUBLISH_PENDING.
		authz, _ := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
			"submitter": {Capabilities: []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob}, AllowAllPipelines: true},
		}, nil)
		alice, _ := application.NewPrincipal("https://idp.test", "alice", []string{"submitter"}, nil)
		body := []byte(`{"entity_id":"ent-f08-stall","value":42}`)
		idemKey, _ := application.ParseIdempotencyKey("f08-stall-key")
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
			WorkerOwner: "w-f08", WorkerSlots: 1, ClaimBatchSize: 1,
			PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
			LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
			RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
			MaxLogicalBytes: 512 << 20,
		}, store, store, reg, newSchemaCompiler())
		if n, err := wp.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("worker seed = (%d, %v)", n, err)
		}

		// Create reusable producer pointed at proxy; stall broker responses!
		prod, err := kafka.NewProducer(kafka.Config{
			Brokers: []string{kafkaProxy.Addr()}, ClientID: "ew-f08-stall",
			AllowedTopics: []string{env.topic}, DeliveryTimeout: 8 * time.Second,
			RequestTimeout: 2 * time.Second, RequestRetries: 2,
			MaxBufferedRecords: 16, MaxBufferedBytes: 4 << 20,
			MaxRecordValueBytes: 262144, MaxKeyBytes: 256, MaxProducerBatchBytes: 524288,
			RequireTLS: false, AllowInsecureTestMode: true,
			Dialer: newIsolatedKafkaTestDialer(kafkaProxy.Addr(), env.brokers[0]),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer prod.Close()

		relay, _ := publication.NewRelayPool(publication.RelayPoolConfig{
			RelayOwner: "relay-f08", RelaySlots: 1, ClaimBatchSize: 1,
			PollInterval: 20 * time.Millisecond, DeliveryTimeout: 1200 * time.Millisecond,
			LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
			RetryBaseDelay: 0, RetryMaxDelay: 0, CommitTimeout: 2 * time.Second,
		}, store, prod)

		// Attempt 1: Stall broker responses -> MUST time out boundedly as AMBIGUOUS -> RETRYING!
		kafkaProxy.SetStallResponses(true)
		startStall := time.Now()
		if n, err := relay.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("stalled relay ProcessOnce = (%d, %v)", n, err)
		}
		stallElapsed := time.Since(startStall)
		if stallElapsed > 4*time.Second {
			t.Fatalf("response stall not bounded: %s", stallElapsed)
		}

		migPool, _ := postgres.OpenPool(ctx, pgCfgFor(env.migDSN))
		defer migPool.Close()
		var jobSt, pubSt, evtID string
		_ = migPool.QueryRow(ctx, `SELECT j.status, p.state, p.event_id FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id=j.id WHERE j.id=$1`, out.Job.JobID.String()).Scan(&jobSt, &pubSt, &evtID)
		if jobSt != "PUBLISH_RETRYING" || pubSt != "RETRYING" {
			t.Fatalf("after response stall: job=%s pub=%s, want (PUBLISH_RETRYING, RETRYING)", jobSt, pubSt)
		}

		// Attempt 2: Full broker outage (blackout) -> stays RETRYING (durable retry)!
		kafkaProxy.SetStallResponses(false)
		kafkaProxy.SetBlackout(true)
		if n, err := relay.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("blackout relay ProcessOnce = (%d, %v)", n, err)
		}
		_ = migPool.QueryRow(ctx, `SELECT j.status, p.state FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id=j.id WHERE j.id=$1`, out.Job.JobID.String()).Scan(&jobSt, &pubSt)
		if jobSt != "PUBLISH_RETRYING" || pubSt != "RETRYING" {
			t.Fatalf("after blackout: job=%s pub=%s, want (PUBLISH_RETRYING, RETRYING)", jobSt, pubSt)
		}

		// Attempt 3: Broker recovers -> relay delivers exact immutable event_id -> COMPLETED (zero processor rerun)!
		kafkaProxy.SetBlackout(false)
		time.Sleep(350 * time.Millisecond)
		relayRecover, _ := publication.NewRelayPool(publication.RelayPoolConfig{
			RelayOwner: "relay-f08-recover", RelaySlots: 1, ClaimBatchSize: 1,
			PollInterval: 20 * time.Millisecond, DeliveryTimeout: 8 * time.Second,
			LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
			RetryBaseDelay: 0, RetryMaxDelay: 0, CommitTimeout: 2 * time.Second,
		}, store, prod)
		if n, err := relayRecover.ProcessOnce(ctx); err != nil || n != 1 {
			t.Fatalf("recovered relay ProcessOnce = (%d, %v)", n, err)
		}
		var procAtt, pubAtt int
		var evtAfter string
		var failCode *string
		_ = migPool.QueryRow(ctx, `SELECT j.status, j.process_attempt_total, p.state, p.attempt_total, p.event_id, p.failure_code FROM eventworks.jobs j JOIN eventworks.publications p ON p.job_id=j.id WHERE j.id=$1`, out.Job.JobID.String()).Scan(&jobSt, &procAtt, &pubSt, &pubAtt, &evtAfter, &failCode)
		if jobSt != "COMPLETED" || pubSt != "ACKED" || procAtt != 1 || pubAtt != 3 || evtAfter != evtID {
			fc := "<nil>"
			if failCode != nil {
				fc = *failCode
			}
			t.Fatalf("after recovery: job=%s procAtt=%d pub=%s pubAtt=%d evt=%s failCode=%s", jobSt, procAtt, pubSt, pubAtt, evtAfter, fc)
		}
		t.Logf("F08 response stall (%s) + broker outage + recovery -> COMPLETED on attempt 3 with identical event_id=%s and processing_attempts=1", stallElapsed, evtID)
	})

	// 2. Producer buffer pressure (MaxBufferedRecords: 1) under stalled broker -> bounded KAFKA_BUFFER_FULL!
	t.Run("producer_buffer_pressure_bounded", func(t *testing.T) {
		kafkaProxy := startTCPFaultProxy(t, env.brokers[0])
		kafkaProxy.SetStallResponses(true)
		prod, err := kafka.NewProducer(kafka.Config{
			Brokers: []string{kafkaProxy.Addr()}, ClientID: "ew-f08-buf",
			AllowedTopics: []string{env.topic}, DeliveryTimeout: 2 * time.Second,
			RequestTimeout: 1 * time.Second, RequestRetries: 0,
			MaxBufferedRecords: 1, MaxBufferedBytes: 1 << 20,
			MaxRecordValueBytes: 262144, MaxKeyBytes: 256, MaxProducerBatchBytes: 524288,
			RequireTLS: false, AllowInsecureTestMode: true,
			Dialer: newIsolatedKafkaTestDialer(kafkaProxy.Addr(), env.brokers[0]),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			kafkaProxy.SetBlackout(true)
			prod.Close()
		}()

		const concurrency = 6
		var wg sync.WaitGroup
		var sawBoundedErr atomic.Int32
		for i := 0; i < concurrency; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				evID, _ := domain.ParseEventID("evt_buf_0" + string(rune('a'+idx)))
				jID, _ := domain.ParseJobID("job_buf_0" + string(rune('a'+idx)))
				val := json.RawMessage(`{"event_id":"` + evID.String() + `","job_id":"` + jID.String() + `"}`)
				rec, _ := application.NewPublicationRecord(evID, jID, env.topic, []byte("k"), val, nil)
				pCtx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
				defer cancel()
				if _, err := prod.Publish(pCtx, rec); err != nil {
					retryable, _, _ := application.ClassifyPublishError(err)
					if retryable {
						sawBoundedErr.Add(1)
					}
				}
			}(i)
		}
		wg.Wait()
		if sawBoundedErr.Load() != concurrency {
			t.Fatalf("buffer pressure bounded retryable errors = %d, want %d", sawBoundedErr.Load(), concurrency)
		}
	})

	// 3. Real broker ACL denial (distinct from local TOPIC_NOT_AUTHORIZED) when ACL-enforced test broker is provided!
	t.Run("real_broker_acl_denial", func(t *testing.T) {
		if len(env.aclBrokers) == 0 || env.aclDeniedTopic == "" {
			t.Skip("real broker ACL denial requires EVENTWORKS_TEST_KAFKA_ACL_BROKERS and EVENTWORKS_TEST_KAFKA_ACL_DENIED_TOPIC")
		}
		aclProd, err := kafka.NewProducer(kafka.Config{
			Brokers: env.aclBrokers, ClientID: "ew-f08-acl",
			// Topic IS in local allowlist so request reaches the real broker and triggers broker TOPIC_AUTHORIZATION_FAILED!
			AllowedTopics: []string{env.aclDeniedTopic}, DeliveryTimeout: 5 * time.Second,
			RequestTimeout: 2 * time.Second, RequestRetries: 0,
			MaxBufferedRecords: 8, MaxBufferedBytes: 1 << 20,
			MaxRecordValueBytes: 262144, MaxKeyBytes: 256, MaxProducerBatchBytes: 524288,
			RequireTLS: false, AllowInsecureTestMode: true,
			Dialer: newIsolatedKafkaTestDialer(env.aclBrokers...),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer aclProd.Close()

		evID, _ := domain.ParseEventID("evt_f08_acl_01")
		jID, _ := domain.ParseJobID("job_f08_acl_01")
		rec, err := application.NewPublicationRecord(evID, jID, env.aclDeniedTopic, []byte("k1"),
			json.RawMessage(`{"event_id":"evt_f08_acl_01","job_id":"job_f08_acl_01"}`), nil)
		if err != nil {
			t.Fatal(err)
		}
		_, pubErr := aclProd.Publish(ctx, rec)
		retryable, code, _ := application.ClassifyPublishError(pubErr)
		if pubErr == nil || retryable || code != "KAFKA_ACL_DENIED" {
			t.Fatalf("real broker ACL denial = (retryable=%t, code=%s, err=%v), want permanent KAFKA_ACL_DENIED", retryable, code, pubErr)
		}
		t.Logf("F08 verified REAL Apache Kafka broker ACL denial: code=%s (distinct from local TOPIC_NOT_AUTHORIZED)", code)
	})
}

func waitHTTPStatus(t *testing.T, url string, wantStatus int, timeout time.Duration) {
	t.Helper()
	cl := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(timeout)
	var lastCode int
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := cl.Get(url)
		if err == nil {
			lastCode = resp.StatusCode
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == wantStatus {
				return
			}
		} else {
			lastErr = err
		}
		time.Sleep(35 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s status=%d (lastCode=%d lastErr=%v)", url, wantStatus, lastCode, lastErr)
}

func newSchemaCompiler() application.SchemaCompiler {
	return schema.NewCompiler(schema.DefaultValidatorOptions())
}
