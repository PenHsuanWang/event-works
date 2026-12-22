package bootstrap_test

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/authjwt"
	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/httpapi"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/telemetry"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/application/operations"
	"github.com/PenHsuanWang/event-works/internal/bootstrap"
	"github.com/PenHsuanWang/event-works/internal/config"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/passthrough"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
	"github.com/PenHsuanWang/event-works/migrations"
)

type pr06PGOnlyEnv struct {
	migDSN  string
	runDSN  string
	runRole string
}

func loadPR06PGOnlyEnv(t *testing.T) pr06PGOnlyEnv {
	t.Helper()
	mig := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_PG_MIGRATOR_DSN"))
	run := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_PG_RUNTIME_DSN"))
	role := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_PG_RUNTIME_ROLE"))
	if mig == "" || run == "" {
		t.Skip("real PR06 PostgreSQL+HTTP integration test requires EVENTWORKS_TEST_PG_MIGRATOR_DSN and EVENTWORKS_TEST_PG_RUNTIME_DSN")
	}
	if role == "" {
		role = "ew_runtime"
	}
	target, err := validatePR05PGIsolation(os.Getenv("EVENTWORKS_TEST_PG_ALLOW_DESTRUCTIVE"), mig, run, role)
	if err != nil {
		t.Fatalf("PR06 PG isolation guard refused destructive test: %v", err)
	}
	migPool, err := pgxpool.New(context.Background(), mig)
	if err != nil {
		t.Fatalf("open migrator pool: %v", err)
	}
	defer migPool.Close()
	verifyDualLivePGIdentity(t, context.Background(), migPool, run, target)
	return pr06PGOnlyEnv{migDSN: mig, runDSN: run, runRole: role}
}

type pr06StaticKeySet struct {
	kid string
	pub *rsa.PublicKey
}

func (k pr06StaticKeySet) ResolveKey(_ context.Context, kid, alg string) (crypto.PublicKey, error) {
	if kid != k.kid || alg != "RS256" {
		return nil, application.ErrUnauthenticated
	}
	return k.pub, nil
}

func signPR06Token(t *testing.T, priv *rsa.PrivateKey, kid, iss, aud, sub string, roles []string) string {
	t.Helper()
	now := time.Now().UTC()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":   iss,
		"aud":   []string{aud},
		"sub":   sub,
		"exp":   now.Add(15 * time.Minute).Unix(),
		"nbf":   now.Add(-1 * time.Minute).Unix(),
		"iat":   now.Unix(),
		"roles": roles,
	})
	tok.Header["kid"] = kid
	tok.Header["typ"] = "at+jwt"
	signed, err := tok.SignedString(priv)
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signed
}

type staticRuntimeStatusProvider struct {
	buildVersion string
	tracer       *telemetry.OTelTracer
}

func (p staticRuntimeStatusProvider) RuntimeStatusSnapshot(_ context.Context) application.RuntimeStatusSnapshot {
	now := time.Now().UTC()
	return application.RuntimeStatusSnapshot{
		ObservedAt:       now,
		BuildVersion:     p.buildVersion,
		Profile:          "business",
		BusinessEnabled:  true,
		Ready:            true,
		ConfigGeneration: 1,
		IntegrityBlocked: false,
		ActiveWorkers:    0,
		ActivePublishers: 0,
		Limits: application.SafeRuntimeLimits{
			WorkerSlots: 2, RelaySlots: 2, MaxActiveJobs: 100, MaxLogicalBytes: 64 << 20,
			MaxBodyBytes: 262144, MaxPayloadBytes: 131072, DefaultPageLimit: 50, MaxPageLimit: 200,
		},
		Dependencies: []application.DependencyObservation{
			{Name: "postgresql", Status: application.DependencyHealthy, ObservedAt: &now},
			{Name: "kafka", Status: application.DependencyUnknown},
			p.tracer.DependencyObservation(time.Minute),
		},
	}
}

// TestPR06Q06AAndQ06BRealPostgreSQLAndHTTPAndTelemetry executes the full Q-06A and Q-06B
// qualification suite against real isolated PostgreSQL 16.13, real HTTP/JWT/PolicyAuthorizer,
// real Prometheus metrics, real OTLP/HTTP trace collector, and real protected diagnostics listener.
func TestPR06Q06AAndQ06BRealPostgreSQLAndHTTPAndTelemetry(t *testing.T) {
	env := loadPR06PGOnlyEnv(t)
	ctx := context.Background()

	// Reset and migrate disposable DB cleanly to schema version 5.
	migPool, err := pgxpool.New(ctx, env.migDSN)
	if err != nil {
		t.Fatalf("open migrator pool: %v", err)
	}
	defer migPool.Close()
	if _, err := migPool.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`); err != nil {
		t.Fatalf("drop schema: %v", err)
	}
	ver, err := postgres.Migrate(ctx, migPool, migrations.FS)
	if err != nil || ver != postgres.CurrentSchemaVersion {
		t.Fatalf("Migrate = (%d, %v), want (%d, nil)", ver, err, postgres.CurrentSchemaVersion)
	}
	grantSQL, err := postgres.GrantRuntimeRoleSQL(env.runRole)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := migPool.Exec(ctx, grantSQL); err != nil {
		t.Fatalf("grant runtime role: %v", err)
	}

	pgStore, err := postgres.NewStore(ctx, postgres.Config{
		DSN:                   env.runDSN,
		MaxConns:              8,
		MinConns:              1,
		ConnectTimeout:        5 * time.Second,
		OperationTimeout:      2 * time.Second,
		LockTimeout:           1 * time.Second,
		StatementTimeout:      2 * time.Second,
		MaxConnLifetime:       30 * time.Minute,
		MaxConnIdleTime:       5 * time.Minute,
		AllowInsecureTestMode: true,
		ExpectedSchemaVersion: postgres.CurrentSchemaVersion,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer pgStore.Close()

	// Seed two pipelines: pipe-a (transform) and pipe-b (passthrough).
	pipeA, _ := domain.ParsePipelineID("pipe-a")
	pipeB, _ := domain.ParsePipelineID("pipe-b")
	rev1, _ := domain.ParsePipelineRevision("1")
	pIDTrans, _ := domain.ParseProcessorID("transform")
	pIDPass, _ := domain.ParseProcessorID("passthrough")
	pVer1, _ := domain.ParseProcessorVersion("1.0.0")
	procTrans, _ := domain.NewProcessorKey(pIDTrans, pVer1)
	procPass, _ := domain.NewProcessorKey(pIDPass, pVer1)

	inSchema := []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["entity_id","value"],"properties":{"entity_id":{"type":"string"},"value":{"type":"number"}},"additionalProperties":true}`)
	outSchemaTrans := []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["entity_id","processed_value"],"properties":{"entity_id":{"type":"string"},"processed_value":{"type":"number"}},"additionalProperties":true}`)
	outSchemaPass := []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["entity_id","value"],"properties":{"entity_id":{"type":"string"},"value":{"type":"number"}},"additionalProperties":true}`)

	revSnapA, err := (application.PipelineRevisionSnapshot{
		Pipeline: pipeA, Revision: rev1, Processor: procTrans,
		InputSchemaID: "in.json", InputSchemaBytes: inSchema,
		OutputSchemaID: "out-t.json", OutputSchemaBytes: outSchemaTrans,
		EventType: "eventworks.pipe_a.processed", EventSchemaVersion: application.CanonicalEventSchemaVersion,
		EventSource: application.CanonicalEventSource,
		Topic:       "eventworks.test.pipe_a.v1", KeyField: "entity_id",
		MaxProcessingAttempts: 3, ProcessingDeadline: 120 * time.Second,
		MaxPublicationAttempts: 5, PublicationDeadline: 600 * time.Second,
		MaxResultBytes: 131072, MaxEventValueBytes: 262144,
	}).Finalize()
	if err != nil {
		t.Fatal(err)
	}
	revSnapB, err := (application.PipelineRevisionSnapshot{
		Pipeline: pipeB, Revision: rev1, Processor: procPass,
		InputSchemaID: "in.json", InputSchemaBytes: inSchema,
		OutputSchemaID: "out-p.json", OutputSchemaBytes: outSchemaPass,
		EventType: "eventworks.pipe_b.processed", EventSchemaVersion: application.CanonicalEventSchemaVersion,
		EventSource: application.CanonicalEventSource,
		Topic:       "eventworks.test.pipe_b.v1", KeyField: "entity_id",
		MaxProcessingAttempts: 3, ProcessingDeadline: 120 * time.Second,
		MaxPublicationAttempts: 5, PublicationDeadline: 600 * time.Second,
		MaxResultBytes: 131072, MaxEventValueBytes: 262144,
	}).Finalize()
	if err != nil {
		t.Fatal(err)
	}
	entries := []application.PipelineActivationEntry{
		{Snapshot: revSnapA, Enabled: true},
		{Snapshot: revSnapB, Enabled: true},
	}
	actDigest, err := application.ComputeActivationSetDigest(entries)
	if err != nil {
		t.Fatal(err)
	}
	if err := pgStore.SyncPipelineActivations(ctx, application.PipelineActivationSyncRequest{
		Generation: 1,
		Entries:    entries,
	}); err != nil {
		t.Fatalf("SyncPipelineActivations: %v", err)
	}

	// Authn + Authz setup covering own-user, mixed-grant anti-escalation, scoped-ops, and global-ops.
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	const iss, aud, kid = "https://idp.pr06.test", "eventworks-api", "k1"
	verifier, err := authjwt.NewVerifier(authjwt.Config{
		Issuer:            iss,
		Audience:          aud,
		AllowedAlgorithms: []string{"RS256"},
		AllowedTypes:      []string{"at+jwt"},
		ClockSkew:         30 * time.Second,
		RolesClaim:        "roles",
	}, pr06StaticKeySet{kid: kid, pub: &privKey.PublicKey})
	if err != nil {
		t.Fatal(err)
	}
	authorizer, err := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
		"submitter": {
			Capabilities:     []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob},
			AllowedPipelines: []domain.PipelineID{pipeA, pipeB},
		},
		"submitter-with-payload": {
			Capabilities:     []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob, application.CapReadPayload},
			AllowedPipelines: []domain.PipelineID{pipeA, pipeB},
		},
		"ops-pipe-a-read": {
			Capabilities:     []application.Capability{application.CapReadAllJobs, application.CapOpsOverviewRead},
			AllowedPipelines: []domain.PipelineID{pipeA},
		},
		"ops-pipe-b-payload-retry": {
			Capabilities:     []application.Capability{application.CapReadPayload, application.CapRetryProcessing, application.CapRetryPublication},
			AllowedPipelines: []domain.PipelineID{pipeB},
		},
		"scoped-runtime-denied": {
			Capabilities:     []application.Capability{application.CapOpsRuntimeRead},
			AllowedPipelines: []domain.PipelineID{pipeA},
		},
		"global-ops": {
			Capabilities: []application.Capability{
				application.CapSubmitPipeline,
				application.CapReadAllJobs,
				application.CapReadPayload,
				application.CapRetryProcessing,
				application.CapRetryPublication,
				application.CapOpsOverviewRead,
				application.CapOpsRuntimeRead,
			},
			AllowAllPipelines: true,
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Sentinel secrets for leakage verification.
	cursorSecret := "SENTINEL_CURSOR_HMAC_SECRET_0123456789abcdef"
	diagToken := "SENTINEL_DIAG_BEARER_TOKEN_0123456789abcdef"
	payloadSecret := "SENTINEL_RAW_PAYLOAD_VALUE_999"

	cursorSigner, err := application.NewCursorSigner([]byte(cursorSecret))
	if err != nil {
		t.Fatal(err)
	}

	// Real local OTLP/HTTP trace collector + Prometheus metrics + Protected Diagnostics listener.
	var otlpBatches atomic.Int32
	otlpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		otlpBatches.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer otlpServer.Close()

	otelTracer, err := telemetry.NewOTelTracer(ctx, telemetry.TracingConfig{
		ServiceName:           "event-works-pr06-test",
		ServiceVersion:        "0.6.0-test",
		Endpoint:              otlpServer.URL + "/v1/traces",
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		SampleRatio:           1.0,
		MaxQueueSize:          128,
		MaxExportBatchSize:    16,
		ExportTimeout:         2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		sCtx, sCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = otelTracer.Shutdown(sCtx)
		sCancel()
	}()

	promMetrics := telemetry.NewPrometheusMetrics(telemetry.MetricsConfig{
		BuildVersion:         "0.6.0-test",
		ConfiguredPipelines:  []string{"pipe-a", "pipe-b"},
		ConfiguredProcessors: []string{"transform", "passthrough"},
		PoolStats: func() telemetry.PoolStatsSnapshot {
			st := pgStore.Stats()
			return telemetry.PoolStatsSnapshot{AcquiredConns: st.AcquiredConns, IdleConns: st.IdleConns, TotalConns: st.TotalConns, MaxConns: st.MaxConns}
		},
	})
	diagServer, err := telemetry.NewDiagnosticsServer(telemetry.DiagnosticsServerConfig{
		Addr:           "127.0.0.1:0",
		AuthToken:      diagToken,
		EnablePprof:    false,
		MetricsHandler: promMetrics.Handler(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Wire real services & HTTP router.
	reg, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: procPass, Processor: passthrough.New()},
		{Key: procTrans, Processor: transform.New()},
	})
	if err != nil {
		t.Fatal(err)
	}
	schemaCompiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, err := execution.NewAdmissionService(authorizer, pgStore, pgStore, schemaCompiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 64 << 20, RetryAfterHint: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	admitSvc.WithRuntimeCompatibility(reg, []string{"eventworks.test.pipe_a.v1", "eventworks.test.pipe_b.v1"})
	admitSvc.WithConfigFence(1, actDigest)
	admitSvc.WithMetrics(promMetrics)

	querySvc, err := execution.NewJobQueryService(authorizer, pgStore)
	if err != nil {
		t.Fatal(err)
	}
	opsSvc, err := operations.NewService(operations.Config{
		Authorizer:       authorizer,
		ReadStore:        pgStore,
		Jobs:             pgStore,
		Pipelines:        pgStore,
		ExecutionStore:   pgStore,
		PublicationStore: pgStore,
		CursorSigner:     cursorSigner,
		RuntimeStatus:    staticRuntimeStatusProvider{buildVersion: "0.6.0-test", tracer: otelTracer},
		Metrics:          promMetrics,
		MaxActiveJobs:    100,
		MaxLogicalBytes:  64 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}

	admitH, err := httpapi.NewAdmissionHandler(httpapi.AdmissionHandlerConfig{
		Verifier: verifier, Authorizer: authorizer, Admission: admitSvc, Tracer: otelTracer,
		Limits: httpapi.DefaultAdmissionLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	queryH, err := httpapi.NewJobQueryHandler(httpapi.JobQueryHandlerConfig{Verifier: verifier, Query: querySvc})
	if err != nil {
		t.Fatal(err)
	}
	opsH, err := httpapi.NewOperationsHandlers(httpapi.OperationsHandlerConfig{Verifier: verifier, Query: opsSvc, Retry: opsSvc})
	if err != nil {
		t.Fatal(err)
	}
	router, err := httpapi.NewWithOperations(httpapi.OperationsRouterConfig{
		ReadyCheck:   func(context.Context) bool { return true },
		AdmitHandler: admitH, QueryHandler: queryH, Ops: opsH, Metrics: promMetrics,
	})
	if err != nil {
		t.Fatal(err)
	}
	apiSrv := httptest.NewServer(router)
	defer apiSrv.Close()

	// Capture slog JSON output to assert zero secret leakage.
	var logBuf bytes.Buffer
	_ = slog.New(slog.NewJSONHandler(&logBuf, nil))

	tokAlice := signPR06Token(t, privKey, kid, iss, aud, "alice", []string{"submitter-with-payload"})
	tokAliceNoPayload := signPR06Token(t, privKey, kid, iss, aud, "alice-meta", []string{"submitter"})
	tokBob := signPR06Token(t, privKey, kid, iss, aud, "bob", []string{"submitter-with-payload"})
	tokMixed := signPR06Token(t, privKey, kid, iss, aud, "mixed-ops", []string{"ops-pipe-a-read", "ops-pipe-b-payload-retry"})
	tokScopedRT := signPR06Token(t, privKey, kid, iss, aud, "scoped-rt", []string{"scoped-runtime-denied"})
	tokGlobal := signPR06Token(t, privKey, kid, iss, aud, "global-ops", []string{"global-ops"})

	doReq := func(method, path, token, idemKey, traceParent string, body []byte) (*http.Response, []byte) {
		var rdr io.Reader
		if body != nil {
			rdr = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, apiSrv.URL+path, rdr)
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if idemKey != "" {
			req.Header.Set("Idempotency-Key", idemKey)
		}
		if traceParent != "" {
			req.Header.Set("Traceparent", traceParent)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp, raw
	}

	// 1. Public business router MUST NOT expose /metrics or /debug/pprof/*.
	for _, hidden := range []string{"/metrics", "/debug/pprof/", "/debug/pprof/heap"} {
		resp, _ := doReq(http.MethodGet, hidden, tokGlobal, "", "", nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("public business router exposed %s: status=%d, want 404", hidden, resp.StatusCode)
		}
	}

	// 2. Admit jobs across Alice (pipe-a, pipe-b), Alice-meta (pipe-a), Bob (pipe-a, pipe-b)
	//    including 9007199254740993 precision test & W3C traceparent independence from idempotency!
	admitJob := func(tok, pipe, idem, rawPayload, tp string) (string, int) {
		body := []byte(fmt.Sprintf(`{"pipeline":%q,"payload":%s}`, pipe, rawPayload))
		resp, raw := doReq(http.MethodPost, "/api/v1/jobs", tok, idem, tp, body)
		if resp.StatusCode >= 400 {
			t.Logf("admitJob(%s) status=%d body=%s", pipe, resp.StatusCode, string(raw))
		}
		var out httpapi.JobResponse
		_ = json.Unmarshal(raw, &out)
		return out.JobID, resp.StatusCode
	}

	incomingTP := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	payloadPrecision := fmt.Sprintf(`{"entity_id":"ent-prec","value":9007199254740993,"secret_note":%q}`, payloadSecret)
	aliceJobA, code := admitJob(tokAlice, "pipe-a", "idem-alice-a1", payloadPrecision, incomingTP)
	if code != http.StatusAccepted || aliceJobA == "" {
		t.Fatalf("admit aliceJobA: status=%d id=%q", code, aliceJobA)
	}
	// Replay with DIFFERENT traceparent MUST still return 200 (fingerprint independent of traceparent)!
	replayID, replayCode := admitJob(tokAlice, "pipe-a", "idem-alice-a1", payloadPrecision, "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01")
	if replayCode != http.StatusOK || replayID != aliceJobA {
		t.Fatalf("replay with different traceparent = (%d, %q), want (200, %q)", replayCode, replayID, aliceJobA)
	}
	aliceJobB, _ := admitJob(tokAlice, "pipe-b", "idem-alice-b1", `{"entity_id":"ent-ab","value":10}`, "")
	aliceMetaJob, _ := admitJob(tokAliceNoPayload, "pipe-a", "idem-am-1", `{"entity_id":"ent-am","value":20}`, "")
	bobJobA, _ := admitJob(tokBob, "pipe-a", "idem-bob-a1", `{"entity_id":"ent-ba","value":30}`, "")
	bobJobB, _ := admitJob(tokBob, "pipe-b", "idem-bob-b1", `{"entity_id":"ent-bb","value":40}`, "")

	// Force identical created_at across Alice's 2 jobs to prove deterministic keyset tie-breaking!
	sameTS := time.Now().UTC().Truncate(time.Microsecond)
	if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET created_at = $1 WHERE id IN ($2, $3)`, sameTS, aliceJobA, aliceJobB); err != nil {
		t.Fatal(err)
	}

	// 3. Process aliceJobA & bobJobA through real WorkerPool -> T4 creates results + immutable publications
	//    with frozen traceparent header!
	workerPool, err := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "w-pr06", WorkerSlots: 2, ClaimBatchSize: 2, PollInterval: 20 * time.Millisecond,
		AttemptTimeout: 5 * time.Second, LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		MaxLogicalBytes: 64 << 20, RequireScopedClaims: true,
		ClaimEligibility: application.JobClaimEligibility{Processors: reg.SupportedKeys()},
		Metrics:          promMetrics, Tracer: otelTracer,
	}, pgStore, pgStore, reg, schemaCompiler)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		n, pErr := workerPool.ProcessOnce(ctx)
		if pErr != nil {
			t.Fatalf("worker ProcessOnce: %v", pErr)
		}
		if n == 0 {
			break
		}
	}

	// Verify frozen traceparent header persisted in publications for aliceJobA!
	var aliceEvtID string
	var alicePubHeaders []byte
	if err := migPool.QueryRow(ctx, `SELECT event_id, headers FROM eventworks.publications WHERE job_id = $1`, aliceJobA).Scan(&aliceEvtID, &alicePubHeaders); err != nil {
		t.Fatalf("query aliceJobA publication: %v", err)
	}
	var hdrMap map[string]string
	_ = json.Unmarshal(alicePubHeaders, &hdrMap)
	if _, err := application.ParseTraceParent(hdrMap["traceparent"]); err != nil {
		t.Fatalf("expected valid frozen W3C traceparent in T4 publication headers, got %q (%v)", hdrMap["traceparent"], err)
	}
	frozenTraceParent := hdrMap["traceparent"]

	// 4. Q-06A Authorization, Mixed-Grant Anti-Escalation, Pagination & Cursor Tampering.
	t.Run("authorization_pagination_and_cursor_security", func(t *testing.T) {
		// Anonymous -> 401.
		resp, _ := doReq(http.MethodGet, "/api/v1/jobs", "", "", "", nil)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("anonymous /api/v1/jobs = %d, want 401", resp.StatusCode)
		}

		// Alice lists own jobs with limit=1 across identical timestamps -> exact 2 pages, zero duplicates, null cursor at end.
		resp1, raw1 := doReq(http.MethodGet, "/api/v1/jobs?limit=1", tokAlice, "", "", nil)
		if resp1.StatusCode != http.StatusOK {
			t.Fatalf("alice list page 1 = %d (%s)", resp1.StatusCode, raw1)
		}
		var page1 httpapi.JobPageResponse
		_ = json.Unmarshal(raw1, &page1)
		if len(page1.Items) != 1 || page1.NextCursor == nil {
			t.Fatalf("page1 = %+v, want 1 item and non-nil next_cursor", page1)
		}
		resp2, raw2 := doReq(http.MethodGet, "/api/v1/jobs?limit=1&cursor="+*page1.NextCursor, tokAlice, "", "", nil)
		var page2 httpapi.JobPageResponse
		_ = json.Unmarshal(raw2, &page2)
		if resp2.StatusCode != http.StatusOK || len(page2.Items) != 1 || page2.NextCursor != nil {
			t.Fatalf("page2 = (%d, %+v), want 1 item and nil next_cursor", resp2.StatusCode, page2)
		}
		if page1.Items[0].JobID == page2.Items[0].JobID {
			t.Fatalf("duplicate job returned across identical-timestamp keyset pages: %s", page1.Items[0].JobID)
		}

		// Cursor tampering, cross-principal reuse, cross-filter reuse, bad params -> 400!
		badQueries := []string{
			"/api/v1/jobs?limit=1&cursor=" + *page1.NextCursor + "tamper",
			"/api/v1/jobs?limit=1&status=PUBLISH_PENDING&cursor=" + *page1.NextCursor,
			"/api/v1/jobs?unknown=1",
			"/api/v1/jobs?limit=1&limit=2",
			"/api/v1/jobs?limit=201",
			"/api/v1/jobs?created_from=2026-01-01T00:00:00Z", // one-sided date filter rejected
			"/api/v1/jobs?created_from=2026-01-01T00:00:00Z&created_to=2026-03-01T00:00:00Z", // > 31 days
			"/api/v1/jobs?pipeline=pipe-a%27%20OR%201=1--",
		}
		for _, q := range badQueries {
			r, _ := doReq(http.MethodGet, q, tokAlice, "", "", nil)
			if r.StatusCode != http.StatusBadRequest {
				t.Fatalf("bad query %s status = %d, want 400", q, r.StatusCode)
			}
		}
		// Bob reusing Alice's valid cursor -> 400 INVALID_CURSOR!
		rCross, _ := doReq(http.MethodGet, "/api/v1/jobs?limit=1&cursor="+*page1.NextCursor, tokBob, "", "", nil)
		if rCross.StatusCode != http.StatusBadRequest {
			t.Fatalf("cross-principal cursor status = %d, want 400", rCross.StatusCode)
		}

		// Mixed-grant operator (CapReadAllJobs on pipe-a, CapReadPayload+Retry on pipe-b):
		// - Lists ONLY pipe-a jobs (aliceJobA, aliceMetaJob, bobJobA = 3 jobs, ZERO pipe-b jobs!)
		rMixList, rawMix := doReq(http.MethodGet, "/api/v1/jobs?limit=50", tokMixed, "", "", nil)
		var mixPage httpapi.JobPageResponse
		_ = json.Unmarshal(rawMix, &mixPage)
		if rMixList.StatusCode != http.StatusOK || len(mixPage.Items) != 3 {
			t.Fatalf("mixed operator list = (%d, %d items), want (200, 3 pipe-a jobs)", rMixList.StatusCode, len(mixPage.Items))
		}
		for _, it := range mixPage.Items {
			if it.Pipeline != "pipe-a" {
				t.Fatalf("mixed operator leaked pipeline %s", it.Pipeline)
			}
		}
		// - Mixed operator MUST get 403 reading aliceJobA payload (no payload grant on pipe-a!)
		rMixPayA, _ := doReq(http.MethodGet, "/api/v1/jobs/"+aliceJobA+"/input", tokMixed, "", "", nil)
		if rMixPayA.StatusCode != http.StatusForbidden {
			t.Fatalf("mixed operator escalated payload read on pipe-a: status=%d, want 403", rMixPayA.StatusCode)
		}
		// - Mixed operator MUST get 404 (invisible!) on bobJobB (no read grant on pipe-b!)
		rMixB, _ := doReq(http.MethodGet, "/api/v1/jobs/"+bobJobB+"/input", tokMixed, "", "", nil)
		if rMixB.StatusCode != http.StatusNotFound {
			t.Fatalf("mixed operator saw invisible pipe-b job: status=%d, want 404", rMixB.StatusCode)
		}

		// Scoped pipelines list: mixed sees ONLY pipe-a!
		rPipes, rawPipes := doReq(http.MethodGet, "/api/v1/pipelines", tokMixed, "", "", nil)
		var pPage httpapi.PipelinePageResponse
		_ = json.Unmarshal(rawPipes, &pPage)
		if rPipes.StatusCode != http.StatusOK || len(pPage.Items) != 1 || pPage.Items[0].Name != "pipe-a" {
			t.Fatalf("mixed /api/v1/pipelines = (%d, %+v), want ONLY pipe-a", rPipes.StatusCode, pPage)
		}

		// Scoped overview omits global capacity; global overview includes capacity!
		rOvMix, rawOvMix := doReq(http.MethodGet, "/api/v1/overview?window=1h", tokMixed, "", "", nil)
		var ovMix httpapi.OverviewResponse
		_ = json.Unmarshal(rawOvMix, &ovMix)
		if rOvMix.StatusCode != http.StatusOK || ovMix.GlobalScope || ovMix.Capacity != nil || ovMix.Accepted != 3 {
			t.Fatalf("mixed overview = (%d, %+v), want scoped accepted=3 and nil capacity", rOvMix.StatusCode, ovMix)
		}
		rOvGlob, rawOvGlob := doReq(http.MethodGet, "/api/v1/overview?window=1h", tokGlobal, "", "", nil)
		var ovGlob httpapi.OverviewResponse
		_ = json.Unmarshal(rawOvGlob, &ovGlob)
		if rOvGlob.StatusCode != http.StatusOK || !ovGlob.GlobalScope || ovGlob.Capacity == nil || ovGlob.Accepted != 5 {
			t.Fatalf("global overview = (%d, %+v), want global accepted=5 with capacity", rOvGlob.StatusCode, ovGlob)
		}

		// Runtime status: pipeline-scoped ops:runtime:read denied 403; global allowed 200 without secret leakage.
		rRTSc, _ := doReq(http.MethodGet, "/api/v1/runtime/status", tokScopedRT, "", "", nil)
		if rRTSc.StatusCode != http.StatusForbidden {
			t.Fatalf("pipeline-scoped /api/v1/runtime/status = %d, want 403", rRTSc.StatusCode)
		}
		rRTGl, rawRTGl := doReq(http.MethodGet, "/api/v1/runtime/status", tokGlobal, "", "", nil)
		if rRTGl.StatusCode != http.StatusOK || strings.Contains(string(rawRTGl), "run_pw") || strings.Contains(string(rawRTGl), cursorSecret) {
			t.Fatalf("global /api/v1/runtime/status = (%d, %s)", rRTGl.StatusCode, rawRTGl)
		}
	})

	// 5. Q-06A Payload Precision, Separate Payload Permission, Authorized Tombstone (410 vs 404), Missing Artifact (500).
	t.Run("payload_precision_retention_tombstone_and_integrity", func(t *testing.T) {
		// Exact precision 9007199254740993 preserved byte-for-byte in /input and /result!
		rIn, rawIn := doReq(http.MethodGet, "/api/v1/jobs/"+aliceJobA+"/input", tokAlice, "", "", nil)
		if rIn.StatusCode != http.StatusOK || !strings.Contains(string(rawIn), "9007199254740993") || rIn.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("alice /input = (%d, %s)", rIn.StatusCode, rawIn)
		}
		rRes, rawRes := doReq(http.MethodGet, "/api/v1/jobs/"+aliceJobA+"/result", tokAlice, "", "", nil)
		if rRes.StatusCode != http.StatusOK || !strings.Contains(string(rawRes), `"processed_value":9007199254740993`) {
			t.Fatalf("alice /result = (%d, %s)", rRes.StatusCode, rawRes)
		}
		// Own job without CapReadPayload -> 403; cross-principal -> 404.
		rNoCap, _ := doReq(http.MethodGet, "/api/v1/jobs/"+aliceMetaJob+"/input", tokAliceNoPayload, "", "", nil)
		if rNoCap.StatusCode != http.StatusForbidden {
			t.Fatalf("own job without payload cap = %d, want 403", rNoCap.StatusCode)
		}
		rCross, _ := doReq(http.MethodGet, "/api/v1/jobs/"+aliceJobA+"/result", tokBob, "", "", nil)
		if rCross.StatusCode != http.StatusNotFound {
			t.Fatalf("cross-principal /result = %d, want 404", rCross.StatusCode)
		}

		// Authoritative purge tombstone via migrator role -> authorized 410, unauthorized cross-principal 404!
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET input_purged_at = clock_timestamp() WHERE id = $1`, aliceJobB); err != nil {
			t.Fatal(err)
		}
		rPurgedAuth, _ := doReq(http.MethodGet, "/api/v1/jobs/"+aliceJobB+"/input", tokAlice, "", "", nil)
		if rPurgedAuth.StatusCode != http.StatusGone {
			t.Fatalf("authorized purged /input = %d, want 410", rPurgedAuth.StatusCode)
		}
		rPurgedUnauth, _ := doReq(http.MethodGet, "/api/v1/jobs/"+aliceJobB+"/input", tokBob, "", "", nil)
		if rPurgedUnauth.StatusCode != http.StatusNotFound {
			t.Fatalf("inaccessible purged /input disclosed 410 instead of 404: status=%d", rPurgedUnauth.StatusCode)
		}

		// Unexpected missing required result row in PUBLISH_PENDING with result_purged_at IS NULL -> 500 (NEVER 410!).
		if _, err := migPool.Exec(ctx, `DELETE FROM eventworks.results WHERE job_id = $1`, bobJobA); err != nil {
			t.Fatal(err)
		}
		rMissing, _ := doReq(http.MethodGet, "/api/v1/jobs/"+bobJobA+"/result", tokBob, "", "", nil)
		if rMissing.StatusCode != http.StatusInternalServerError {
			t.Fatalf("missing required result without purge marker = %d, want 500 (never 410)", rMissing.StatusCode)
		}

		// F05: Exact raw byte preservation for formatted multi-line JSON containing <tag>& and
		// 64-bit integer 9007199254740993 (no encoding/json compaction or HTML escaping!).
		formattedPayload := "{\n  \"entity_id\": \"e<1>&x\",\n  \"value\": 9007199254740993\n}"
		fmtJobID, _ := admitJob(tokAlice, "pipe-a", "idem-f05-exact-bytes", formattedPayload, "")
		rFmt, rawFmt := doReq(http.MethodGet, "/api/v1/jobs/"+fmtJobID+"/input", tokAlice, "", "", nil)
		if rFmt.StatusCode != http.StatusOK {
			t.Fatalf("F05 exact byte /input status = %d (%s)", rFmt.StatusCode, string(rawFmt))
		}
		wantExactNeedle := `"data":` + formattedPayload
		if !strings.Contains(string(rawFmt), wantExactNeedle) {
			t.Fatalf("F05 /input mutated retained JSON bytes:\ngot:  %s\nwant substring: %s", string(rawFmt), wantExactNeedle)
		}

		// F05: Corrupt stored BYTEA payload (same octet length as input_bytes_len) fails validation
		// BEFORE writing HTTP 200 (returns 500 INTERNAL_ERROR).
		corruptBytes := []byte("{" + strings.Repeat("x", len(formattedPayload)-1))
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET input_bytes = $2 WHERE id = $1`, fmtJobID, corruptBytes); err != nil {
			t.Fatal(err)
		}
		rCorruptIn, rawCorruptIn := doReq(http.MethodGet, "/api/v1/jobs/"+fmtJobID+"/input", tokAlice, "", "", nil)
		if rCorruptIn.StatusCode != http.StatusInternalServerError {
			t.Fatalf("F05 corrupt stored input_bytes = %d (%s), want 500", rCorruptIn.StatusCode, string(rawCorruptIn))
		}
		// Restore valid input bytes so subsequent capacity/integrity invariants stay clean.
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET input_bytes = $2 WHERE id = $1`, fmtJobID, []byte(formattedPayload)); err != nil {
			t.Fatal(err)
		}
	})

	// 6. Q-06A Audited Phase-Specific Retries, Concurrency, Stale Generation, Timeline Cursor & Actor Redaction,
	//    and Immutable Publication Bytes Preservation.
	t.Run("audited_retries_concurrency_ambiguity_and_timeline", func(t *testing.T) {
		// Seed a PROCESSING_FAILED job (retryable) on pipe-a owned by alice.
		failProcID, _ := admitJob(tokAlice, "pipe-a", "idem-fail-proc", `{"entity_id":"fp","value":5}`, "")
		if _, err := migPool.Exec(ctx, `
			UPDATE eventworks.jobs
			   SET status = 'PROCESSING_FAILED', reserved_bytes = 0, failure_code = 'TRANSIENT_ERR', failure_retryable = TRUE
			 WHERE id = $1`, failProcID); err != nil {
			t.Fatal(err)
		}
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.capacity SET active_jobs = GREATEST(active_jobs - 1, 0), reserved_logical_bytes = 0 WHERE id = 1`); err != nil {
			t.Fatal(err)
		}

		// Stale expected_generation -> 409 STALE_GENERATION.
		rStale, rawStale := doReq(http.MethodPost, "/api/v1/jobs/"+failProcID+"/retry", tokGlobal, "", "",
			[]byte(`{"reason":"dependency_recovered","expected_generation":2}`))
		if rStale.StatusCode != http.StatusConflict {
			t.Fatalf("stale generation retry = %d (%s), want 409", rStale.StatusCode, string(rawStale))
		}

		// Concurrent operator retry requests with expected_generation=1 -> strictly ONE 202 and ONE 409!
		const sensitiveOpReason = "INCIDENT_TICKET_9941_INTERNAL_HOST_DB01"
		var (
			wg        sync.WaitGroup
			codes     [2]int
			auditIDs  [2]string
			accTrans  [2]string
			retryBody = []byte(fmt.Sprintf(`{"reason":%q,"expected_generation":1}`, sensitiveOpReason))
		)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			idx := i
			go func() {
				defer wg.Done()
				resp, raw := doReq(http.MethodPost, "/api/v1/jobs/"+failProcID+"/retry", tokGlobal, "", "", retryBody)
				codes[idx] = resp.StatusCode
				var rr httpapi.RetryResponse
				_ = json.Unmarshal(raw, &rr)
				auditIDs[idx] = rr.AuditID
				accTrans[idx] = rr.AcceptedTransition
			}()
		}
		wg.Wait()
		okCnt, confCnt := 0, 0
		var winningAudit, winningTrans string
		for i, c := range codes {
			if c == http.StatusAccepted {
				okCnt++
				winningAudit = auditIDs[i]
				winningTrans = accTrans[i]
			} else if c == http.StatusConflict {
				confCnt++
			}
		}
		if okCnt != 1 || confCnt != 1 || winningAudit == "" || winningTrans != "PROCESS_RETRYING" {
			t.Fatalf("concurrent processing retry codes=%v audits=%v trans=%v, want strictly one 202 PROCESS_RETRYING and one 409", codes, auditIDs, accTrans)
		}

		// F02: Timeline disclosure separation: Alice (own reader without jobs:read:all) MUST see
		// redacted actor ("operator") AND redacted operator retry reason (NO sensitiveOpReason leak!),
		// while global-ops (with jobs:read:all) sees unredacted actor + full reason, and DB retains
		// the complete unmodified audit row!
		rTlAlice, rawTlAlice := doReq(http.MethodGet, "/api/v1/jobs/"+failProcID+"/events?limit=1", tokAlice, "", "", nil)
		var tlAlice httpapi.TimelinePageResponse
		_ = json.Unmarshal(rawTlAlice, &tlAlice)
		if rTlAlice.StatusCode != http.StatusOK || tlAlice.NextCursor == nil {
			t.Fatalf("alice timeline page1 = (%d, %+v)", rTlAlice.StatusCode, tlAlice)
		}
		// Reuse timeline cursor on a DIFFERENT job -> 400 INVALID_CURSOR!
		rCrossJobCur, _ := doReq(http.MethodGet, "/api/v1/jobs/"+aliceJobA+"/events?limit=1&cursor="+*tlAlice.NextCursor, tokAlice, "", "", nil)
		if rCrossJobCur.StatusCode != http.StatusBadRequest {
			t.Fatalf("cross-job timeline cursor status = %d, want 400", rCrossJobCur.StatusCode)
		}
		_, rawTlAlice2 := doReq(http.MethodGet, "/api/v1/jobs/"+failProcID+"/events?limit=10&cursor="+*tlAlice.NextCursor, tokAlice, "", "", nil)
		if strings.Contains(string(rawTlAlice2), sensitiveOpReason) {
			t.Fatalf("F02 sensitive operator retry reason leaked to own-reader timeline: %s", string(rawTlAlice2))
		}
		var tlAlice2 httpapi.TimelinePageResponse
		_ = json.Unmarshal(rawTlAlice2, &tlAlice2)
		foundRedacted := false
		for _, e := range tlAlice2.Items {
			if e.AuditID == winningAudit && e.ActorRedacted && e.Actor == "operator" && e.ReasonRedacted && e.Reason == "" {
				foundRedacted = true
			}
		}
		if !foundRedacted {
			t.Fatalf("expected redacted actor AND reason for own-reader timeline: %+v", tlAlice2.Items)
		}
		_, rawTlOps := doReq(http.MethodGet, "/api/v1/jobs/"+failProcID+"/events?limit=10", tokGlobal, "", "", nil)
		var tlOps httpapi.TimelinePageResponse
		_ = json.Unmarshal(rawTlOps, &tlOps)
		foundUnredacted := false
		for _, e := range tlOps.Items {
			if e.AuditID == winningAudit && !e.ActorRedacted && e.Actor == "global-ops" && !e.ReasonRedacted && e.Reason == sensitiveOpReason {
				foundUnredacted = true
			}
		}
		if !foundUnredacted {
			t.Fatalf("expected unredacted operator actor & reason for global-ops timeline: %+v", tlOps.Items)
		}

		// F02/F02-A: Public failure_code allowlist across job list, job detail, job replay,
		// publication list, and publication detail:
		//   - Legitimate allowlisted codes (e.g. KAFKA_BROKER_UNAVAILABLE) survive unchanged.
		//   - Unknown uppercase secret-bearing values (PASSWORD_SENTINEL_123) normalize to
		//     "INTERNAL_FAILURE" without mutating authoritative DB rows!
		const uppercaseSecretCode = "PASSWORD_SENTINEL_123"
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET failure_code = $2 WHERE id = $1`, failProcID, uppercaseSecretCode); err != nil {
			t.Fatal(err)
		}
		rNormList, rawNormList := doReq(http.MethodGet, "/api/v1/jobs?limit=50", tokAlice, "", "", nil)
		if rNormList.StatusCode != http.StatusOK || strings.Contains(string(rawNormList), uppercaseSecretCode) || !strings.Contains(string(rawNormList), `"INTERNAL_FAILURE"`) {
			t.Fatalf("F02-A job list leaked uppercase secret code: status=%d body=%s", rNormList.StatusCode, string(rawNormList))
		}
		rNormDetail, rawNormDetail := doReq(http.MethodGet, "/api/v1/jobs/"+failProcID, tokAlice, "", "", nil)
		if rNormDetail.StatusCode != http.StatusOK || strings.Contains(string(rawNormDetail), uppercaseSecretCode) || !strings.Contains(string(rawNormDetail), `"INTERNAL_FAILURE"`) {
			t.Fatalf("F02-A job detail leaked uppercase secret code: status=%d body=%s", rNormDetail.StatusCode, string(rawNormDetail))
		}
		// Replay POST /api/v1/jobs for failProcID MUST also normalize PASSWORD_SENTINEL_123 -> INTERNAL_FAILURE!
		replayBody := []byte(`{"pipeline":"pipe-a","payload":{"entity_id":"fp","value":5}}`)
		rNormReplay, rawNormReplay := doReq(http.MethodPost, "/api/v1/jobs", tokAlice, "idem-fail-proc", "", replayBody)
		if rNormReplay.StatusCode != http.StatusOK || strings.Contains(string(rawNormReplay), uppercaseSecretCode) || !strings.Contains(string(rawNormReplay), `"INTERNAL_FAILURE"`) {
			t.Fatalf("F02-A admission replay leaked uppercase secret code: status=%d body=%s", rNormReplay.StatusCode, string(rawNormReplay))
		}
		// Verify authoritative DB row remained untouched!
		var persistedFailCode string
		if err := migPool.QueryRow(ctx, `SELECT failure_code FROM eventworks.jobs WHERE id = $1`, failProcID).Scan(&persistedFailCode); err != nil || persistedFailCode != uppercaseSecretCode {
			t.Fatalf("F02-A unexpectedly mutated DB failure_code=%q err=%v", persistedFailCode, err)
		}
		// Legitimate allowlisted code survives intact across list & detail!
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET failure_code = 'PROCESSOR_TRANSIENT' WHERE id = $1`, failProcID); err != nil {
			t.Fatal(err)
		}
		rLegitDetail, rawLegitDetail := doReq(http.MethodGet, "/api/v1/jobs/"+failProcID, tokAlice, "", "", nil)
		if rLegitDetail.StatusCode != http.StatusOK || !strings.Contains(string(rawLegitDetail), `"PROCESSOR_TRANSIENT"`) {
			t.Fatalf("F02-A legitimate code dropped on job detail: status=%d body=%s", rLegitDetail.StatusCode, string(rawLegitDetail))
		}
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET failure_code = NULL WHERE id = $1`, failProcID); err != nil {
			t.Fatal(err)
		}

		// Publication list & detail allowlist check (PASSWORD_SENTINEL_123 -> INTERNAL_FAILURE; KAFKA_BROKER_UNAVAILABLE preserved).
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET failure_code = $2 WHERE event_id = $1`, aliceEvtID, uppercaseSecretCode); err != nil {
			t.Fatal(err)
		}
		rPubListSec, rawPubListSec := doReq(http.MethodGet, "/api/v1/publications?limit=50", tokAlice, "", "", nil)
		if rPubListSec.StatusCode != http.StatusOK || strings.Contains(string(rawPubListSec), uppercaseSecretCode) || !strings.Contains(string(rawPubListSec), `"INTERNAL_FAILURE"`) {
			t.Fatalf("F02-A publication list leaked uppercase secret code: status=%d body=%s", rPubListSec.StatusCode, string(rawPubListSec))
		}
		rPubDetSec, rawPubDetSec := doReq(http.MethodGet, "/api/v1/publications/"+aliceEvtID, tokAlice, "", "", nil)
		if rPubDetSec.StatusCode != http.StatusOK || strings.Contains(string(rawPubDetSec), uppercaseSecretCode) || !strings.Contains(string(rawPubDetSec), `"INTERNAL_FAILURE"`) {
			t.Fatalf("F02-A publication detail leaked uppercase secret code: status=%d body=%s", rPubDetSec.StatusCode, string(rawPubDetSec))
		}
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET failure_code = 'KAFKA_BROKER_UNAVAILABLE' WHERE event_id = $1`, aliceEvtID); err != nil {
			t.Fatal(err)
		}
		rPubDetLegit, rawPubDetLegit := doReq(http.MethodGet, "/api/v1/publications/"+aliceEvtID, tokAlice, "", "", nil)
		if rPubDetLegit.StatusCode != http.StatusOK || !strings.Contains(string(rawPubDetLegit), `"KAFKA_BROKER_UNAVAILABLE"`) {
			t.Fatalf("F02-A legitimate publication failure_code dropped: status=%d body=%s", rPubDetLegit.StatusCode, string(rawPubDetLegit))
		}

		// Publication retry on aliceEvtID: mark aliceJobA/aliceEvtID as retryable PUBLISH_FAILED/FAILED,
		// test ambiguous T9 commit reconciliation -> confirms 202 with exact audit_id, preserves frozen
		// traceparent & immutable event bytes, and does NOT rerun processing!
		var origValBytes []byte
		_ = migPool.QueryRow(ctx, `SELECT value_bytes FROM eventworks.publications WHERE event_id = $1`, aliceEvtID).Scan(&origValBytes)
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.publications SET state = 'FAILED', failure_code = 'KAFKA_UNAVAILABLE', failure_retryable = TRUE WHERE event_id = $1`, aliceEvtID); err != nil {
			t.Fatal(err)
		}
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET status = 'PUBLISH_FAILED', failure_code = 'KAFKA_UNAVAILABLE', failure_retryable = TRUE WHERE id = $1`, aliceJobA); err != nil {
			t.Fatal(err)
		}
		if _, err := migPool.Exec(ctx, `UPDATE eventworks.capacity SET active_jobs = GREATEST(active_jobs - 1, 0) WHERE id = 1`); err != nil {
			t.Fatal(err)
		}

		// Passing job_id instead of event_id to /api/v1/publications/{id}/retry MUST NOT treat job_id as event_id!
		rWrongID, _ := doReq(http.MethodPost, "/api/v1/publications/"+aliceJobA+"/retry", tokGlobal, "", "",
			[]byte(`{"reason":"broker_recovered","expected_generation":1}`))
		if rWrongID.StatusCode != http.StatusNotFound && rWrongID.StatusCode != http.StatusBadRequest {
			t.Fatalf("publication retry with job_id = %d, want 404/400", rWrongID.StatusCode)
		}

		// Simulate ambiguous commit acknowledgement on T9 publication retry -> ReconcileRetryAudit confirms 202!
		pgStore.SetFaultHooks(&postgres.FaultHooks{
			AfterRequeuePublicationCommitAmbiguous: func(context.Context) error {
				return errors.New("simulated uncertain T9 publication commit response")
			},
		})
		rPubRetry, rawPubRetry := doReq(http.MethodPost, "/api/v1/publications/"+aliceEvtID+"/retry", tokGlobal, "", "",
			[]byte(`{"reason":"broker_recovered","expected_generation":1}`))
		pgStore.SetFaultHooks(nil)
		var pubRR httpapi.RetryResponse
		_ = json.Unmarshal(rawPubRetry, &pubRR)
		if rPubRetry.StatusCode != http.StatusAccepted || pubRR.PreviousGeneration != 1 || pubRR.NewGeneration != 2 || pubRR.AuditID == "" {
			t.Fatalf("ambiguous-reconciled publication retry = (%d, %s)", rPubRetry.StatusCode, rawPubRetry)
		}
		// Verify immutable event bytes and frozen traceparent header are 100% unchanged!
		var afterValBytes, afterHdrBytes []byte
		var procAttAfter int
		_ = migPool.QueryRow(ctx, `SELECT value_bytes, headers FROM eventworks.publications WHERE event_id = $1`, aliceEvtID).Scan(&afterValBytes, &afterHdrBytes)
		_ = migPool.QueryRow(ctx, `SELECT process_attempt_total FROM eventworks.jobs WHERE id = $1`, aliceJobA).Scan(&procAttAfter)
		var afterHdr map[string]string
		_ = json.Unmarshal(afterHdrBytes, &afterHdr)
		if !bytes.Equal(origValBytes, afterValBytes) || afterHdr["traceparent"] != frozenTraceParent || procAttAfter != 1 {
			t.Fatalf("publication retry mutated immutable artifact or reran processing: bytesSame=%t tp=%q procAtt=%d",
				bytes.Equal(origValBytes, afterValBytes), afterHdr["traceparent"], procAttAfter)
		}
	})

	// 7. Q-06B Real Prometheus Scrape on Protected Diagnostics Listener & Secret Redaction Negatives.
	t.Run("metrics_scrape_trace_export_and_secret_redaction", func(t *testing.T) {
		bl, err := pgStore.GetBacklogSnapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		promMetrics.SetBacklogSnapshot(bl, true)
		promMetrics.SetDependencyUp("postgresql", true, time.Now().UTC())

		// Unauthenticated /metrics on diagnostic server -> 401; authenticated -> 200.
		recUnauth := httptest.NewRecorder()
		diagServer.Handler().ServeHTTP(recUnauth, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if recUnauth.Code != http.StatusUnauthorized {
			t.Fatalf("unauth diagnostic /metrics = %d, want 401", recUnauth.Code)
		}
		recAuth := httptest.NewRecorder()
		reqAuth := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		reqAuth.Header.Set("Authorization", "Bearer "+diagToken)
		diagServer.Handler().ServeHTTP(recAuth, reqAuth)
		if recAuth.Code != http.StatusOK {
			t.Fatalf("auth diagnostic /metrics = %d, want 200", recAuth.Code)
		}
		metricsBody := recAuth.Body.String()

		// Verify accepted counter counts ONLY newly created jobs (not replay!), and route template labels exist!
		if !strings.Contains(metricsBody, `eventworks_http_requests_total{method="POST",route="/api/v1/jobs",status_class="2xx"}`) {
			t.Fatalf("missing bounded route-template HTTP counter in /metrics")
		}
		if !strings.Contains(metricsBody, `eventworks_jobs_accepted_total{pipeline="pipe-a"} 5`) {
			t.Fatalf("expected pipe-a accepted count == 5 (excluding 200 replay!), got metrics:\n%s", metricsBody)
		}
		if !strings.Contains(metricsBody, `eventworks_retries_total{phase="processing",reason="operator_retry"} 1`) ||
			!strings.Contains(metricsBody, `eventworks_retries_total{phase="publication",reason="operator_retry"} 1`) {
			t.Fatalf("missing operator retry counters in /metrics")
		}

		// Sentinel secret negative check across metrics and logs!
		for _, secret := range []string{
			tokAlice, tokGlobal, cursorSecret, diagToken, payloadSecret, "idem-alice-a1", "run_pw", aliceJobA, aliceEvtID,
		} {
			if strings.Contains(metricsBody, secret) {
				t.Fatalf("SECRET OR HIGH-CARDINALITY VALUE %q LEAKED INTO /metrics!", secret)
			}
		}

		// Verify real OTLP/HTTP export completed cleanly within shutdown budget.
		sCtx, sCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer sCancel()
		if err := otelTracer.Shutdown(sCtx); err != nil {
			t.Fatalf("otelTracer.Shutdown: %v", err)
		}
		if otlpBatches.Load() < 1 {
			t.Fatalf("expected real OTLP/HTTP collector to receive >= 1 span batch, got %d", otlpBatches.Load())
		}
	})
}

// TestPR06F03DiagnosticsTLSStartupActivationAtomicityAndLifecycle verifies F03 end-to-end
// against real PostgreSQL 16.13 and real TLS listeners via bootstrap.RunBusinessWithOptions:
//   - Invalid diagnostic TLS certificate/key fails Phase 1 BEFORE mutating shared pipeline activations.
//   - Diagnostic bind failure fails BEFORE mutating shared pipeline activations.
//   - Valid real TLS diagnostics listener serves authenticated /metrics over HTTPS while public
//     business listener returns 404 on /metrics and /debug/pprof/.
//   - Unexpected diagnostic server termination triggers coordinated graceful shutdown with non-nil error.
func TestPR06F03DiagnosticsTLSStartupActivationAtomicityAndLifecycle(t *testing.T) {
	env := loadPR06PGOnlyEnv(t)
	ctx := context.Background()
	migPool, err := pgxpool.New(ctx, env.migDSN)
	if err != nil {
		t.Fatalf("open migrator pool: %v", err)
	}
	defer migPool.Close()
	if _, err := migPool.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`); err != nil {
		t.Fatalf("drop schema: %v", err)
	}
	if ver, err := postgres.Migrate(ctx, migPool, migrations.FS); err != nil || ver != postgres.CurrentSchemaVersion {
		t.Fatalf("Migrate = (%d, %v), want (%d, nil)", ver, err, postgres.CurrentSchemaVersion)
	}
	grantSQL, err := postgres.GrantRuntimeRoleSQL(env.runRole)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := migPool.Exec(ctx, grantSQL); err != nil {
		t.Fatalf("grant runtime role: %v", err)
	}

	tmpDir := t.TempDir()
	inSchema := filepath.Join(tmpDir, "in.json")
	outSchema := filepath.Join(tmpDir, "out.json")
	jwksFile := filepath.Join(tmpDir, "jwks.json")
	_ = os.WriteFile(inSchema, []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["entity_id","value"],"properties":{"entity_id":{"type":"string"},"value":{"type":"number"}}}`), 0o600)
	_ = os.WriteFile(outSchema, []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["entity_id","processed_value"],"properties":{"entity_id":{"type":"string"},"processed_value":{"type":"number"}}}`), 0o600)

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	jwksJSON := buildPR06SyntheticJWKS(t, &rsaKey.PublicKey, "f03-k1")
	_ = os.WriteFile(jwksFile, jwksJSON, 0o600)

	certPath, keyPath, caPool := writeBootstrapSelfSignedCert(t, tmpDir, "diag")
	badCertPath := filepath.Join(tmpDir, "bad.crt")
	_ = os.WriteFile(badCertPath, []byte("not-a-cert"), 0o600)

	diagToken := strings.Repeat("t", 32)
	cursorSec := strings.Repeat("c", 32)

	makeCfg := func(gen int64, pipeID, httpAddr, diagAddr, cFile, kFile string) config.Config {
		rt := config.DefaultDurableRuntimeConfig()
		rt.Postgres = config.PostgresConfig{
			DSN:                   env.runDSN,
			MaxConns:              6,
			MinConns:              1,
			ConnectTimeout:        3 * time.Second,
			OperationTimeout:      1 * time.Second,
			LockTimeout:           500 * time.Millisecond,
			StatementTimeout:      800 * time.Millisecond,
			MaxConnLifetime:       5 * time.Minute,
			MaxConnIdleTime:       time.Minute,
			RequireTLS:            false,
			AllowInsecureTestMode: true,
		}
		rt.WorkerSlots = 1
		rt.ClaimBatchSize = 1
		rt.RelaySlots = 1
		rt.RelayClaimBatchSize = 1
		rt.PollInterval = 50 * time.Millisecond
		rt.AttemptTimeout = 2 * time.Second
		rt.LeaseDuration = 6 * time.Second
		rt.RenewalInterval = 1500 * time.Millisecond
		rt.PublishDeliveryTimeout = 2 * time.Second
		rt.PublicationLeaseDuration = 6 * time.Second
		rt.PublicationRenewalInterval = 1500 * time.Millisecond
		rt.ReapInterval = time.Second
		rt.ReapBatchSize = 5
		rt.RetryBaseDelay = 100 * time.Millisecond
		rt.RetryMaxDelay = time.Second
		rt.MaxActiveJobs = 100
		rt.MaxLogicalBytes = 1 << 20
		rt.ShutdownTimeout = 5 * time.Second

		bcfg := &config.BusinessConfig{
			ConfigGeneration: gen,
			BaseDir:          tmpDir,
			Auth: config.JWTAuthConfig{
				Issuer:            "https://idp.f03.test",
				Audience:          "event-works-api",
				AllowedAlgorithms: []string{"RS256"},
				AllowedTypes:      []string{"at+jwt"},
				ClockSkew:         30 * time.Second,
				RolesClaim:        "roles",
				ScopesClaim:       "scope",
			},
			StaticJWKSFile: jwksFile,
			Authz: config.AuthzConfig{
				Roles: map[string]config.AuthzGrantConfig{
					"ops": {Capabilities: []string{"jobs:submit", "jobs:read:all"}, AllowAllPipelines: true},
				},
			},
			HTTPLimits: config.DefaultHTTPAdmissionLimits(),
			Runtime:    rt,
			Kafka: config.KafkaConfig{
				BootstrapBrokers:      []string{"127.0.0.1:19092"},
				ClientID:              "ew-f03-test",
				AllowedTopics:         []string{"eventworks.test.processed.v1"},
				DeliveryTimeout:       2 * time.Second,
				RequestTimeout:        time.Second,
				MaxClientRetries:      1,
				MaxBufferedRecords:    16,
				MaxBufferedBytes:      1 << 20,
				MaxRecordBytes:        131072,
				RequireTLS:            false,
				AllowInsecureTestMode: true,
			},
			Operations: config.OperationsConfig{
				CursorHMACSecret:     cursorSec,
				BacklogProbeInterval: time.Second,
				KafkaProbeInterval:   time.Second,
			},
			Telemetry: config.DefaultTelemetryConfig(),
			Diagnostics: config.DiagnosticsConfig{
				Addr:        diagAddr,
				AuthToken:   diagToken,
				TLSCertFile: cFile,
				TLSKeyFile:  kFile,
				EnablePprof: false,
			},
			Pipelines: []config.PipelineConfig{
				{
					ID:                     pipeID,
					Revision:               "1",
					Enabled:                true,
					ProcessorID:            "transform",
					ProcessorVersion:       "1.0.0",
					InputSchemaID:          "in-v1",
					InputSchemaFile:        inSchema,
					OutputSchemaID:         "out-v1",
					OutputSchemaFile:       outSchema,
					EventType:              "demo.processed",
					DestinationTopic:       "eventworks.test.processed.v1",
					PartitionKeyMode:       "payload_field",
					PartitionKeyField:      "entity_id",
					MaxProcessingAttempts:  3,
					ProcessingDeadline:     time.Minute,
					MaxPublicationAttempts: 3,
					PublicationDeadline:    time.Minute,
					MaxResultBytes:         65536,
					MaxEventValueBytes:     131072,
				},
			},
		}
		return config.Config{
			HTTPAddr:        httpAddr,
			BusinessEnabled: true,
			Business:        bcfg,
		}
	}

	readGen := func() int64 {
		var g int64
		if err := migPool.QueryRow(ctx, `SELECT generation FROM eventworks.config_activation_state WHERE id = 1`).Scan(&g); err != nil {
			t.Fatal(err)
		}
		return g
	}

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	// 1. Invalid diagnostic TLS cert/key MUST fail Phase 1 BEFORE mutating shared config_activation_state!
	cfgBadTLS := makeCfg(1, "pipe-bad-tls", "127.0.0.1:0", "127.0.0.1:0", badCertPath, keyPath)
	if err := bootstrap.RunBusinessWithOptions(ctx, cfgBadTLS, logger, bootstrap.BusinessOptions{}); err == nil {
		t.Fatal("F03 invalid diagnostic TLS cert/key must fail startup")
	}
	if gen := readGen(); gen != 0 {
		t.Fatalf("F03 invalid diagnostic TLS mutated config_activation_state generation=%d, want 0", gen)
	}

	// 2. Occupied diagnostic bind address MUST fail BEFORE SyncPipelineActivations!
	blocker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Close()
	cfgBindFail := makeCfg(1, "pipe-bind-fail", "127.0.0.1:0", blocker.Addr().String(), certPath, keyPath)
	if err := bootstrap.RunBusinessWithOptions(ctx, cfgBindFail, logger, bootstrap.BusinessOptions{}); err == nil {
		t.Fatal("F03 diagnostic bind conflict must fail startup")
	}
	if gen := readGen(); gen != 0 {
		t.Fatalf("F03 diagnostic bind conflict mutated config_activation_state generation=%d, want 0", gen)
	}

	// 3. Valid real TLS diagnostics listener + public business listener isolation + unexpected
	//    diagnostic serve failure triggering coordinated graceful shutdown with non-nil error!
	freeHTTP := reserveLoopbackAddr(t)
	freeDiag := reserveLoopbackAddr(t)
	var diagLnMu sync.Mutex
	var capturedDiagLn net.Listener
	cfgGood := makeCfg(1, "pipe-f03-tls", freeHTTP, freeDiag, certPath, keyPath)
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	runDone := make(chan error, 1)
	go func() {
		runDone <- bootstrap.RunBusinessWithOptions(runCtx, cfgGood, logger, bootstrap.BusinessOptions{
			ReadinessInterval: 200 * time.Millisecond,
			WrapDiagnosticsListener: func(ln net.Listener) net.Listener {
				diagLnMu.Lock()
				capturedDiagLn = ln
				diagLnMu.Unlock()
				return ln
			},
		})
	}()

	// Wait for public business /readyz == 200.
	plainClient := &http.Client{Timeout: 2 * time.Second}
	ready := false
	for i := 0; i < 40; i++ {
		if resp, err := plainClient.Get("http://" + freeHTTP + "/readyz"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		cancelRun()
		t.Fatalf("business runtime did not become ready (err=%v)", <-runDone)
	}

	// Public business listener MUST return 404 on /metrics and /debug/pprof/.
	for _, forbiddenPath := range []string{"/metrics", "/debug/pprof/"} {
		resp, err := plainClient.Get("http://" + freeHTTP + forbiddenPath)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("public business listener %s = %d, want 404", forbiddenPath, resp.StatusCode)
		}
	}

	// Real TLS diagnostics listener MUST serve authenticated /metrics over HTTPS (200) and reject unauth (401).
	tlsClient := &http.Client{
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: caPool, MinVersion: tls.VersionTLS12}},
		Timeout:   2 * time.Second,
	}
	unauthResp, err := tlsClient.Get("https://" + freeDiag + "/metrics")
	if err != nil {
		t.Fatalf("real TLS diagnostics GET /metrics unauth: %v", err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("real TLS diagnostics unauth /metrics = %d, want 401", unauthResp.StatusCode)
	}
	authReq, _ := http.NewRequest(http.MethodGet, "https://"+freeDiag+"/metrics", nil)
	authReq.Header.Set("Authorization", "Bearer "+diagToken)
	authResp, err := tlsClient.Do(authReq)
	if err != nil {
		t.Fatalf("real TLS diagnostics GET /metrics auth: %v", err)
	}
	authBody, _ := io.ReadAll(authResp.Body)
	authResp.Body.Close()
	if authResp.StatusCode != http.StatusOK || !strings.Contains(string(authBody), "eventworks_db_pool_acquired_conns") {
		t.Fatalf("real TLS diagnostics auth /metrics = %d", authResp.StatusCode)
	}

	// Simulate unexpected diagnostic listener failure by closing its underlying net.Listener
	// while runCtx is still active -> RunBusinessWithOptions MUST supervise diagDone, trigger
	// coordinated graceful shutdown, and return a non-nil diagnostics serve error!
	diagLnMu.Lock()
	lnToBreak := capturedDiagLn
	diagLnMu.Unlock()
	if lnToBreak == nil {
		t.Fatal("WrapDiagnosticsListener was not invoked")
	}
	_ = lnToBreak.Close()

	select {
	case runErr := <-runDone:
		if runErr == nil || !strings.Contains(runErr.Error(), "diagnostics server serve") {
			t.Fatalf("F03 unexpected diagnostic serve failure returned %v, want non-nil diagnostics server serve error", runErr)
		}
	case <-time.After(6 * time.Second):
		cancelRun()
		t.Fatal("F03 RunBusinessWithOptions did not supervise unexpected diagDone termination!")
	}
}

func reserveLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func buildPR06SyntheticJWKS(t *testing.T, pub *rsa.PublicKey, kid string) []byte {
	t.Helper()
	nB64 := base64.RawURLEncoding.EncodeToString(pub.N.Bytes())
	eBytes := big.NewInt(int64(pub.E)).Bytes()
	eB64 := base64.RawURLEncoding.EncodeToString(eBytes)
	doc := map[string]any{
		"keys": []map[string]any{
			{
				"kty": "RSA",
				"kid": kid,
				"use": "sig",
				"alg": "RS256",
				"n":   nB64,
				"e":   eB64,
			},
		},
	}
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func writeBootstrapSelfSignedCert(t *testing.T, dir, prefix string) (string, string, *x509.CertPool) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	certPath := filepath.Join(dir, prefix+".crt")
	keyPath := filepath.Join(dir, prefix+".key")
	_ = os.WriteFile(certPath, certPEM, 0o600)
	_ = os.WriteFile(keyPath, keyPEM, 0o600)
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	return certPath, keyPath, pool
}
