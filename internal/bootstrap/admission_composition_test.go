package bootstrap_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/authjwt"
	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/httpapi"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/config"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

// inMemoryTestAdmissionDouble is an explicit TEST-ONLY double implementing
// application.AdmissionPort to verify PR03 replay-before-current-schema ordering,
// replay-only authorization invariants (F04), disabled pipeline handling, and
// end-to-end adapter composition. It is never wired into production runtime
// and does not constitute durable PostgreSQL admission qualification.
type inMemoryTestAdmissionDouble struct {
	mu                sync.Mutex
	authorizer        application.Authorizer
	schemaValidator   application.SchemaValidator
	currentSchemaID   string
	disabledPipelines map[domain.PipelineID]bool
	records           map[application.IdempotencyScope]storedTestRecord
	seq               int
}

type storedTestRecord struct {
	fingerprint application.RequestFingerprint
	owner       application.PrincipalKey
	job         application.JobSnapshot
}

func (d *inMemoryTestAdmissionDouble) recordCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.records)
}

func (d *inMemoryTestAdmissionDouble) Admit(ctx context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	// Step 1: Resolve scoped idempotency key; authorize BEFORE revealing existing record or conflict.
	if existing, ok := d.records[cmd.Scope()]; ok {
		if err := d.authorizer.AuthorizeReplay(ctx, cmd.Principal(), application.ResourceOwnership{
			Owner:    existing.owner,
			Pipeline: existing.job.Pipeline,
		}); err != nil {
			return application.AdmissionOutcome{}, err
		}
		if existing.fingerprint != cmd.Fingerprint() {
			return application.AdmissionOutcome{}, application.ErrIdempotencyConflict
		}
		return application.AdmissionOutcome{
			Status: application.AdmissionStatusReplayed,
			Job:    existing.job,
		}, nil
	}

	// Step 2: Replay-only callers MUST NOT create new jobs.
	if !cmd.AllowsCreate() {
		return application.AdmissionOutcome{}, application.ErrForbidden
	}
	if err := d.authorizer.AuthorizeSubmit(ctx, cmd.Principal(), cmd.Pipeline()); err != nil {
		return application.AdmissionOutcome{}, err
	}
	if d.disabledPipelines[cmd.Pipeline()] {
		return application.AdmissionOutcome{}, application.ErrInvalidState
	}
	if err := d.schemaValidator.ValidatePayload(ctx, d.currentSchemaID, cmd.Payload()); err != nil {
		return application.AdmissionOutcome{}, err
	}

	d.seq++
	jobID, _ := domain.ParseJobID(fmt.Sprintf("test-job-%02d", d.seq))
	statusURL, err := application.CanonicalJobStatusURL(jobID)
	if err != nil {
		return application.AdmissionOutcome{}, err
	}
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	snap := application.JobSnapshot{
		JobID:         jobID,
		Status:        domain.JobStateAccepted,
		StatusURL:     statusURL,
		Pipeline:      cmd.Pipeline(),
		Revision:      "1",
		CorrelationID: cmd.CorrelationID(),
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	d.records[cmd.Scope()] = storedTestRecord{
		fingerprint: cmd.Fingerprint(),
		owner:       cmd.Principal().Key(),
		job:         snap,
	}
	return application.AdmissionOutcome{
		Status: application.AdmissionStatusCreated,
		Job:    snap,
	}, nil
}

func TestBootstrapPR03CompositionReplayAndSchemaEvolution(t *testing.T) {
	// 1. Compile local Draft 2020-12 schemas (v1 reference + stricter v2 schema).
	v1Raw, err := os.ReadFile(filepath.Join("..", "..", "schemas", "input-v1.schema.json"))
	if err != nil {
		t.Fatalf("read schemas/input-v1.schema.json: %v", err)
	}
	v2Raw := []byte(`{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"type": "object",
		"required": ["entity_id", "value", "new_required_field"],
		"properties": {
			"entity_id": {"type": "string", "minLength": 1},
			"value": {"type": "number"},
			"new_required_field": {"type": "string", "minLength": 1}
		}
	}`)
	schemaValidator, err := schema.NewValidator(map[string][]byte{
		"input-v1": v1Raw,
		"input-v2": v2Raw,
	})
	if err != nil {
		t.Fatalf("schema.NewValidator: %v", err)
	}

	// 2. Wire real JWT Bearer verifier with explicit at+jwt access-token policy (F02).
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	ks, err := authjwt.NewStaticKeySet(map[string]authjwt.KeyEntry{
		"comp-k1": {Key: &rsaKey.PublicKey, Alg: "RS256"},
	})
	if err != nil {
		t.Fatalf("NewStaticKeySet: %v", err)
	}
	jwtCfg := config.JWTAuthConfig{
		Issuer:            "https://idp.synthetic.example",
		Audience:          "event-works-api",
		AllowedAlgorithms: []string{"RS256"},
		AllowedTypes:      []string{"at+jwt"},
		ClockSkew:         30 * time.Second,
	}
	if err := jwtCfg.Validate(); err != nil {
		t.Fatalf("jwtCfg.Validate: %v", err)
	}
	verifier, err := authjwt.NewVerifier(authjwt.Config{
		Issuer:            jwtCfg.Issuer,
		Audience:          jwtCfg.Audience,
		AllowedAlgorithms: jwtCfg.AllowedAlgorithms,
		AllowedTypes:      jwtCfg.AllowedTypes,
		ClockSkew:         jwtCfg.ClockSkew,
	}, ks)
	if err != nil {
		t.Fatalf("authjwt.NewVerifier: %v", err)
	}

	// 3. Wire server-owned deny-by-default authorizer.
	pipeTransform, _ := domain.ParsePipelineID("default-transform")
	authorizer, err := application.NewPolicyAuthorizer(map[string]application.RoleGrant{
		"submitter": {
			Capabilities:     []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob},
			AllowedPipelines: []domain.PipelineID{pipeTransform},
		},
		"reader-only": {
			Capabilities: []application.Capability{application.CapReadOwnJob},
		},
	}, nil)
	if err != nil {
		t.Fatalf("NewPolicyAuthorizer: %v", err)
	}

	// 4. Wire isolated HTTP admission handler with test-only admission double.
	double := &inMemoryTestAdmissionDouble{
		authorizer:        authorizer,
		schemaValidator:   schemaValidator,
		currentSchemaID:   "input-v1",
		disabledPipelines: make(map[domain.PipelineID]bool),
		records:           make(map[application.IdempotencyScope]storedTestRecord),
	}
	cfgLimits := config.DefaultHTTPAdmissionLimits()
	if err := cfgLimits.Validate(); err != nil {
		t.Fatalf("cfgLimits.Validate: %v", err)
	}
	handler, err := httpapi.NewAdmissionHandler(httpapi.AdmissionHandlerConfig{
		Verifier:   verifier,
		Authorizer: authorizer,
		Admission:  double,
		Limits: httpapi.AdmissionLimits{
			MaxBodyBytes:       cfgLimits.MaxBodyBytes,
			MaxPayloadBytes:    cfgLimits.MaxPayloadBytes,
			MaxJSONDepth:       cfgLimits.MaxJSONDepth,
			MaxAuthHeaderBytes: cfgLimits.MaxAuthHeaderBytes,
		},
	})
	if err != nil {
		t.Fatalf("NewAdmissionHandler: %v", err)
	}

	signClientJWT := func(sub string, roles []string) string {
		tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
			"iss":   "https://idp.synthetic.example",
			"aud":   "event-works-api",
			"sub":   sub,
			"exp":   time.Now().Add(5 * time.Minute).Unix(),
			"roles": roles,
		})
		tok.Header["kid"] = "comp-k1"
		tok.Header["typ"] = "at+jwt"
		signed, err := tok.SignedString(rsaKey)
		if err != nil {
			t.Fatalf("SignedString: %v", err)
		}
		return signed
	}

	submitterJWT := signClientJWT("client-01", []string{"submitter"})
	readerOnlyJWT := signClientJWT("client-01", []string{"reader-only"})
	revokedJWT := signClientJWT("client-01", nil)
	otherClientReaderJWT := signClientJWT("client-02", []string{"reader-only"})

	bodyV1 := `{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":9007199254740993},"metadata":{"correlation_id":"corr-comp-1"}}`

	send := func(jwtTok, body, idemKey string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+jwtTok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", idemKey)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Authorized new submission under schema v1 -> 202 Accepted.
	rec1 := send(submitterJWT, bodyV1, "idem-comp-01")
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("first submit status = %d (%s), want 202", rec1.Code, rec1.Body.String())
	}
	loc1 := rec1.Header().Get("Location")
	if loc1 != "/api/v1/jobs/test-job-01" {
		t.Fatalf("Location = %q, want /api/v1/jobs/test-job-01", loc1)
	}

	// 2. Read-own-only principal (same subject, submit permission removed) with existing matching record -> 200.
	recReadReplay := send(readerOnlyJWT, bodyV1, "idem-comp-01")
	if recReadReplay.Code != http.StatusOK || recReadReplay.Header().Get("Location") != loc1 {
		t.Fatalf("read-own-only existing replay status=%d loc=%q, want 200 %q", recReadReplay.Code, recReadReplay.Header().Get("Location"), loc1)
	}

	// 3. F04: Read-own-only principal with NEW key -> 403 FORBIDDEN and ZERO new records created.
	beforeCount := double.recordCount()
	recReadNew := send(readerOnlyJWT, bodyV1, "idem-reader-new-key")
	if recReadNew.Code != http.StatusForbidden {
		t.Fatalf("read-own-only new key status = %d (%s), want 403", recReadNew.Code, recReadNew.Body.String())
	}
	if double.recordCount() != beforeCount {
		t.Fatalf("read-own-only new key created a record! before=%d after=%d", beforeCount, double.recordCount())
	}

	// 4. F04: Revoked principal -> 403 FORBIDDEN even for its previously admitted key.
	recRevoked := send(revokedJWT, bodyV1, "idem-comp-01")
	if recRevoked.Code != http.StatusForbidden {
		t.Fatalf("revoked principal replay status = %d, want 403", recRevoked.Code)
	}

	// 5. F04: Cross-principal replay attempt with same key -> isolated scope -> 403 and zero new records.
	recCross := send(otherClientReaderJWT, bodyV1, "idem-comp-01")
	if recCross.Code != http.StatusForbidden {
		t.Fatalf("cross-principal replay status = %d, want 403", recCross.Code)
	}
	if double.recordCount() != beforeCount {
		t.Fatalf("cross-principal replay created a record")
	}

	// 6. Upgrade active schema to stricter v2 (rejects bodyV1 for NEW jobs) -> replay still 200 OK.
	double.mu.Lock()
	double.currentSchemaID = "input-v2"
	double.mu.Unlock()

	recReplay := send(submitterJWT, bodyV1, "idem-comp-01")
	if recReplay.Code != http.StatusOK || recReplay.Header().Get("Location") != loc1 {
		t.Fatalf("replay after schema upgrade status = %d (%s), want 200", recReplay.Code, recReplay.Body.String())
	}

	// 7. Same key with changed whitespace -> 409 IDEMPOTENCY_CONFLICT.
	recConflict := send(submitterJWT, " "+bodyV1, "idem-comp-01")
	if recConflict.Code != http.StatusConflict {
		t.Fatalf("whitespace-changed replay status = %d, want 409", recConflict.Code)
	}

	// 8. New key with v1 body against stricter v2 schema -> 422 SCHEMA_VIOLATION.
	recNewV1 := send(submitterJWT, bodyV1, "idem-comp-02")
	if recNewV1.Code != http.StatusUnprocessableEntity {
		t.Fatalf("new submission violating v2 schema status = %d (%s), want 422", recNewV1.Code, recNewV1.Body.String())
	}
	var errResp httpapi.ErrorResponse
	if err := json.Unmarshal(recNewV1.Body.Bytes(), &errResp); err != nil || errResp.Code != "SCHEMA_VIOLATION" {
		t.Fatalf("unexpected 422 body: %s", recNewV1.Body.String())
	}

	// 9. F04: Disabled pipeline: authorized historical replay -> 200, new submission -> 409 INVALID_STATE and 0 new records.
	double.mu.Lock()
	double.disabledPipelines[pipeTransform] = true
	double.mu.Unlock()

	recDisabledReplay := send(submitterJWT, bodyV1, "idem-comp-01")
	if recDisabledReplay.Code != http.StatusOK {
		t.Fatalf("disabled pipeline historical replay status = %d (%s), want 200", recDisabledReplay.Code, recDisabledReplay.Body.String())
	}
	bodyV2 := `{"pipeline":"default-transform","payload":{"entity_id":"demo-02","value":1,"new_required_field":"ok"}}`
	recDisabledNew := send(submitterJWT, bodyV2, "idem-disabled-new")
	if recDisabledNew.Code != http.StatusConflict {
		t.Fatalf("disabled pipeline new submit status = %d (%s), want 409", recDisabledNew.Code, recDisabledNew.Body.String())
	}
	if double.recordCount() != beforeCount {
		t.Fatalf("disabled pipeline new submit created a record")
	}
}
