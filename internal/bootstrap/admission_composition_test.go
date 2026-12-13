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
// application.AdmissionPort to verify PR03 replay-before-current-schema ordering
// and end-to-end adapter composition. It is never wired into production runtime
// and does not constitute durable PostgreSQL admission qualification.
type inMemoryTestAdmissionDouble struct {
	mu              sync.Mutex
	authorizer      application.Authorizer
	schemaValidator application.SchemaValidator
	currentSchemaID string
	records         map[application.IdempotencyScope]storedTestRecord
	seq             int
}

type storedTestRecord struct {
	fingerprint application.RequestFingerprint
	owner       application.PrincipalKey
	job         application.JobSnapshot
}

func (d *inMemoryTestAdmissionDouble) Admit(ctx context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	// Step 1: Resolve scoped idempotency key BEFORE validating against the current schema.
	if existing, ok := d.records[cmd.Scope()]; ok {
		if existing.fingerprint != cmd.Fingerprint() {
			return application.AdmissionOutcome{}, application.ErrIdempotencyConflict
		}
		// Enforce replay authorization under current policy without requiring current new-admission schema.
		if err := d.authorizer.AuthorizeReplay(ctx, cmd.Principal(), application.ResourceOwnership{
			Owner:    existing.owner,
			Pipeline: existing.job.Pipeline,
		}); err != nil {
			return application.AdmissionOutcome{}, err
		}
		return application.AdmissionOutcome{
			Status: application.AdmissionStatusReplayed,
			Job:    existing.job,
		}, nil
	}

	// Step 2: New admission requires pipeline submit permission and current schema validation.
	if err := d.authorizer.AuthorizeSubmit(ctx, cmd.Principal(), cmd.Pipeline()); err != nil {
		return application.AdmissionOutcome{}, err
	}
	if err := d.schemaValidator.ValidatePayload(ctx, d.currentSchemaID, cmd.Payload()); err != nil {
		return application.AdmissionOutcome{}, err
	}

	d.seq++
	jobID, _ := domain.ParseJobID(fmt.Sprintf("test-job-%02d", d.seq))
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	snap := application.JobSnapshot{
		JobID:         jobID,
		Status:        domain.JobStateAccepted,
		StatusURL:     "/api/v1/jobs/" + jobID.String(),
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

	// 2. Wire real JWT Bearer verifier with generated synthetic RSA key.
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
		ClockSkew:         30 * time.Second,
	}
	if err := jwtCfg.Validate(); err != nil {
		t.Fatalf("jwtCfg.Validate: %v", err)
	}
	verifier, err := authjwt.NewVerifier(authjwt.Config{
		Issuer:            jwtCfg.Issuer,
		Audience:          jwtCfg.Audience,
		AllowedAlgorithms: jwtCfg.AllowedAlgorithms,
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
	}, nil)
	if err != nil {
		t.Fatalf("NewPolicyAuthorizer: %v", err)
	}

	// 4. Wire isolated HTTP admission handler with test-only admission double.
	double := &inMemoryTestAdmissionDouble{
		authorizer:      authorizer,
		schemaValidator: schemaValidator,
		currentSchemaID: "input-v1",
		records:         make(map[application.IdempotencyScope]storedTestRecord),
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

	// Sign valid synthetic JWT for client-01.
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":   "https://idp.synthetic.example",
		"aud":   "event-works-api",
		"sub":   "client-01",
		"exp":   time.Now().Add(5 * time.Minute).Unix(),
		"roles": []string{"submitter"},
	})
	tok.Header["kid"] = "comp-k1"
	signedJWT, err := tok.SignedString(rsaKey)
	if err != nil {
		t.Fatalf("SignedString: %v", err)
	}

	bodyV1 := `{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":9007199254740993},"metadata":{"correlation_id":"corr-comp-1"}}`

	send := func(body, idemKey string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+signedJWT)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", idemKey)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// First submission under schema v1 -> 202 Accepted.
	rec1 := send(bodyV1, "idem-comp-01")
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("first submit status = %d (%s), want 202", rec1.Code, rec1.Body.String())
	}
	loc1 := rec1.Header().Get("Location")
	if loc1 != "/api/v1/jobs/test-job-01" {
		t.Fatalf("Location = %q, want /api/v1/jobs/test-job-01", loc1)
	}

	// Upgrade active schema to stricter v2 (which would reject bodyV1 for NEW jobs).
	double.mu.Lock()
	double.currentSchemaID = "input-v2"
	double.mu.Unlock()

	// Replay with identical key and exact body MUST STILL SUCCEED with 200 OK!
	recReplay := send(bodyV1, "idem-comp-01")
	if recReplay.Code != http.StatusOK {
		t.Fatalf("replay after schema upgrade status = %d (%s), want 200", recReplay.Code, recReplay.Body.String())
	}
	if recReplay.Header().Get("Location") != loc1 {
		t.Fatalf("replay Location = %q, want %q", recReplay.Header().Get("Location"), loc1)
	}

	// Same key with changed whitespace -> 409 IDEMPOTENCY_CONFLICT.
	recConflict := send(" "+bodyV1, "idem-comp-01")
	if recConflict.Code != http.StatusConflict {
		t.Fatalf("whitespace-changed replay status = %d, want 409", recConflict.Code)
	}

	// New key with v1 body against stricter v2 schema -> 422 SCHEMA_VIOLATION.
	recNewV1 := send(bodyV1, "idem-comp-02")
	if recNewV1.Code != http.StatusUnprocessableEntity {
		t.Fatalf("new submission violating v2 schema status = %d (%s), want 422", recNewV1.Code, recNewV1.Body.String())
	}
	var errResp httpapi.ErrorResponse
	if err := json.Unmarshal(recNewV1.Body.Bytes(), &errResp); err != nil || errResp.Code != "SCHEMA_VIOLATION" {
		t.Fatalf("unexpected 422 body: %s", recNewV1.Body.String())
	}
}
