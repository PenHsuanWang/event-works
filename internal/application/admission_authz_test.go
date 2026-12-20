package application_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

func TestValidateJSONObjectBoundedDepth(t *testing.T) {
	// Depth 1: {"a":1}
	// Depth 2: {"a":{"b":1}} and {"a":[1]}
	// Depth 3: {"a":[{"b":1}]}
	cases := []struct {
		name     string
		raw      string
		maxDepth int
		wantErr  error
	}{
		{"depth1_limit1", `{"a":1}`, 1, nil},
		{"depth2_obj_limit1", `{"a":{"b":1}}`, 1, application.ErrInvalidInput},
		{"depth2_arr_limit1", `{"a":[1]}`, 1, application.ErrInvalidInput},
		{"depth2_obj_limit2", `{"a":{"b":1}}`, 2, nil},
		{"depth3_mixed_limit2", `{"a":[{"b":1}]}`, 2, application.ErrInvalidInput},
		{"depth3_mixed_limit3", `{"a":[{"b":1}]}`, 3, nil},
		{"depth32_exact", string(makeNestedObjects(32)), 32, nil},
		{"depth33_exceeds_32", string(makeNestedObjects(33)), 32, application.ErrInvalidInput},
		{"depth32_arr_exact", string(makeNestedArraysInObject(32)), 32, nil},
		{"depth33_arr_exceeds_32", string(makeNestedArraysInObject(33)), 32, application.ErrInvalidInput},
		{"negative_depth_config", `{"a":1}`, -1, application.ErrInvalidConfig},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := application.ValidateJSONObjectBounded(context.Background(), []byte(tc.raw), tc.maxDepth)
			if tc.wantErr == nil && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestPrincipalAndScopeCollisionSafety(t *testing.T) {
	// Two principals whose naive string concatenation "iss|sub" would collide.
	p1, err := application.NewPrincipal("https://auth.example/a", "b/c", []string{"submitter"}, []string{"jobs:write"})
	if err != nil {
		t.Fatalf("NewPrincipal p1: %v", err)
	}
	p2, err := application.NewPrincipal("https://auth.example/a/b", "c", []string{"submitter"}, []string{"jobs:write"})
	if err != nil {
		t.Fatalf("NewPrincipal p2: %v", err)
	}
	if p1.Key() == p2.Key() {
		t.Fatal("distinct (issuer, subject) pairs collided")
	}

	// Mutating returned roles/scopes must not alter principal.
	roles := p1.Roles()
	roles[0] = "admin"
	if p1.HasRole("admin") || !p1.HasRole("submitter") {
		t.Fatal("Principal roles slice was aliased")
	}

	// Invalid principal fields rejected.
	if _, err := application.NewPrincipal("", "sub", nil, nil); !errors.Is(err, application.ErrUnauthenticated) {
		t.Fatalf("empty issuer err = %v, want ErrUnauthenticated", err)
	}
	if _, err := application.NewPrincipal("https://iss", "", nil, nil); !errors.Is(err, application.ErrUnauthenticated) {
		t.Fatalf("empty subject err = %v, want ErrUnauthenticated", err)
	}
	if _, err := application.NewPrincipal("https://iss", "sub\n", nil, nil); !errors.Is(err, application.ErrUnauthenticated) {
		t.Fatalf("control char subject err = %v, want ErrUnauthenticated", err)
	}

	// Scope distinguishes principals and pipelines cleanly.
	pipeA, _ := domain.ParsePipelineID("default-transform")
	pipeB, _ := domain.ParsePipelineID("default-passthrough")
	key, err := application.ParseIdempotencyKey("idem-key-001")
	if err != nil {
		t.Fatalf("ParseIdempotencyKey: %v", err)
	}
	if fmt.Sprint(key) != "[REDACTED]" {
		t.Fatalf("IdempotencyKey.String() leaked raw key: %q", key.String())
	}

	s1, _ := application.NewIdempotencyScope(p1.Key(), pipeA, key)
	s2, _ := application.NewIdempotencyScope(p2.Key(), pipeA, key)
	s3, _ := application.NewIdempotencyScope(p1.Key(), pipeB, key)
	if s1 == s2 || s1 == s3 || s2 == s3 {
		t.Fatal("idempotency scopes failed to isolate principals or pipelines")
	}
}

func TestFingerprintExactBodySemantics(t *testing.T) {
	bodyA := []byte(`{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":92.5},"metadata":{"correlation_id":"c1"}}`)
	bodySame := []byte(`{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":92.5},"metadata":{"correlation_id":"c1"}}`)
	bodyWhitespace := []byte(`{ "pipeline":"default-transform","payload":{"entity_id":"demo-01","value":92.5},"metadata":{"correlation_id":"c1"}}`)
	bodyKeyOrder := []byte(`{"payload":{"entity_id":"demo-01","value":92.5},"pipeline":"default-transform","metadata":{"correlation_id":"c1"}}`)
	bodyMetaChange := []byte(`{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":92.5},"metadata":{"correlation_id":"c2"}}`)

	fpA := application.ComputeBodyFingerprint(bodyA)
	if err := fpA.Validate(); err != nil {
		t.Fatalf("fingerprint validation failed: %v", err)
	}
	if fpA != application.ComputeBodyFingerprint(bodySame) {
		t.Fatal("identical bytes produced different fingerprints")
	}
	if fpA == application.ComputeBodyFingerprint(bodyWhitespace) {
		t.Fatal("different whitespace must produce different fingerprint")
	}
	if fpA == application.ComputeBodyFingerprint(bodyKeyOrder) {
		t.Fatal("different key order must produce different fingerprint")
	}
	if fpA == application.ComputeBodyFingerprint(bodyMetaChange) {
		t.Fatal("different metadata must produce different fingerprint")
	}
}

func TestIdempotencyKeyAndCorrelationValidation(t *testing.T) {
	invalidKeys := []string{
		"",
		"has space",
		"has\ttab",
		"has\nnewline",
		"non-ascii-\u00e9",
		strings.Repeat("k", 129),
	}
	for _, raw := range invalidKeys {
		if _, err := application.ParseIdempotencyKey(raw); !errors.Is(err, application.ErrInvalidEnvelope) {
			t.Fatalf("ParseIdempotencyKey(%q) err = %v, want ErrInvalidEnvelope", raw, err)
		}
	}

	if _, err := application.ParseIdempotencyKey(strings.Repeat("k", 128)); err != nil {
		t.Fatalf("128-byte key unexpectedly rejected: %v", err)
	}

	invalidCorr := []string{"", "bad space", "bad/slash", strings.Repeat("c", 129)}
	for _, raw := range invalidCorr {
		if _, err := application.ParseCorrelationID(raw); !errors.Is(err, application.ErrInvalidEnvelope) {
			t.Fatalf("ParseCorrelationID(%q) err = %v, want ErrInvalidEnvelope", raw, err)
		}
	}
	if _, err := application.ParseCorrelationID("demo-corr_01:abc.2"); err != nil {
		t.Fatalf("valid correlation_id rejected: %v", err)
	}
}

func TestPolicyAuthorizerDenyByDefaultAndCapabilities(t *testing.T) {
	pipeTransform, _ := domain.ParsePipelineID("default-transform")
	pipePassthrough, _ := domain.ParsePipelineID("default-passthrough")

	authz, err := application.NewPolicyAuthorizer(
		map[string]application.RoleGrant{
			"submitter-transform": {
				Capabilities:     []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob},
				AllowedPipelines: []domain.PipelineID{pipeTransform},
			},
			"reader-only": {
				Capabilities: []application.Capability{application.CapReadOwnJob},
			},
			"payload-reader": {
				Capabilities: []application.Capability{application.CapReadOwnJob, application.CapReadPayload},
			},
			"operator": {
				Capabilities: []application.Capability{
					application.CapReadAllJobs,
					application.CapRetryProcessing,
					application.CapRetryPublication,
				},
				AllowAllPipelines: true,
			},
		},
		nil,
	)
	if err != nil {
		t.Fatalf("NewPolicyAuthorizer: %v", err)
	}

	alice, _ := application.NewPrincipal("https://idp.example", "alice", []string{"submitter-transform"}, nil)
	bob, _ := application.NewPrincipal("https://idp.example", "bob", []string{"reader-only"}, nil)
	carol, _ := application.NewPrincipal("https://idp.example", "carol", []string{"payload-reader"}, nil)
	nobody, _ := application.NewPrincipal("https://idp.example", "nobody", nil, nil)
	ops, _ := application.NewPrincipal("https://idp.example", "ops-1", []string{"operator"}, nil)

	// Deny by default.
	if err := authz.AuthorizeSubmit(context.Background(), nobody, pipeTransform); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("nobody submit err = %v, want ErrForbidden", err)
	}
	// Pipeline-scoped submit.
	if err := authz.AuthorizeSubmit(context.Background(), alice, pipeTransform); err != nil {
		t.Fatalf("alice submit permitted pipeline failed: %v", err)
	}
	if err := authz.AuthorizeSubmit(context.Background(), alice, pipePassthrough); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("alice submit forbidden pipeline err = %v, want ErrForbidden", err)
	}

	// Cross-principal non-disclosure (404).
	aliceJob := application.ResourceOwnership{Owner: alice.Key(), Pipeline: pipeTransform}
	if err := authz.AuthorizeReadJob(context.Background(), bob, aliceJob); !errors.Is(err, application.ErrNotFound) {
		t.Fatalf("bob reading alice's job err = %v, want ErrNotFound", err)
	}
	if err := authz.AuthorizeReadPayload(context.Background(), bob, aliceJob); !errors.Is(err, application.ErrNotFound) {
		t.Fatalf("bob reading alice's payload err = %v, want ErrNotFound", err)
	}

	// Separate payload capability on own resource (403 without CapReadPayload).
	if err := authz.AuthorizeReadJob(context.Background(), alice, aliceJob); err != nil {
		t.Fatalf("alice reading own metadata failed: %v", err)
	}
	if err := authz.AuthorizeReadPayload(context.Background(), alice, aliceJob); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("alice reading own payload without CapReadPayload err = %v, want ErrForbidden", err)
	}
	carolJob := application.ResourceOwnership{Owner: carol.Key(), Pipeline: pipeTransform}
	if err := authz.AuthorizeReadPayload(context.Background(), carol, carolJob); err != nil {
		t.Fatalf("carol reading own payload failed: %v", err)
	}

	// Replay remains authorized when caller retains read-own entitlement even if pipeline no longer submittable.
	bobOldJob := application.ResourceOwnership{Owner: bob.Key(), Pipeline: pipePassthrough}
	if err := authz.AuthorizeReplay(context.Background(), bob, bobOldJob); err != nil {
		t.Fatalf("bob authorized replay failed: %v", err)
	}
	if err := authz.AuthorizeReplay(context.Background(), nobody, application.ResourceOwnership{Owner: nobody.Key(), Pipeline: pipeTransform}); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("revoked principal replay err = %v, want ErrForbidden", err)
	}
	if err := authz.AuthorizeReplay(context.Background(), bob, aliceJob); !errors.Is(err, application.ErrNotFound) {
		t.Fatalf("cross-principal replay err = %v, want ErrNotFound", err)
	}

	// Operator capabilities.
	if err := authz.AuthorizeReadJob(context.Background(), ops, aliceJob); err != nil {
		t.Fatalf("operator read all failed: %v", err)
	}
	if err := authz.AuthorizeRetryProcessing(context.Background(), ops, aliceJob); err != nil {
		t.Fatalf("operator retry processing failed: %v", err)
	}
	if err := authz.AuthorizeRetryPublication(context.Background(), ops, aliceJob); err != nil {
		t.Fatalf("operator retry publication failed: %v", err)
	}
	if err := authz.AuthorizeRetryProcessing(context.Background(), alice, aliceJob); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("non-operator retry processing err = %v, want ErrForbidden", err)
	}
}

func TestAdmissionCommandImmutableOwnership(t *testing.T) {
	p, _ := application.NewPrincipal("https://idp.example", "alice", []string{"submitter"}, nil)
	pipe, _ := domain.ParsePipelineID("default-transform")
	key, _ := application.ParseIdempotencyKey("key-123")
	rawPayload := json.RawMessage(`{"entity_id":"demo-01","value":9007199254740993}`)
	fp := application.ComputeBodyFingerprint(rawPayload)
	meta := map[string]string{"correlation_id": "corr-1"}
	corr, _ := application.ParseCorrelationID("corr-1")

	cmd, err := application.NewAdmissionCommand(p, pipe, key, fp, rawPayload, meta, corr)
	if err != nil {
		t.Fatalf("NewAdmissionCommand: %v", err)
	}

	rawPayload[0] = 'X'
	meta["correlation_id"] = "tampered"
	if cmd.Payload()[0] != '{' || cmd.Metadata()["correlation_id"] != "corr-1" {
		t.Fatal("caller mutation leaked into AdmissionCommand")
	}
}

func TestCanonicalJobStatusURLDotSegmentsRejected(t *testing.T) {
	if u, err := application.CanonicalJobStatusURL("demo-job.01"); err != nil || u != "/api/v1/jobs/demo-job.01" {
		t.Fatalf("valid dotted JobID = (%q, %v), want /api/v1/jobs/demo-job.01", u, err)
	}
	for _, bad := range []domain.JobID{"", ".", "..", "bad/slash"} {
		if u, err := application.CanonicalJobStatusURL(bad); err == nil {
			t.Fatalf("CanonicalJobStatusURL(%q) unexpectedly succeeded with %q", bad, u)
		}
	}
}

func TestDecisionSPerGrantScopeEquivalenceAndAntiEscalation(t *testing.T) {
	p1, _ := domain.ParsePipelineID("pipe-a")
	p2, _ := domain.ParsePipelineID("pipe-b")
	p3, _ := domain.ParsePipelineID("pipe-c")

	authz, err := application.NewPolicyAuthorizer(
		map[string]application.RoleGrant{
			"read-all-empty-scope": {
				Capabilities: []application.Capability{application.CapReadAllJobs, application.CapOpsOverviewRead, application.CapOpsRuntimeRead},
			},
			"ops-pipe-a-read": {
				Capabilities:     []application.Capability{application.CapReadAllJobs, application.CapOpsOverviewRead},
				AllowedPipelines: []domain.PipelineID{p1},
			},
			"ops-pipe-b-payload-retry": {
				Capabilities:     []application.Capability{application.CapReadPayload, application.CapRetryProcessing, application.CapRetryPublication},
				AllowedPipelines: []domain.PipelineID{p2},
			},
			"own-reader": {
				Capabilities: []application.Capability{application.CapReadOwnJob},
			},
			"own-payload": {
				Capabilities: []application.Capability{application.CapReadPayload},
			},
			"global-ops": {
				Capabilities: []application.Capability{
					application.CapReadAllJobs,
					application.CapReadPayload,
					application.CapRetryProcessing,
					application.CapRetryPublication,
					application.CapOpsOverviewRead,
					application.CapOpsRuntimeRead,
				},
				AllowAllPipelines: true,
			},
			"scoped-runtime-denied": {
				Capabilities:     []application.Capability{application.CapOpsRuntimeRead},
				AllowedPipelines: []domain.PipelineID{p1},
			},
		},
		nil,
	)
	if err != nil {
		t.Fatalf("NewPolicyAuthorizer: %v", err)
	}

	ctx := context.Background()
	alice, _ := application.NewPrincipal("https://idp.example", "alice", []string{"own-reader"}, nil)
	bob, _ := application.NewPrincipal("https://idp.example", "bob", []string{"own-reader"}, nil)
	emptyOps, _ := application.NewPrincipal("https://idp.example", "empty-ops", []string{"read-all-empty-scope"}, nil)
	mixed, _ := application.NewPrincipal("https://idp.example", "mixed", []string{"ops-pipe-a-read", "ops-pipe-b-payload-retry", "own-reader", "own-payload"}, nil)
	scopedRT, _ := application.NewPrincipal("https://idp.example", "scoped-rt", []string{"scoped-runtime-denied"}, nil)
	globalOps, _ := application.NewPrincipal("https://idp.example", "global-ops", []string{"global-ops"}, nil)

	// 1. Empty-scope operator grants fail closed for cross-principal read, overview, and runtime.
	aliceP1 := application.ResourceOwnership{Owner: alice.Key(), Pipeline: p1}
	if err := authz.AuthorizeReadJob(ctx, emptyOps, aliceP1); !errors.Is(err, application.ErrNotFound) {
		t.Fatalf("empty-scope CapReadAllJobs leaked cross-principal job: %v", err)
	}
	if _, err := authz.ResolveJobQueryScope(ctx, emptyOps); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("empty-scope ResolveJobQueryScope err = %v, want ErrForbidden", err)
	}
	if _, err := authz.AuthorizeOverview(ctx, emptyOps); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("empty-scope AuthorizeOverview err = %v, want ErrForbidden", err)
	}
	if err := authz.AuthorizeRuntimeDiagnostics(ctx, emptyOps); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("empty-scope AuthorizeRuntimeDiagnostics err = %v, want ErrForbidden", err)
	}

	// 2. Mixed-grant anti-escalation:
	//    mixed has CapReadAllJobs on p1, CapReadPayload+Retry on p2, and own-only CapReadPayload.
	//    MUST be able to read alice's job metadata on p1, MUST NOT escalate to read alice's payload or retry on p1,
	//    and MUST get 404 (invisible) on alice's job on p2!
	if err := authz.AuthorizeReadJob(ctx, mixed, aliceP1); err != nil {
		t.Fatalf("mixed read cross-principal p1 failed: %v", err)
	}
	if err := authz.AuthorizeReadPayload(ctx, mixed, aliceP1); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("mixed escalated payload read on cross-principal p1: err = %v, want ErrForbidden", err)
	}
	if err := authz.AuthorizeRetryProcessing(ctx, mixed, aliceP1); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("mixed escalated retry processing on p1 from p2 grant: err = %v, want ErrForbidden", err)
	}
	if err := authz.AuthorizeRetryPublication(ctx, mixed, aliceP1); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("mixed escalated retry publication on p1 from p2 grant: err = %v, want ErrForbidden", err)
	}
	aliceP2 := application.ResourceOwnership{Owner: alice.Key(), Pipeline: p2}
	if err := authz.AuthorizeReadJob(ctx, mixed, aliceP2); !errors.Is(err, application.ErrNotFound) {
		t.Fatalf("mixed saw invisible cross-principal p2: err = %v, want ErrNotFound", err)
	}
	if err := authz.AuthorizeReadPayload(ctx, mixed, aliceP2); !errors.Is(err, application.ErrNotFound) {
		t.Fatalf("mixed read payload of invisible p2: err = %v, want ErrNotFound", err)
	}
	// Own job on p3 remains readable (including payload) via own-reader + own-payload.
	mixedP3 := application.ResourceOwnership{Owner: mixed.Key(), Pipeline: p3}
	if err := authz.AuthorizeReadPayload(ctx, mixed, mixedP3); err != nil {
		t.Fatalf("mixed reading own payload on p3 failed: %v", err)
	}

	// 3. Overview & runtime diagnostics scope enforcement.
	ovMixed, err := authz.AuthorizeOverview(ctx, mixed)
	if err != nil || ovMixed.AllPipelines || len(ovMixed.AllowedPipelines) != 1 || ovMixed.AllowedPipelines[0] != p1 {
		t.Fatalf("mixed overview scope = (%+v, %v), want pipeline-scoped [pipe-a]", ovMixed, err)
	}
	if err := authz.AuthorizeRuntimeDiagnostics(ctx, scopedRT); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("pipeline-scoped runtime diagnostics must fail: %v", err)
	}
	if err := authz.AuthorizeRuntimeDiagnostics(ctx, globalOps); err != nil {
		t.Fatalf("global-ops runtime diagnostics failed: %v", err)
	}

	// 4. Exhaustive mathematical equivalence: QueryScope.Matches(r) == (AuthorizeReadJob(p, r) == nil).
	principals := []application.Principal{alice, bob, mixed, globalOps}
	owners := []application.PrincipalKey{alice.Key(), bob.Key(), mixed.Key(), globalOps.Key()}
	pipes := []domain.PipelineID{p1, p2, p3}
	for _, p := range principals {
		scope, err := authz.ResolveJobQueryScope(ctx, p)
		if err != nil {
			t.Fatalf("ResolveJobQueryScope(%s): %v", p.Subject(), err)
		}
		for _, o := range owners {
			for _, pipe := range pipes {
				res := application.ResourceOwnership{Owner: o, Pipeline: pipe}
				want := authz.AuthorizeReadJob(ctx, p, res) == nil
				got := scope.Matches(res)
				if got != want {
					t.Fatalf("scope mismatch for principal=%s owner=%s pipe=%s: scope.Matches=%t AuthorizeReadJob=%t",
						p.Subject(), o.Subject(), pipe, got, want)
				}
			}
		}
	}
}

func TestDecisionTCursorIntegrityAndTraceParentAndRetryValidation(t *testing.T) {
	if _, err := application.NewCursorSigner([]byte("too-short")); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("short cursor secret err = %v, want ErrInvalidConfig", err)
	}
	signer, err := application.NewCursorSigner([]byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	pAlice, _ := application.NewPrincipalKey("https://idp.example", "alice")
	pBob, _ := application.NewPrincipalKey("https://idp.example", "bob")
	binding := application.CursorBinding{
		Endpoint:     application.CursorEndpointJobEvents,
		Principal:    pAlice,
		ScopeDigest:  "scope-1",
		FilterDigest: "filter-1",
		SortOrder:    "id_asc",
		ParentID:     "job_001",
	}
	tok, err := signer.Sign(binding, application.CursorKey{SeqID: 42})
	if err != nil {
		t.Fatal(err)
	}
	key, err := signer.Verify(tok, binding)
	if err != nil || key.SeqID != 42 {
		t.Fatalf("Verify valid cursor = (%+v, %v), want SeqID=42", key, err)
	}
	// Tampered signature.
	if _, err := signer.Verify(tok+"x", binding); !errors.Is(err, application.ErrInvalidCursor) {
		t.Fatalf("tampered cursor err = %v, want ErrInvalidCursor", err)
	}
	// Cross-principal reuse rejected.
	crossPrincipal := binding
	crossPrincipal.Principal = pBob
	if _, err := signer.Verify(tok, crossPrincipal); !errors.Is(err, application.ErrInvalidCursor) {
		t.Fatalf("cross-principal cursor err = %v, want ErrInvalidCursor", err)
	}
	// Cross-job timeline cursor reuse rejected.
	crossJob := binding
	crossJob.ParentID = "job_002"
	if _, err := signer.Verify(tok, crossJob); !errors.Is(err, application.ErrInvalidCursor) {
		t.Fatalf("cross-job timeline cursor err = %v, want ErrInvalidCursor", err)
	}
	// Cross-filter reuse rejected.
	crossFilter := binding
	crossFilter.FilterDigest = "filter-2"
	if _, err := signer.Verify(tok, crossFilter); !errors.Is(err, application.ErrInvalidCursor) {
		t.Fatalf("cross-filter cursor err = %v, want ErrInvalidCursor", err)
	}

	// TraceParent validation.
	validTP := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	if tp, err := application.ParseTraceParent(validTP); err != nil || tp.TraceID() != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("ParseTraceParent valid = (%q, %v)", tp, err)
	}
	for _, bad := range []string{
		"",
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
		"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
	} {
		if _, err := application.ParseTraceParent(bad); !errors.Is(err, application.ErrInvalidInput) {
			t.Fatalf("ParseTraceParent(%q) err = %v, want ErrInvalidInput", bad, err)
		}
	}

	// RetryReason & ExpectedGeneration validation.
	if _, err := application.ValidateRetryReason("dependency_recovered"); err != nil {
		t.Fatalf("valid retry reason rejected: %v", err)
	}
	for _, bad := range []string{"", " leading", "trailing ", "bad\nline", strings.Repeat("a", 257)} {
		if _, err := application.ValidateRetryReason(bad); !errors.Is(err, application.ErrInvalidEnvelope) {
			t.Fatalf("ValidateRetryReason(%q) err = %v, want ErrInvalidEnvelope", bad, err)
		}
	}
	if err := application.ValidateExpectedGeneration(0); !errors.Is(err, application.ErrInvalidEnvelope) {
		t.Fatalf("gen 0 err = %v, want ErrInvalidEnvelope", err)
	}
	if err := application.ValidateExpectedGeneration(application.MaxRetryGeneration + 1); !errors.Is(err, application.ErrInvalidEnvelope) {
		t.Fatalf("gen overflow err = %v, want ErrInvalidEnvelope", err)
	}
}
