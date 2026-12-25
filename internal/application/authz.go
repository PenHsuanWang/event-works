package application

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/PenHsuanWang/event-works/internal/domain"
)

// Capability identifies a discrete server-enforced authorization capability.
type Capability string

const (
	// CapSubmitPipeline authorizes submitting new jobs to explicitly allowed pipelines.
	CapSubmitPipeline Capability = "jobs:submit"
	// CapReadOwnJob authorizes reading job metadata owned by the authenticated principal.
	CapReadOwnJob Capability = "jobs:read:own"
	// CapReadPayload authorizes reading restricted job input/result payloads for visible jobs.
	CapReadPayload Capability = "jobs:read:payload"
	// CapReadAllJobs authorizes operator cross-principal read visibility across explicitly scoped pipelines.
	CapReadAllJobs Capability = "jobs:read:all"
	// CapRetryProcessing authorizes operator processing retry of eligible failed jobs within grant scope.
	CapRetryProcessing Capability = "jobs:retry:processing"
	// CapRetryPublication authorizes operator publication requeue of eligible failed publications within grant scope.
	CapRetryPublication Capability = "jobs:retry:publication"
	// CapOpsOverviewRead authorizes bounded operations overview aggregate queries within grant scope (Decision S).
	CapOpsOverviewRead Capability = "ops:overview:read"
	// CapOpsRuntimeRead authorizes privileged global runtime and dependency diagnostics (Decision S/W).
	CapOpsRuntimeRead Capability = "ops:runtime:read"
)

// ResourceOwnership identifies the server-recorded owner and pipeline of an existing resource.
type ResourceOwnership struct {
	Owner    PrincipalKey
	Pipeline domain.PipelineID
}

// QueryScope represents the exact server-derived SQL authorization predicate for
// list queries (jobs, publications). Every row matched by QueryScope.Matches is
// mathematically equivalent to AuthorizeReadJob returning nil (Decision S).
type QueryScope struct {
	Owner                          PrincipalKey
	AllowOwnAllPipelines           bool
	AllowedOwnPipelines            []domain.PipelineID
	AllowAllPrincipalsAllPipelines bool
	AllowedCrossPrincipalPipelines []domain.PipelineID
}

// HasCrossPrincipalAccess reports whether this scope grants any cross-principal operator access.
func (s QueryScope) HasCrossPrincipalAccess() bool {
	return s.AllowAllPrincipalsAllPipelines || len(s.AllowedCrossPrincipalPipelines) > 0
}

// Matches reports whether the given resource ownership is authorized under this scope.
func (s QueryScope) Matches(resource ResourceOwnership) bool {
	if err := resource.Owner.Validate(); err != nil {
		return false
	}
	if s.AllowAllPrincipalsAllPipelines {
		return true
	}
	if resource.Pipeline.Validate() == nil && slices.Contains(s.AllowedCrossPrincipalPipelines, resource.Pipeline) {
		return true
	}
	if resource.Owner == s.Owner {
		if s.AllowOwnAllPipelines {
			return true
		}
		if resource.Pipeline.Validate() == nil && slices.Contains(s.AllowedOwnPipelines, resource.Pipeline) {
			return true
		}
	}
	return false
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of the effective scope
// for HMAC cursor binding (Decision T).
func (s QueryScope) CanonicalDigest() string {
	h := sha256.New()
	writeLP := func(v string) {
		_, _ = fmt.Fprintf(h, "%d:%s|", len(v), v)
	}
	writeLP("v1_job_scope")
	writeLP(s.Owner.Issuer())
	writeLP(s.Owner.Subject())
	writeLP(fmt.Sprintf("%t|%t", s.AllowOwnAllPipelines, s.AllowAllPrincipalsAllPipelines))
	writeLP(fmt.Sprintf("own:%d", len(s.AllowedOwnPipelines)))
	for _, p := range s.AllowedOwnPipelines {
		writeLP(p.String())
	}
	writeLP(fmt.Sprintf("cross:%d", len(s.AllowedCrossPrincipalPipelines)))
	for _, p := range s.AllowedCrossPrincipalPipelines {
		writeLP(p.String())
	}
	return hex.EncodeToString(h.Sum(nil))
}

// PipelineQueryScope represents the exact pipeline visibility scope for GET /api/v1/pipelines.
type PipelineQueryScope struct {
	AllowAllPipelines bool
	AllowedPipelines  []domain.PipelineID
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of the pipeline scope.
func (s PipelineQueryScope) CanonicalDigest() string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "v1_pipe_scope|%t|%d|", s.AllowAllPipelines, len(s.AllowedPipelines))
	for _, p := range s.AllowedPipelines {
		_, _ = fmt.Fprintf(h, "%d:%s|", len(p), p)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// OverviewScope represents the exact pipeline scope authorized for GET /api/v1/overview.
// Only global overview operators (AllPipelines=true) may view singleton global capacity counters.
type OverviewScope struct {
	AllPipelines     bool
	AllowedPipelines []domain.PipelineID
}

// Authorizer enforces server-owned deny-by-default access control over verified principals.
type Authorizer interface {
	AuthorizeSubmit(ctx context.Context, principal Principal, pipeline domain.PipelineID) error
	AuthorizeReadJob(ctx context.Context, principal Principal, resource ResourceOwnership) error
	AuthorizeReadPayload(ctx context.Context, principal Principal, resource ResourceOwnership) error
	AuthorizeReplay(ctx context.Context, principal Principal, resource ResourceOwnership) error
	AuthorizeRetryProcessing(ctx context.Context, principal Principal, resource ResourceOwnership) error
	AuthorizeRetryPublication(ctx context.Context, principal Principal, resource ResourceOwnership) error
}

// OperationsAuthorizer extends Authorizer with Decision S scoped query, overview,
// pipeline list, and global runtime diagnostic authorization.
type OperationsAuthorizer interface {
	Authorizer
	ResolveJobQueryScope(ctx context.Context, principal Principal) (QueryScope, error)
	ResolvePipelineScope(ctx context.Context, principal Principal) (PipelineQueryScope, error)
	AuthorizeOverview(ctx context.Context, principal Principal) (OverviewScope, error)
	AuthorizeRuntimeDiagnostics(ctx context.Context, principal Principal) error
	CanViewActorIdentity(ctx context.Context, principal Principal, resource ResourceOwnership) bool
}

// RoleGrant maps a server-configured role or scope name to explicit capabilities
// and allowed pipelines. Never trust caller-supplied role or owner fields.
type RoleGrant struct {
	Capabilities      []Capability
	AllowedPipelines  []domain.PipelineID
	AllowAllPipelines bool
}

// PolicyAuthorizer is an immutable, deny-by-default server-side authorization policy
// mapping verified principal roles/scopes to capabilities and pipeline permissions.
//
// Decision S Per-Grant Evaluation Invariant:
//   - Every capability is evaluated strictly together with the pipeline scope of
//     its OWN matching role/scope grant. A capability in grant A is never combined
//     with unrelated pipeline permissions from grant B.
//   - Cross-principal operator capabilities (CapReadAllJobs, CapOpsOverviewRead,
//     CapOpsRuntimeRead, cross-principal CapReadPayload / CapRetryProcessing /
//     CapRetryPublication) require explicit pipeline scope (AllowAllPipelines=true
//     or matching AllowedPipelines); an empty pipeline scope fails closed.
//   - Own-resource read/replay grants (CapReadOwnJob, own CapReadPayload, own
//     AuthorizeReplay) preserve historical own-job access when AllowedPipelines
//     is empty so disabled/retired pipelines do not break own-job replay/read.
type PolicyAuthorizer struct {
	roleGrants  map[string]compiledGrant
	scopeGrants map[string]compiledGrant
}

var _ OperationsAuthorizer = (*PolicyAuthorizer)(nil)

type compiledGrant struct {
	capabilities      map[Capability]struct{}
	allowedPipelines  map[domain.PipelineID]struct{}
	allowAllPipelines bool
}

func (g compiledGrant) hasCap(c Capability) bool {
	_, ok := g.capabilities[c]
	return ok
}

// coversPipelineExplicit requires explicit pipeline authorization (AllowAllPipelines or membership).
// Used for submit, cross-principal operator read/payload/retry, overview, and runtime diagnostics.
func (g compiledGrant) coversPipelineExplicit(p domain.PipelineID) bool {
	if g.allowAllPipelines {
		return true
	}
	if p.Validate() != nil {
		return false
	}
	_, ok := g.allowedPipelines[p]
	return ok
}

// coversOwnPipeline preserves existing own-job read/replay semantics: an own-job grant
// with no explicit pipeline list covers the principal's own historical jobs across all
// pipelines; when AllowedPipelines is explicitly specified, it constrains to those pipelines.
func (g compiledGrant) coversOwnPipeline(p domain.PipelineID) bool {
	if g.allowAllPipelines || len(g.allowedPipelines) == 0 {
		return true
	}
	if p.Validate() != nil {
		return false
	}
	_, ok := g.allowedPipelines[p]
	return ok
}

// NewPolicyAuthorizer validates and freezes a server-owned authorization policy.
func NewPolicyAuthorizer(roleGrants, scopeGrants map[string]RoleGrant) (*PolicyAuthorizer, error) {
	compiledRoles, err := compileGrantMap(roleGrants, "role")
	if err != nil {
		return nil, err
	}
	compiledScopes, err := compileGrantMap(scopeGrants, "scope")
	if err != nil {
		return nil, err
	}
	return &PolicyAuthorizer{
		roleGrants:  compiledRoles,
		scopeGrants: compiledScopes,
	}, nil
}

func compileGrantMap(in map[string]RoleGrant, kind string) (map[string]compiledGrant, error) {
	out := make(map[string]compiledGrant, len(in))
	for name, grant := range in {
		if !isValidPrincipalField(name, maxPrincipalClaimItemLen) {
			return nil, fmt.Errorf("invalid %s grant name: %w", kind, ErrInvalidConfig)
		}
		caps := make(map[Capability]struct{}, len(grant.Capabilities))
		for _, c := range grant.Capabilities {
			if !isValidCapability(c) {
				return nil, fmt.Errorf("invalid capability %q in %s grant: %w", c, kind, ErrInvalidConfig)
			}
			caps[c] = struct{}{}
		}
		pipes := make(map[domain.PipelineID]struct{}, len(grant.AllowedPipelines))
		for _, p := range grant.AllowedPipelines {
			if err := p.Validate(); err != nil {
				return nil, fmt.Errorf("invalid pipeline in %s grant: %w", kind, ErrInvalidConfig)
			}
			pipes[p] = struct{}{}
		}
		out[name] = compiledGrant{
			capabilities:      caps,
			allowedPipelines:  pipes,
			allowAllPipelines: grant.AllowAllPipelines,
		}
	}
	return out, nil
}

var allCapabilities = []Capability{
	CapSubmitPipeline,
	CapReadOwnJob,
	CapReadPayload,
	CapReadAllJobs,
	CapRetryProcessing,
	CapRetryPublication,
	CapOpsOverviewRead,
	CapOpsRuntimeRead,
}

func isValidCapability(c Capability) bool {
	return slices.Contains(allCapabilities, c)
}

func (a *PolicyAuthorizer) matchedGrants(p Principal) []compiledGrant {
	if a == nil {
		return nil
	}
	var grants []compiledGrant
	for _, r := range p.roles {
		if g, ok := a.roleGrants[r]; ok {
			grants = append(grants, g)
		}
	}
	for _, s := range p.scopes {
		if g, ok := a.scopeGrants[s]; ok {
			grants = append(grants, g)
		}
	}
	return grants
}

// AuthorizeSubmit verifies a single grant authorizes submitting new jobs to the named pipeline.
// Returns ErrForbidden (HTTP 403) when denied.
func (a *PolicyAuthorizer) AuthorizeSubmit(ctx context.Context, principal Principal, pipeline domain.PipelineID) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := principal.Validate(); err != nil {
		return ErrUnauthenticated
	}
	if err := pipeline.Validate(); err != nil {
		return fmt.Errorf("pipeline id: %w", ErrInvalidEnvelope)
	}
	for _, g := range a.matchedGrants(principal) {
		if g.hasCap(CapSubmitPipeline) && g.coversPipelineExplicit(pipeline) {
			return nil
		}
	}
	return ErrForbidden
}

// AuthorizeReadJob verifies whether the principal may view an existing job's metadata.
// Per-grant pipeline scope is enforced for CapReadAllJobs so pipeline-scoped operators
// cannot read cross-principal jobs outside their authorized pipelines (Decision S).
// Cross-principal inaccessible resources return ErrNotFound (HTTP 404).
func (a *PolicyAuthorizer) AuthorizeReadJob(ctx context.Context, principal Principal, resource ResourceOwnership) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := principal.Validate(); err != nil {
		return ErrUnauthenticated
	}
	if err := resource.Owner.Validate(); err != nil {
		return ErrNotFound
	}
	grants := a.matchedGrants(principal)
	if resource.Owner == principal.Key() {
		for _, g := range grants {
			if g.hasCap(CapReadOwnJob) && g.coversOwnPipeline(resource.Pipeline) {
				return nil
			}
			if g.hasCap(CapReadAllJobs) && g.coversPipelineExplicit(resource.Pipeline) {
				return nil
			}
		}
		return ErrForbidden
	}
	for _, g := range grants {
		if g.hasCap(CapReadAllJobs) && g.coversPipelineExplicit(resource.Pipeline) {
			return nil
		}
	}
	return ErrNotFound
}

// AuthorizeReadPayload verifies resource visibility first (returning ErrNotFound
// for invisible cross-principal resources), then requires a matching grant with
// CapReadPayload covering the resource's pipeline scope (preventing mixed-grant escalation).
func (a *PolicyAuthorizer) AuthorizeReadPayload(ctx context.Context, principal Principal, resource ResourceOwnership) error {
	if err := a.AuthorizeReadJob(ctx, principal, resource); err != nil {
		return err
	}
	isOwn := resource.Owner == principal.Key()
	for _, g := range a.matchedGrants(principal) {
		if !g.hasCap(CapReadPayload) {
			continue
		}
		if isOwn {
			if g.coversOwnPipeline(resource.Pipeline) {
				return nil
			}
		} else {
			if g.coversPipelineExplicit(resource.Pipeline) {
				return nil
			}
		}
	}
	return ErrForbidden
}

// AuthorizeReplay verifies that the principal remains entitled to access its
// previously admitted job under current policy (even if the historical pipeline
// revision is disabled or removed for new submissions).
func (a *PolicyAuthorizer) AuthorizeReplay(ctx context.Context, principal Principal, resource ResourceOwnership) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := principal.Validate(); err != nil {
		return ErrUnauthenticated
	}
	if err := resource.Owner.Validate(); err != nil {
		return ErrNotFound
	}
	if resource.Owner != principal.Key() {
		return ErrNotFound
	}
	for _, g := range a.matchedGrants(principal) {
		if g.hasCap(CapReadOwnJob) && g.coversOwnPipeline(resource.Pipeline) {
			return nil
		}
		if g.hasCap(CapReadAllJobs) && g.coversPipelineExplicit(resource.Pipeline) {
			return nil
		}
		if g.hasCap(CapSubmitPipeline) && g.coversPipelineExplicit(resource.Pipeline) {
			return nil
		}
	}
	return ErrForbidden
}

// AuthorizeRetryProcessing verifies visibility first (non-disclosing 404 if invisible),
// then requires a single matching grant with CapRetryProcessing covering the resource's
// explicit pipeline scope (preventing mixed-grant escalation).
func (a *PolicyAuthorizer) AuthorizeRetryProcessing(ctx context.Context, principal Principal, resource ResourceOwnership) error {
	if err := a.AuthorizeReadJob(ctx, principal, resource); err != nil {
		return err
	}
	for _, g := range a.matchedGrants(principal) {
		if g.hasCap(CapRetryProcessing) && g.coversPipelineExplicit(resource.Pipeline) {
			return nil
		}
	}
	return ErrForbidden
}

// AuthorizeRetryPublication verifies visibility first (non-disclosing 404 if invisible),
// then requires a single matching grant with CapRetryPublication covering the resource's
// explicit pipeline scope (preventing mixed-grant escalation).
func (a *PolicyAuthorizer) AuthorizeRetryPublication(ctx context.Context, principal Principal, resource ResourceOwnership) error {
	if err := a.AuthorizeReadJob(ctx, principal, resource); err != nil {
		return err
	}
	for _, g := range a.matchedGrants(principal) {
		if g.hasCap(CapRetryPublication) && g.coversPipelineExplicit(resource.Pipeline) {
			return nil
		}
	}
	return ErrForbidden
}

// ResolveJobQueryScope derives the exact SQL authorization scope equivalent to
// AuthorizeReadJob before database execution and pagination (Decision S/T).
func (a *PolicyAuthorizer) ResolveJobQueryScope(ctx context.Context, principal Principal) (QueryScope, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return QueryScope{}, err
		}
	}
	if err := principal.Validate(); err != nil {
		return QueryScope{}, ErrUnauthenticated
	}
	scope := QueryScope{Owner: principal.Key()}
	ownPipes := make(map[domain.PipelineID]struct{})
	crossPipes := make(map[domain.PipelineID]struct{})

	for _, g := range a.matchedGrants(principal) {
		if g.hasCap(CapReadAllJobs) {
			if g.allowAllPipelines {
				scope.AllowAllPrincipalsAllPipelines = true
			} else {
				for p := range g.allowedPipelines {
					crossPipes[p] = struct{}{}
				}
			}
		}
		if g.hasCap(CapReadOwnJob) {
			if g.allowAllPipelines || len(g.allowedPipelines) == 0 {
				scope.AllowOwnAllPipelines = true
			} else {
				for p := range g.allowedPipelines {
					ownPipes[p] = struct{}{}
				}
			}
		}
	}

	if scope.AllowAllPrincipalsAllPipelines {
		scope.AllowOwnAllPipelines = false
		scope.AllowedOwnPipelines = nil
		scope.AllowedCrossPrincipalPipelines = nil
		return scope, nil
	}
	if len(crossPipes) > 0 {
		scope.AllowedCrossPrincipalPipelines = sortedPipelines(crossPipes)
	}
	if scope.AllowOwnAllPipelines {
		scope.AllowedOwnPipelines = nil
	} else if len(ownPipes) > 0 {
		// Remove own pipelines already covered by cross-principal pipes to keep canonical scope minimal.
		for p := range crossPipes {
			delete(ownPipes, p)
		}
		if len(ownPipes) > 0 {
			scope.AllowedOwnPipelines = sortedPipelines(ownPipes)
		}
	}

	if !scope.AllowOwnAllPipelines && len(scope.AllowedOwnPipelines) == 0 && len(scope.AllowedCrossPrincipalPipelines) == 0 {
		return QueryScope{}, ErrForbidden
	}
	return scope, nil
}

// ResolvePipelineScope derives the exact permitted pipeline set for GET /api/v1/pipelines.
func (a *PolicyAuthorizer) ResolvePipelineScope(ctx context.Context, principal Principal) (PipelineQueryScope, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return PipelineQueryScope{}, err
		}
	}
	if err := principal.Validate(); err != nil {
		return PipelineQueryScope{}, ErrUnauthenticated
	}
	var (
		hasAnyCap bool
		allowAll  bool
		pipes     = make(map[domain.PipelineID]struct{})
	)
	for _, g := range a.matchedGrants(principal) {
		if !(g.hasCap(CapSubmitPipeline) || g.hasCap(CapReadOwnJob) || g.hasCap(CapReadAllJobs) ||
			g.hasCap(CapOpsOverviewRead) || g.hasCap(CapOpsRuntimeRead)) {
			continue
		}
		hasAnyCap = true
		if g.allowAllPipelines {
			allowAll = true
		} else {
			for p := range g.allowedPipelines {
				pipes[p] = struct{}{}
			}
		}
	}
	if !hasAnyCap {
		return PipelineQueryScope{}, ErrForbidden
	}
	if allowAll {
		return PipelineQueryScope{AllowAllPipelines: true}, nil
	}
	if len(pipes) == 0 {
		return PipelineQueryScope{}, ErrForbidden
	}
	return PipelineQueryScope{AllowedPipelines: sortedPipelines(pipes)}, nil
}

// AuthorizeOverview derives the exact pipeline scope for GET /api/v1/overview.
// Only grants carrying CapOpsOverviewRead with AllowAllPipelines=true authorize global aggregates;
// pipeline-scoped grants restrict aggregates strictly to their explicitly permitted pipelines.
func (a *PolicyAuthorizer) AuthorizeOverview(ctx context.Context, principal Principal) (OverviewScope, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return OverviewScope{}, err
		}
	}
	if err := principal.Validate(); err != nil {
		return OverviewScope{}, ErrUnauthenticated
	}
	pipes := make(map[domain.PipelineID]struct{})
	for _, g := range a.matchedGrants(principal) {
		if !g.hasCap(CapOpsOverviewRead) {
			continue
		}
		if g.allowAllPipelines {
			return OverviewScope{AllPipelines: true}, nil
		}
		for p := range g.allowedPipelines {
			pipes[p] = struct{}{}
		}
	}
	if len(pipes) == 0 {
		return OverviewScope{}, ErrForbidden
	}
	return OverviewScope{AllowedPipelines: sortedPipelines(pipes)}, nil
}

// AuthorizeRuntimeDiagnostics requires explicit global authorization:
// a single matching grant carrying BOTH CapOpsRuntimeRead AND AllowAllPipelines=true (Decision W).
func (a *PolicyAuthorizer) AuthorizeRuntimeDiagnostics(ctx context.Context, principal Principal) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := principal.Validate(); err != nil {
		return ErrUnauthenticated
	}
	for _, g := range a.matchedGrants(principal) {
		if g.hasCap(CapOpsRuntimeRead) && g.allowAllPipelines {
			return nil
		}
	}
	return ErrForbidden
}

// CanViewActorIdentity reports whether the principal holds cross-principal operator read
// scope for the given resource, controlling timeline actor redaction (Decision S).
func (a *PolicyAuthorizer) CanViewActorIdentity(_ context.Context, principal Principal, resource ResourceOwnership) bool {
	if principal.Validate() != nil {
		return false
	}
	for _, g := range a.matchedGrants(principal) {
		if g.hasCap(CapReadAllJobs) && g.coversPipelineExplicit(resource.Pipeline) {
			return true
		}
	}
	return false
}

func sortedPipelines(m map[domain.PipelineID]struct{}) []domain.PipelineID {
	out := make([]domain.PipelineID, 0, len(m))
	for p := range m {
		out = append(out, p)
	}
	slices.SortFunc(out, func(a, b domain.PipelineID) int {
		return strings.Compare(a.String(), b.String())
	})
	return out
}
