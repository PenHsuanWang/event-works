package application

import (
	"context"
	"fmt"
	"slices"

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
	// CapReadAllJobs authorizes operator cross-principal read visibility across jobs.
	CapReadAllJobs Capability = "jobs:read:all"
	// CapRetryProcessing authorizes operator processing retry of eligible failed jobs.
	CapRetryProcessing Capability = "jobs:retry:processing"
	// CapRetryPublication authorizes operator publication requeue of eligible failed publications.
	CapRetryPublication Capability = "jobs:retry:publication"
)

// ResourceOwnership identifies the server-recorded owner and pipeline of an existing resource.
type ResourceOwnership struct {
	Owner    PrincipalKey
	Pipeline domain.PipelineID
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

// RoleGrant maps a server-configured role or scope name to explicit capabilities
// and allowed pipelines. Never trust caller-supplied role or owner fields.
type RoleGrant struct {
	Capabilities      []Capability
	AllowedPipelines  []domain.PipelineID
	AllowAllPipelines bool
}

// PolicyAuthorizer is an immutable, deny-by-default server-side authorization policy
// mapping verified principal roles/scopes to capabilities and pipeline permissions.
type PolicyAuthorizer struct {
	roleGrants  map[string]compiledGrant
	scopeGrants map[string]compiledGrant
}

type compiledGrant struct {
	capabilities      map[Capability]struct{}
	allowedPipelines  map[domain.PipelineID]struct{}
	allowAllPipelines bool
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

func hasCapability(grants []compiledGrant, cap Capability) bool {
	for _, g := range grants {
		if _, ok := g.capabilities[cap]; ok {
			return true
		}
	}
	return false
}

// AuthorizeSubmit verifies the principal may submit new jobs to the named pipeline.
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
		if _, ok := g.capabilities[CapSubmitPipeline]; !ok {
			continue
		}
		if g.allowAllPipelines {
			return nil
		}
		if _, ok := g.allowedPipelines[pipeline]; ok {
			return nil
		}
	}
	return ErrForbidden
}

// AuthorizeReadJob verifies whether the principal may view an existing job's metadata.
// Cross-principal resources without CapReadAllJobs return ErrNotFound (HTTP 404)
// under EventWorks' non-disclosure policy.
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
		if hasCapability(grants, CapReadOwnJob) || hasCapability(grants, CapReadAllJobs) {
			return nil
		}
		return ErrForbidden
	}
	if hasCapability(grants, CapReadAllJobs) {
		return nil
	}
	return ErrNotFound
}

// AuthorizeReadPayload verifies resource visibility first (returning ErrNotFound
// for invisible cross-principal resources), then requires explicit CapReadPayload.
func (a *PolicyAuthorizer) AuthorizeReadPayload(ctx context.Context, principal Principal, resource ResourceOwnership) error {
	if err := a.AuthorizeReadJob(ctx, principal, resource); err != nil {
		return err
	}
	if !hasCapability(a.matchedGrants(principal), CapReadPayload) {
		return ErrForbidden
	}
	return nil
}

// AuthorizeReplay verifies that the principal remains entitled to access its
// previously admitted job under current policy (even if the historical pipeline
// revision is no longer open for new submissions).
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
	// Idempotency scope is owned per principal; a principal may replay only its own job
	// when it retains either read-own/read-all or pipeline submission entitlement.
	if resource.Owner != principal.Key() {
		return ErrNotFound
	}
	grants := a.matchedGrants(principal)
	if hasCapability(grants, CapReadOwnJob) || hasCapability(grants, CapReadAllJobs) {
		return nil
	}
	if resource.Pipeline.Validate() == nil {
		for _, g := range grants {
			if _, ok := g.capabilities[CapSubmitPipeline]; !ok {
				continue
			}
			if g.allowAllPipelines {
				return nil
			}
			if _, ok := g.allowedPipelines[resource.Pipeline]; ok {
				return nil
			}
		}
	}
	return ErrForbidden
}

// AuthorizeRetryProcessing verifies visibility and the distinct CapRetryProcessing capability.
func (a *PolicyAuthorizer) AuthorizeRetryProcessing(ctx context.Context, principal Principal, resource ResourceOwnership) error {
	if err := a.AuthorizeReadJob(ctx, principal, resource); err != nil {
		return err
	}
	if !hasCapability(a.matchedGrants(principal), CapRetryProcessing) {
		return ErrForbidden
	}
	return nil
}

// AuthorizeRetryPublication verifies visibility and the distinct CapRetryPublication capability.
func (a *PolicyAuthorizer) AuthorizeRetryPublication(ctx context.Context, principal Principal, resource ResourceOwnership) error {
	if err := a.AuthorizeReadJob(ctx, principal, resource); err != nil {
		return err
	}
	if !hasCapability(a.matchedGrants(principal), CapRetryPublication) {
		return ErrForbidden
	}
	return nil
}
