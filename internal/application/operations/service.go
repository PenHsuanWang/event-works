// Package operations implements the transport-independent PR06 operations query
// and audited phase-specific retry services backed strictly by consumer-owned
// application ports.
package operations

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	sortJobsDesc        = "created_at_desc_id_desc"
	sortPubsDesc        = "created_at_desc_event_id_desc"
	sortTimelineAsc     = "id_asc"
	sortPipelinesAsc    = "pipeline_id_asc"
	redactedActorMarker = "operator"
)

// Config holds validated dependencies and limits for OperationsService.
type Config struct {
	Authorizer       application.OperationsAuthorizer
	ReadStore        application.OperationsReadStore
	Jobs             application.JobRecordStore
	Pipelines        application.PipelineStore
	ExecutionStore   application.JobExecutionStore
	PublicationStore application.PublicationStore
	CursorSigner     *application.CursorSigner
	RuntimeStatus    application.RuntimeStatusProvider
	Metrics          application.MetricsRecorder
	MaxActiveJobs    int64
	MaxLogicalBytes  int64
}

// Service implements application.OperationsQueryPort and application.RetryControlPort.
type Service struct {
	authz           application.OperationsAuthorizer
	readStore       application.OperationsReadStore
	jobs            application.JobRecordStore
	pipelines       application.PipelineStore
	execStore       application.JobExecutionStore
	pubStore        application.PublicationStore
	cursors         *application.CursorSigner
	runtimeStatus   application.RuntimeStatusProvider
	metrics         application.MetricsRecorder
	maxActiveJobs   int64
	maxLogicalBytes int64
}

var (
	_ application.OperationsQueryPort = (*Service)(nil)
	_ application.RetryControlPort    = (*Service)(nil)
)

// NewService validates dependencies and constructs an Operations Service.
func NewService(cfg Config) (*Service, error) {
	if cfg.Authorizer == nil || cfg.ReadStore == nil || cfg.Jobs == nil || cfg.Pipelines == nil ||
		cfg.ExecutionStore == nil || cfg.PublicationStore == nil || cfg.CursorSigner == nil {
		return nil, fmt.Errorf("operations Service requires non-nil authorizer, stores, and cursor signer: %w", application.ErrInvalidConfig)
	}
	if cfg.MaxActiveJobs < 1 || cfg.MaxLogicalBytes < 1 {
		return nil, fmt.Errorf("operations Service requires positive capacity limits: %w", application.ErrInvalidConfig)
	}
	metrics := cfg.Metrics
	if metrics == nil {
		metrics = application.NopMetricsRecorder{}
	}
	return &Service{
		authz:           cfg.Authorizer,
		readStore:       cfg.ReadStore,
		jobs:            cfg.Jobs,
		pipelines:       cfg.Pipelines,
		execStore:       cfg.ExecutionStore,
		pubStore:        cfg.PublicationStore,
		cursors:         cfg.CursorSigner,
		runtimeStatus:   cfg.RuntimeStatus,
		metrics:         metrics,
		maxActiveJobs:   cfg.MaxActiveJobs,
		maxLogicalBytes: cfg.MaxLogicalBytes,
	}, nil
}

// ListJobs returns one authorization-scoped keyset page of jobs (no raw payloads).
func (s *Service) ListJobs(ctx context.Context, principal application.Principal, filter application.JobListFilter) (application.JobListPage, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.JobListPage{}, err
	}
	if err := filter.Validate(); err != nil {
		return application.JobListPage{}, err
	}
	scope, err := s.authz.ResolveJobQueryScope(ctx, principal)
	if err != nil {
		return application.JobListPage{}, err
	}
	binding := application.CursorBinding{
		Endpoint:     application.CursorEndpointJobs,
		Principal:    principal.Key(),
		ScopeDigest:  scope.CanonicalDigest(),
		FilterDigest: filter.Digest(),
		SortOrder:    sortJobsDesc,
	}
	var after *application.CursorKey
	if filter.Cursor != "" {
		k, err := s.cursors.Verify(filter.Cursor, binding)
		if err != nil {
			return application.JobListPage{}, err
		}
		if k.ID == "" || k.TimestampNano == 0 {
			return application.JobListPage{}, fmt.Errorf("incomplete jobs cursor key: %w", application.ErrInvalidCursor)
		}
		after = &k
	}
	items, hasMore, err := s.readStore.ListJobsScoped(ctx, scope, filter, after)
	if err != nil {
		return application.JobListPage{}, err
	}
	var nextCursor *string
	if hasMore && len(items) > 0 {
		last := items[len(items)-1]
		tok, err := s.cursors.Sign(binding, application.CursorKey{
			TimestampNano: last.CreatedAt.UTC().UnixNano(),
			ID:            last.JobID.String(),
		})
		if err != nil {
			return application.JobListPage{}, err
		}
		nextCursor = &tok
	}
	return application.JobListPage{Items: items, NextCursor: nextCursor}, nil
}

// GetJob returns a single authorized job metadata projection (non-disclosing 404 for invisible jobs).
func (s *Service) GetJob(ctx context.Context, principal application.Principal, jobID domain.JobID) (application.JobSnapshot, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.JobSnapshot{}, err
	}
	if err := jobID.Validate(); err != nil {
		return application.JobSnapshot{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	snap, ownership, err := s.jobs.GetJobWithOwner(ctx, jobID)
	if err != nil {
		return application.JobSnapshot{}, err
	}
	if err := s.authz.AuthorizeReadJob(ctx, principal, ownership); err != nil {
		return application.JobSnapshot{}, err
	}
	return snap, nil
}

// GetJobInput enforces resource visibility BEFORE payload capability and retention tombstone checks.
// Inaccessible resources return 404 (never disclosing 410); visible resources without CapReadPayload return 403.
func (s *Service) GetJobInput(ctx context.Context, principal application.Principal, jobID domain.JobID) (application.JobPayloadRecord, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.JobPayloadRecord{}, err
	}
	if err := jobID.Validate(); err != nil {
		return application.JobPayloadRecord{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	rec, ownership, purgedAt, err := s.readStore.GetJobInputWithOwner(ctx, jobID)
	if err != nil {
		return application.JobPayloadRecord{}, err
	}
	if err := s.authz.AuthorizeReadPayload(ctx, principal, ownership); err != nil {
		return application.JobPayloadRecord{}, err
	}
	if purgedAt != nil {
		return application.JobPayloadRecord{}, application.ErrPayloadPurged
	}
	if len(rec.Data) < 2 {
		return application.JobPayloadRecord{}, fmt.Errorf("job input bytes missing without purge tombstone: %w", application.ErrArtifactCorrupt)
	}
	return rec, nil
}

// GetJobResult enforces resource visibility -> CapReadPayload -> authoritative purge tombstone
// -> lifecycle readiness -> artifact integrity distinction (never inferring purge from a missing row).
func (s *Service) GetJobResult(ctx context.Context, principal application.Principal, jobID domain.JobID) (application.JobPayloadRecord, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.JobPayloadRecord{}, err
	}
	if err := jobID.Validate(); err != nil {
		return application.JobPayloadRecord{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	rec, ownership, status, purgedAt, hasResult, err := s.readStore.GetJobResultWithOwner(ctx, jobID)
	if err != nil {
		return application.JobPayloadRecord{}, err
	}
	if err := s.authz.AuthorizeReadPayload(ctx, principal, ownership); err != nil {
		return application.JobPayloadRecord{}, err
	}
	if purgedAt != nil {
		return application.JobPayloadRecord{}, application.ErrPayloadPurged
	}
	if hasResult {
		if len(rec.Data) < 2 {
			return application.JobPayloadRecord{}, fmt.Errorf("stored result bytes invalid: %w", application.ErrArtifactCorrupt)
		}
		return rec, nil
	}
	switch status {
	case domain.JobStateAccepted, domain.JobStateProcessing, domain.JobStateProcessRetrying:
		return application.JobPayloadRecord{}, fmt.Errorf("job result not yet produced (status=%s): %w", status, application.ErrResultNotReady)
	case domain.JobStateProcessingFailed:
		return application.JobPayloadRecord{}, fmt.Errorf("job failed processing without producing a result: %w", application.ErrResultNotReady)
	default:
		// Post-T4 states (PUBLISH_PENDING, PUBLISH_RETRYING, PUBLISH_FAILED, COMPLETED) MUST have a result
		// unless authoritatively purged (checked above). Missing row is an integrity defect, never HTTP 410.
		return application.JobPayloadRecord{}, fmt.Errorf("required result artifact missing for job in state %s: %w", status, application.ErrArtifactCorrupt)
	}
}

// ListJobTimeline returns authoritative append-only job_history entries ordered by SeqID ASC,
// binding the cursor to parent job_id and redacting sensitive actor identities per policy.
func (s *Service) ListJobTimeline(ctx context.Context, principal application.Principal, jobID domain.JobID, filter application.TimelineFilter) (application.TimelinePage, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.TimelinePage{}, err
	}
	if err := jobID.Validate(); err != nil {
		return application.TimelinePage{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if err := filter.Validate(); err != nil {
		return application.TimelinePage{}, err
	}
	_, ownership, err := s.jobs.GetJobWithOwner(ctx, jobID)
	if err != nil {
		return application.TimelinePage{}, err
	}
	if err := s.authz.AuthorizeReadJob(ctx, principal, ownership); err != nil {
		return application.TimelinePage{}, err
	}
	canSeeActor := s.authz.CanViewActorIdentity(ctx, principal, ownership)

	binding := application.CursorBinding{
		Endpoint:     application.CursorEndpointJobEvents,
		Principal:    principal.Key(),
		ScopeDigest:  fmt.Sprintf("job_timeline:%t", canSeeActor),
		FilterDigest: "none",
		SortOrder:    sortTimelineAsc,
		ParentID:     jobID.String(),
	}
	var afterSeq *int64
	if filter.Cursor != "" {
		k, err := s.cursors.Verify(filter.Cursor, binding)
		if err != nil {
			return application.TimelinePage{}, err
		}
		if k.SeqID < 1 {
			return application.TimelinePage{}, fmt.Errorf("incomplete timeline cursor key: %w", application.ErrInvalidCursor)
		}
		seq := k.SeqID
		afterSeq = &seq
	}
	items, hasMore, err := s.readStore.ListJobTimeline(ctx, jobID, filter.Limit, afterSeq)
	if err != nil {
		return application.TimelinePage{}, err
	}
	for i := range items {
		isOperatorAudit := items[i].ActorIssuer != "" || items[i].ActorSubject != "" || items[i].AuditID != ""
		if isOperatorAudit {
			if !canSeeActor {
				items[i].ActorIssuer = ""
				items[i].ActorSubject = redactedActorMarker
				items[i].ActorRedacted = true
				if items[i].Reason != "" {
					items[i].Reason = ""
					items[i].ReasonRedacted = true
				}
			}
		} else if items[i].Reason != "" {
			items[i].Reason = normalizeSystemTransitionReason(items[i].Reason)
		}
	}
	var nextCursor *string
	if hasMore && len(items) > 0 {
		last := items[len(items)-1]
		tok, err := s.cursors.Sign(binding, application.CursorKey{SeqID: last.SeqID})
		if err != nil {
			return application.TimelinePage{}, err
		}
		nextCursor = &tok
	}
	return application.TimelinePage{Items: items, NextCursor: nextCursor}, nil
}

// ListPipelines returns authorized configured pipelines ordered by pipeline_id ASC.
func (s *Service) ListPipelines(ctx context.Context, principal application.Principal, filter application.PipelineListFilter) (application.PipelineListPage, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.PipelineListPage{}, err
	}
	if err := filter.Validate(); err != nil {
		return application.PipelineListPage{}, err
	}
	scope, err := s.authz.ResolvePipelineScope(ctx, principal)
	if err != nil {
		return application.PipelineListPage{}, err
	}
	binding := application.CursorBinding{
		Endpoint:     application.CursorEndpointPipelines,
		Principal:    principal.Key(),
		ScopeDigest:  scope.CanonicalDigest(),
		FilterDigest: "none",
		SortOrder:    sortPipelinesAsc,
	}
	var afterID *string
	if filter.Cursor != "" {
		k, err := s.cursors.Verify(filter.Cursor, binding)
		if err != nil {
			return application.PipelineListPage{}, err
		}
		if k.ID == "" {
			return application.PipelineListPage{}, fmt.Errorf("incomplete pipelines cursor key: %w", application.ErrInvalidCursor)
		}
		id := k.ID
		afterID = &id
	}
	items, hasMore, err := s.readStore.ListPipelinesScoped(ctx, scope, filter.Limit, afterID)
	if err != nil {
		return application.PipelineListPage{}, err
	}
	var nextCursor *string
	if hasMore && len(items) > 0 {
		last := items[len(items)-1]
		tok, err := s.cursors.Sign(binding, application.CursorKey{ID: last.PipelineID.String()})
		if err != nil {
			return application.PipelineListPage{}, err
		}
		nextCursor = &tok
	}
	return application.PipelineListPage{Items: items, NextCursor: nextCursor}, nil
}

// ListPublications returns one authorization-scoped keyset page of publications.
func (s *Service) ListPublications(ctx context.Context, principal application.Principal, filter application.PublicationListFilter) (application.PublicationListPage, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.PublicationListPage{}, err
	}
	if err := filter.Validate(); err != nil {
		return application.PublicationListPage{}, err
	}
	scope, err := s.authz.ResolveJobQueryScope(ctx, principal)
	if err != nil {
		return application.PublicationListPage{}, err
	}
	binding := application.CursorBinding{
		Endpoint:     application.CursorEndpointPublications,
		Principal:    principal.Key(),
		ScopeDigest:  scope.CanonicalDigest(),
		FilterDigest: filter.Digest(),
		SortOrder:    sortPubsDesc,
	}
	var after *application.CursorKey
	if filter.Cursor != "" {
		k, err := s.cursors.Verify(filter.Cursor, binding)
		if err != nil {
			return application.PublicationListPage{}, err
		}
		if k.ID == "" || k.TimestampNano == 0 {
			return application.PublicationListPage{}, fmt.Errorf("incomplete publications cursor key: %w", application.ErrInvalidCursor)
		}
		after = &k
	}
	items, hasMore, err := s.readStore.ListPublicationsScoped(ctx, scope, filter, after)
	if err != nil {
		return application.PublicationListPage{}, err
	}
	var nextCursor *string
	if hasMore && len(items) > 0 {
		last := items[len(items)-1]
		tok, err := s.cursors.Sign(binding, application.CursorKey{
			TimestampNano: last.CreatedAt.UTC().UnixNano(),
			ID:            last.EventID.String(),
		})
		if err != nil {
			return application.PublicationListPage{}, err
		}
		nextCursor = &tok
	}
	return application.PublicationListPage{Items: items, NextCursor: nextCursor}, nil
}

// GetPublication resolves event_id to its actual owning job before applying resource authorization.
func (s *Service) GetPublication(ctx context.Context, principal application.Principal, eventID domain.EventID) (application.PublicationView, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.PublicationView{}, err
	}
	if err := eventID.Validate(); err != nil {
		return application.PublicationView{}, fmt.Errorf("event id: %w", application.ErrInvalidInput)
	}
	view, ownership, err := s.readStore.GetPublicationWithOwner(ctx, eventID)
	if err != nil {
		return application.PublicationView{}, err
	}
	if err := s.authz.AuthorizeReadJob(ctx, principal, ownership); err != nil {
		return application.PublicationView{}, err
	}
	return view, nil
}

// GetOverview returns a single consistent READ ONLY REPEATABLE READ overview snapshot scoped by operator grants.
func (s *Service) GetOverview(ctx context.Context, principal application.Principal, query application.OverviewQuery) (application.OverviewSnapshot, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.OverviewSnapshot{}, err
	}
	if err := query.Validate(); err != nil {
		return application.OverviewSnapshot{}, err
	}
	scope, err := s.authz.AuthorizeOverview(ctx, principal)
	if err != nil {
		return application.OverviewSnapshot{}, err
	}
	snap, err := s.readStore.GetOverviewSnapshot(ctx, scope, query.Window)
	if err != nil {
		return application.OverviewSnapshot{}, err
	}
	if snap.Capacity != nil {
		snap.Capacity.MaxActiveJobs = s.maxActiveJobs
		snap.Capacity.MaxLogicalBytes = s.maxLogicalBytes
	}
	return snap, nil
}

// GetRuntimeStatus enforces explicit global ops:runtime:read authorization and returns safe cached diagnostics.
func (s *Service) GetRuntimeStatus(ctx context.Context, principal application.Principal) (application.RuntimeStatusSnapshot, error) {
	if err := checkCtxAndPrincipal(ctx, principal); err != nil {
		return application.RuntimeStatusSnapshot{}, err
	}
	if err := s.authz.AuthorizeRuntimeDiagnostics(ctx, principal); err != nil {
		return application.RuntimeStatusSnapshot{}, err
	}
	if s.runtimeStatus == nil {
		return application.RuntimeStatusSnapshot{}, fmt.Errorf("runtime status provider unavailable: %w", application.ErrDependencyUnavailable)
	}
	return s.runtimeStatus.RuntimeStatusSnapshot(ctx), nil
}

// RetryProcessing executes audited, expected-generation-fenced T9 processing retry
// with exact ambiguous-commit reconciliation by atomic audit_id (Decision U).
func (s *Service) RetryProcessing(ctx context.Context, actor application.Principal, jobID domain.JobID, cmd application.RetryCommand) (application.RetryOutcome, error) {
	if err := checkCtxAndPrincipal(ctx, actor); err != nil {
		return application.RetryOutcome{}, err
	}
	if err := jobID.Validate(); err != nil {
		return application.RetryOutcome{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if err := cmd.Validate(); err != nil {
		return application.RetryOutcome{}, err
	}

	snap, ownership, err := s.jobs.GetJobWithOwner(ctx, jobID)
	if err != nil {
		return application.RetryOutcome{}, err
	}
	if err := s.authz.AuthorizeRetryProcessing(ctx, actor, ownership); err != nil {
		return application.RetryOutcome{}, err
	}
	revSnap, err := s.pipelines.GetRevision(ctx, snap.Pipeline, snap.Revision)
	if err != nil {
		return application.RetryOutcome{}, err
	}
	if revSnap.MaxResultBytes > math.MaxInt64-revSnap.MaxEventValueBytes {
		return application.RetryOutcome{}, fmt.Errorf("reserved bytes overflow: %w", application.ErrInvalidConfig)
	}
	auditID, err := application.NewAuditID()
	if err != nil {
		return application.RetryOutcome{}, err
	}

	req := application.ProcessingRequeueRequest{
		JobID:              jobID,
		Actor:              actor.Key(),
		Reason:             cmd.Reason,
		ExpectedGeneration: cmd.ExpectedGeneration,
		AuditID:            auditID,
		NewDeadline:        revSnap.ProcessingDeadline,
		ReservedBytes:      revSnap.MaxResultBytes + revSnap.MaxEventValueBytes,
		MaxActiveJobs:      s.maxActiveJobs,
		MaxLogicalBytes:    s.maxLogicalBytes,
	}
	updated, err := s.execStore.RequeueProcessing(ctx, req)
	if err == nil {
		s.metrics.IncRetry("processing", "operator_retry")
		s.metrics.IncJobStateTransition("processing", "operator_requeued")
		return application.RetryOutcome{
			JobID:              updated.JobID,
			Phase:              application.RetryPhaseProcessing,
			AcceptedTransition: "PROCESS_RETRYING",
			Status:             updated.Status,
			PreviousGeneration: cmd.ExpectedGeneration,
			NewGeneration:      cmd.ExpectedGeneration + 1,
			AuditID:            auditID,
			ObservedAt:         updated.UpdatedAt.UTC(),
		}, nil
	}
	if errors.Is(err, application.ErrAmbiguousCommit) {
		rec, recErr := s.readStore.ReconcileRetryAudit(ctx, auditID, jobID, nil, application.RetryPhaseProcessing, actor.Key(), cmd.ExpectedGeneration+1)
		if recErr == nil && rec.Confirmed {
			s.metrics.IncRetry("processing", "operator_retry")
			s.metrics.IncJobStateTransition("processing", "operator_requeued")
			return rec.Outcome, nil
		}
		return application.RetryOutcome{}, application.ErrAmbiguousCommit
	}
	return application.RetryOutcome{}, err
}

// RetryPublication resolves event_id to its actual owning job, authorizes CapRetryPublication,
// and executes audited expected-generation-fenced T9 publication requeue without rerunning
// processing or mutating immutable event bytes/identity (Decision U).
func (s *Service) RetryPublication(ctx context.Context, actor application.Principal, eventID domain.EventID, cmd application.RetryCommand) (application.RetryOutcome, error) {
	if err := checkCtxAndPrincipal(ctx, actor); err != nil {
		return application.RetryOutcome{}, err
	}
	if err := eventID.Validate(); err != nil {
		return application.RetryOutcome{}, fmt.Errorf("event id: %w", application.ErrInvalidInput)
	}
	if err := cmd.Validate(); err != nil {
		return application.RetryOutcome{}, err
	}

	pubView, ownership, err := s.readStore.GetPublicationWithOwner(ctx, eventID)
	if err != nil {
		return application.RetryOutcome{}, err
	}
	if err := s.authz.AuthorizeRetryPublication(ctx, actor, ownership); err != nil {
		return application.RetryOutcome{}, err
	}
	jobSnap, _, err := s.jobs.GetJobWithOwner(ctx, pubView.JobID)
	if err != nil {
		return application.RetryOutcome{}, err
	}
	revSnap, err := s.pipelines.GetRevision(ctx, jobSnap.Pipeline, jobSnap.Revision)
	if err != nil {
		return application.RetryOutcome{}, err
	}
	auditID, err := application.NewAuditID()
	if err != nil {
		return application.RetryOutcome{}, err
	}

	req := application.PublicationRequeueRequest{
		JobID:              pubView.JobID,
		EventID:            eventID,
		Actor:              actor.Key(),
		Reason:             cmd.Reason,
		ExpectedGeneration: cmd.ExpectedGeneration,
		AuditID:            auditID,
		NewDeadline:        revSnap.PublicationDeadline,
		MaxActiveJobs:      s.maxActiveJobs,
	}
	updated, err := s.pubStore.RequeuePublication(ctx, req)
	if err == nil {
		ev := eventID
		s.metrics.IncRetry("publication", "operator_retry")
		s.metrics.IncJobStateTransition("publication", "operator_requeued")
		return application.RetryOutcome{
			JobID:              updated.JobID,
			EventID:            &ev,
			Phase:              application.RetryPhasePublication,
			AcceptedTransition: "PUBLISH_RETRYING",
			Status:             updated.Status,
			PreviousGeneration: cmd.ExpectedGeneration,
			NewGeneration:      cmd.ExpectedGeneration + 1,
			AuditID:            auditID,
			ObservedAt:         updated.UpdatedAt.UTC(),
		}, nil
	}
	if errors.Is(err, application.ErrAmbiguousCommit) {
		ev := eventID
		rec, recErr := s.readStore.ReconcileRetryAudit(ctx, auditID, pubView.JobID, &ev, application.RetryPhasePublication, actor.Key(), cmd.ExpectedGeneration+1)
		if recErr == nil && rec.Confirmed {
			s.metrics.IncRetry("publication", "operator_retry")
			s.metrics.IncJobStateTransition("publication", "operator_requeued")
			return rec.Outcome, nil
		}
		return application.RetryOutcome{}, application.ErrAmbiguousCommit
	}
	return application.RetryOutcome{}, err
}

func checkCtxAndPrincipal(ctx context.Context, principal application.Principal) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := principal.Validate(); err != nil {
		return application.ErrUnauthenticated
	}
	return nil
}

// normalizeSystemTransitionReason guarantees that non-operator timeline reasons
// are strictly bounded safe operational codes rather than arbitrary DB/broker text (F02).
func normalizeSystemTransitionReason(raw string) string {
	if len(raw) == 0 || len(raw) > 96 {
		return "system_transition"
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '_' || c == '-' || c == '.' || c == ':' || c == ' '
		if !ok {
			return "system_transition"
		}
	}
	return raw
}
