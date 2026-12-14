package publication

import (
	"context"
	"fmt"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

// RequeueService enforces verified operator authorization (CapRetryPublication)
// against stored job ownership before delegating T9 publication requeue.
type RequeueService struct {
	authorizer    application.Authorizer
	jobs          application.JobRecordStore
	pipelines     application.PipelineStore
	publications  application.PublicationStore
	maxActiveJobs int64
}

// NewRequeueService validates dependencies and constructs an immutable operator
// publication requeue service.
func NewRequeueService(
	authorizer application.Authorizer,
	jobs application.JobRecordStore,
	pipelines application.PipelineStore,
	publications application.PublicationStore,
	maxActiveJobs int64,
) (*RequeueService, error) {
	if authorizer == nil || jobs == nil || pipelines == nil || publications == nil {
		return nil, fmt.Errorf("publication RequeueService requires non-nil dependencies: %w", application.ErrInvalidConfig)
	}
	if maxActiveJobs < 1 {
		return nil, fmt.Errorf("maxActiveJobs must be >= 1: %w", application.ErrInvalidConfig)
	}
	return &RequeueService{
		authorizer:    authorizer,
		jobs:          jobs,
		pipelines:     pipelines,
		publications:  publications,
		maxActiveJobs: maxActiveJobs,
	}, nil
}

// RequeuePublication authorizes the operator against the job's stored ownership
// and requeues an eligible PUBLISH_FAILED job + FAILED immutable outbox record
// into a new publication generation without rerunning processing or mutating
// event bytes/identity.
func (r *RequeueService) RequeuePublication(
	ctx context.Context,
	actor application.Principal,
	jobID domain.JobID,
	reason string,
) (application.JobSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return application.JobSnapshot{}, err
	}
	if err := actor.Validate(); err != nil {
		return application.JobSnapshot{}, application.ErrUnauthenticated
	}
	if err := jobID.Validate(); err != nil {
		return application.JobSnapshot{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	snap, ownership, err := r.jobs.GetJobWithOwner(ctx, jobID)
	if err != nil {
		return application.JobSnapshot{}, err
	}
	if err := r.authorizer.AuthorizeRetryPublication(ctx, actor, ownership); err != nil {
		return application.JobSnapshot{}, err
	}
	revSnap, err := r.pipelines.GetRevision(ctx, snap.Pipeline, snap.Revision)
	if err != nil {
		return application.JobSnapshot{}, err
	}
	return r.publications.RequeuePublication(ctx, application.PublicationRequeueRequest{
		JobID:         jobID,
		Actor:         actor.Key(),
		Reason:        reason,
		NewDeadline:   revSnap.PublicationDeadline,
		MaxActiveJobs: r.maxActiveJobs,
	})
}
