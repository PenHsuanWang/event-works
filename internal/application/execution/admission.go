// Package execution implements the infrastructure-independent durable job
// admission service (T1), authorized job query/requeue services (T9), canonical
// immutable event construction (T4), and bounded processing worker pool (T2/T3/T4/T5).
//
// It depends strictly on internal/domain, internal/application base ports, and
// pure Go standard-library packages (never pgx, SQL, HTTP, Kafka, or concrete adapters).
package execution

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

// AdmissionLimits configures logical capacity ceilings and retry hints for T1.
type AdmissionLimits struct {
	MaxActiveJobs   int64
	MaxLogicalBytes int64
	RetryAfterHint  time.Duration
}

// Validate verifies AdmissionLimits are positive and bounded.
func (l AdmissionLimits) Validate() error {
	if l.MaxActiveJobs < 1 {
		return fmt.Errorf("MaxActiveJobs must be >= 1: %w", application.ErrInvalidConfig)
	}
	if l.MaxLogicalBytes < 1 {
		return fmt.Errorf("MaxLogicalBytes must be >= 1: %w", application.ErrInvalidConfig)
	}
	return nil
}

// AdmissionService implements application.AdmissionPort backed by a durable
// store, enforcing replay-before-current-schema, current authorization on every
// replay, replay-only prohibition against creation, pinned revision validation,
// and ambiguous-commit reconciliation.
type AdmissionService struct {
	authorizer    application.Authorizer
	pipelines     application.PipelineStore
	store         application.DurableAdmissionStore
	schemas       application.SchemaCompiler
	limits        AdmissionLimits
	generateID    func() (domain.JobID, error)
	reconcileTO   time.Duration
	registry      *application.ProcessorRegistry
	allowedTopics map[string]struct{}
	configGen     int64
	configDigest  string
	metrics       application.MetricsRecorder
}

var _ application.AdmissionPort = (*AdmissionService)(nil)

// NewAdmissionService validates dependencies and constructs an immutable AdmissionService.
func NewAdmissionService(
	authorizer application.Authorizer,
	pipelines application.PipelineStore,
	store application.DurableAdmissionStore,
	schemas application.SchemaCompiler,
	limits AdmissionLimits,
) (*AdmissionService, error) {
	if authorizer == nil || pipelines == nil || store == nil || schemas == nil {
		return nil, fmt.Errorf("AdmissionService requires non-nil authorizer, pipelines, store, and schemas: %w", application.ErrInvalidConfig)
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	return &AdmissionService{
		authorizer:  authorizer,
		pipelines:   pipelines,
		store:       store,
		schemas:     schemas,
		limits:      limits,
		generateID:  generateCryptoJobID,
		reconcileTO: 2 * time.Second,
	}, nil
}

// WithIDGenerator overrides the cryptographically random job ID generator (primarily for tests).
func (s *AdmissionService) WithIDGenerator(fn func() (domain.JobID, error)) *AdmissionService {
	if fn != nil {
		s.generateID = fn
	}
	return s
}

// WithRuntimeCompatibility binds this AdmissionService instance to its compiled
// ProcessorRegistry and approved Kafka destination topic allowlist so an instance
// never admits new work for a pipeline/destination incompatible with its runtime
// configuration (F01 #10). Historical authorized replays remain unaffected.
func (s *AdmissionService) WithRuntimeCompatibility(registry *application.ProcessorRegistry, allowedTopics []string) *AdmissionService {
	s.registry = registry
	if len(allowedTopics) > 0 {
		m := make(map[string]struct{}, len(allowedTopics))
		for _, t := range allowedTopics {
			m[t] = struct{}{}
		}
		s.allowedTopics = m
	} else {
		s.allowedTopics = nil
	}
	return s
}

// WithConfigFence binds this AdmissionService instance to its approved
// configuration-set generation and canonical digest so authoritative T1 admission
// rejects new job creation if a newer generation has activated (Decision R).
// Authorized historical replays (200) and conflicts (409) remain unaffected.
func (s *AdmissionService) WithConfigFence(generation int64, digest string) *AdmissionService {
	s.configGen = generation
	s.configDigest = digest
	return s
}

// WithMetrics attaches an optional MetricsRecorder for confirmed T1 admission metrics.
func (s *AdmissionService) WithMetrics(m application.MetricsRecorder) *AdmissionService {
	s.metrics = m
	return s
}

func (s *AdmissionService) recordAccepted(pipeline string) {
	if s != nil && s.metrics != nil {
		s.metrics.IncJobAccepted(pipeline)
		s.metrics.IncJobStateTransition("admission", "accepted")
	}
}

// Admit executes the canonical durable T1 admission and idempotency contract.
func (s *AdmissionService) Admit(ctx context.Context, cmd application.AdmissionCommand) (application.AdmissionOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return application.AdmissionOutcome{}, err
	}
	if !cmd.Mode().IsValid() {
		return application.AdmissionOutcome{}, fmt.Errorf("invalid admission mode: %w", application.ErrInvalidInput)
	}

	// Step 1: Pre-lookup scoped idempotency BEFORE current schema, activation, or capacity checks.
	existing, found, err := s.store.LookupIdempotency(ctx, cmd.Scope())
	if err != nil {
		return application.AdmissionOutcome{}, s.wrapRetryAfter(err)
	}
	if found {
		return s.resolveExistingReplay(ctx, cmd, existing)
	}

	// Step 2: Replay-only callers MUST NEVER create a new job.
	if !cmd.AllowsCreate() {
		return application.AdmissionOutcome{}, application.ErrForbidden
	}

	// Step 3: Verify current submit authorization for the requested pipeline.
	if err := s.authorizer.AuthorizeSubmit(ctx, cmd.Principal(), cmd.Pipeline()); err != nil {
		return application.AdmissionOutcome{}, err
	}

	// Step 4: Resolve active pipeline revision and verify it is enabled for new work.
	snap, enabled, err := s.pipelines.GetActivePipeline(ctx, cmd.Pipeline())
	if err != nil {
		// F07: Re-check scoped idempotency if a concurrent request committed while we validated.
		if errors.Is(err, application.ErrNotFound) {
			if out, resolved, rErr := s.recheckConcurrentReplay(ctx, cmd); resolved {
				return out, rErr
			}
		}
		return application.AdmissionOutcome{}, s.wrapRetryAfter(err)
	}
	if !enabled {
		// F07: Historical/concurrent commit under same scope bypasses current pipeline activation.
		if out, resolved, rErr := s.recheckConcurrentReplay(ctx, cmd); resolved {
			return out, rErr
		}
		return application.AdmissionOutcome{}, application.ErrPipelineDisabled
	}

	// Step 4b (F01 #10): Refuse to accept new work for an active pipeline whose
	// processor or destination topic is incompatible with this instance's approved runtime config.
	if s.registry != nil {
		if _, err := s.registry.Resolve(snap.Processor); err != nil {
			if out, resolved, rErr := s.recheckConcurrentReplay(ctx, cmd); resolved {
				return out, rErr
			}
			return application.AdmissionOutcome{}, s.wrapRetryAfter(application.ErrDependencyUnavailable)
		}
	}
	if len(s.allowedTopics) > 0 {
		if _, ok := s.allowedTopics[snap.Topic]; !ok {
			if out, resolved, rErr := s.recheckConcurrentReplay(ctx, cmd); resolved {
				return out, rErr
			}
			return application.AdmissionOutcome{}, s.wrapRetryAfter(application.ErrDependencyUnavailable)
		}
	}

	// Step 5: Compile & validate payload against pinned current input schema OUTSIDE DB TX.
	validator, err := s.schemas.Compile(snap.SchemaDocuments())
	if err != nil {
		return application.AdmissionOutcome{}, err
	}
	if err := validator.ValidatePayload(ctx, snap.InputSchemaID, cmd.Payload()); err != nil {
		// F07: If a concurrent request committed this scoped key before schema evolution/check,
		// resolve as authorized replay (200) or conflict (409) per Decision E without disclosing inaccessible records.
		if out, resolved, rErr := s.recheckConcurrentReplay(ctx, cmd); resolved {
			return out, rErr
		}
		return application.AdmissionOutcome{}, err
	}

	// Step 6: Generate cryptographically random JobID (never from untrusted input).
	jobID, err := s.generateID()
	if err != nil {
		return application.AdmissionOutcome{}, fmt.Errorf("generate job id: %w", application.ErrDependencyUnavailable)
	}
	corrID := cmd.CorrelationID()
	if corrID.IsZero() {
		parsed, err := application.ParseCorrelationID(jobID.String())
		if err != nil {
			return application.AdmissionOutcome{}, err
		}
		corrID = parsed
	}

	if snap.MaxResultBytes > math.MaxInt64-snap.MaxEventValueBytes {
		return application.AdmissionOutcome{}, fmt.Errorf("reserved bytes overflow: %w", application.ErrInvalidConfig)
	}
	reservedBytes := snap.MaxResultBytes + snap.MaxEventValueBytes

	req := application.AdmitJobRequest{
		JobID:                    jobID,
		Principal:                cmd.Principal().Key(),
		Pipeline:                 snap.Pipeline,
		Revision:                 snap.Revision,
		RevisionDigest:           snap.Digest,
		ExpectedConfigGeneration: s.configGen,
		ExpectedConfigDigest:     s.configDigest,
		Scope:                    cmd.Scope(),
		Fingerprint:              cmd.Fingerprint(),
		Payload:                  cmd.Payload(),
		Metadata:                 cmd.Metadata(),
		CorrelationID:            corrID,
		TraceParent:              cmd.TraceParent(),
		MaxAttempts:              snap.MaxProcessingAttempts,
		ProcessingDeadline:       snap.ProcessingDeadline,
		ReservedBytes:            reservedBytes,
		MaxActiveJobs:            s.limits.MaxActiveJobs,
		MaxLogicalBytes:          s.limits.MaxLogicalBytes,
	}

	// Step 7: Atomic T1 persistence transaction.
	res, err := s.store.CommitAdmission(ctx, req)
	if err != nil {
		if errors.Is(err, application.ErrAmbiguousCommit) {
			return s.reconcileAmbiguousAdmission(ctx, cmd, jobID)
		}
		return application.AdmissionOutcome{}, s.wrapRetryAfter(err)
	}
	if res.Created {
		s.recordAccepted(snap.Pipeline.String())
		return application.AdmissionOutcome{
			Status: application.AdmissionStatusCreated,
			Job:    res.Record.Job,
		}, nil
	}
	// Concurrent winner resolved under same idempotency scope.
	return s.resolveExistingReplay(ctx, cmd, res.Record)
}

func (s *AdmissionService) resolveExistingReplay(
	ctx context.Context,
	cmd application.AdmissionCommand,
	rec application.IdempotencyRecord,
) (application.AdmissionOutcome, error) {
	// Authorize resource visibility BEFORE revealing record existence or fingerprint mismatch.
	if err := s.authorizer.AuthorizeReplay(ctx, cmd.Principal(), application.ResourceOwnership{
		Owner:    rec.Owner,
		Pipeline: rec.Pipeline,
	}); err != nil {
		return application.AdmissionOutcome{}, err
	}
	if rec.Fingerprint != cmd.Fingerprint() {
		return application.AdmissionOutcome{}, application.ErrIdempotencyConflict
	}
	return application.AdmissionOutcome{
		Status: application.AdmissionStatusReplayed,
		Job:    rec.Job,
	}, nil
}

func (s *AdmissionService) recheckConcurrentReplay(
	ctx context.Context,
	cmd application.AdmissionCommand,
) (application.AdmissionOutcome, bool, error) {
	rec, found, err := s.store.LookupIdempotency(ctx, cmd.Scope())
	if err != nil || !found {
		return application.AdmissionOutcome{}, false, nil
	}
	out, rErr := s.resolveExistingReplay(ctx, cmd, rec)
	return out, true, rErr
}

func (s *AdmissionService) reconcileAmbiguousAdmission(
	ctx context.Context,
	cmd application.AdmissionCommand,
	jobID domain.JobID,
) (application.AdmissionOutcome, error) {
	recCtx, cancel := context.WithTimeout(ctx, s.reconcileTO)
	defer cancel()

	res, found, err := s.store.ReconcileAdmission(recCtx, cmd.Scope(), cmd.Fingerprint(), jobID)
	if err != nil || !found {
		// Commit outcome cannot be confirmed; NEVER return 202.
		return application.AdmissionOutcome{}, s.wrapRetryAfter(application.ErrAmbiguousCommit)
	}
	// F06: Always enforce current authorization before disclosing any reconciled record.
	if err := s.authorizer.AuthorizeReplay(ctx, cmd.Principal(), application.ResourceOwnership{
		Owner:    res.Record.Owner,
		Pipeline: res.Record.Pipeline,
	}); err != nil {
		return application.AdmissionOutcome{}, err
	}
	if res.Record.Fingerprint != cmd.Fingerprint() {
		return application.AdmissionOutcome{}, application.ErrIdempotencyConflict
	}
	// F06: Preserve PR03 Created snapshot invariants! If the newly created job has already
	// advanced past ACCEPTED (e.g. claimed into PROCESSING) before reconciliation read it back,
	// NEVER fabricate an ACCEPTED snapshot or emit a malformed Created response — return
	// AdmissionStatusReplayed (HTTP 200) with the truthful current snapshot.
	if res.Created &&
		res.Record.Job.Status == domain.JobStateAccepted &&
		res.Record.Job.ProcessingAttempts == 0 &&
		res.Record.Job.PublicationAttempts == 0 &&
		res.Record.Job.FailureCode == nil {
		s.recordAccepted(res.Record.Pipeline.String())
		return application.AdmissionOutcome{
			Status: application.AdmissionStatusCreated,
			Job:    res.Record.Job,
		}, nil
	}
	return application.AdmissionOutcome{
		Status: application.AdmissionStatusReplayed,
		Job:    res.Record.Job,
	}, nil
}

func (s *AdmissionService) wrapRetryAfter(err error) error {
	if s.limits.RetryAfterHint <= 0 {
		return err
	}
	if errors.Is(err, application.ErrCapacityExceeded) ||
		errors.Is(err, application.ErrDependencyUnavailable) ||
		errors.Is(err, application.ErrAmbiguousCommit) {
		return &application.RetryAfterError{
			Err:        err,
			RetryAfter: s.limits.RetryAfterHint,
		}
	}
	return err
}

// JobQueryService implements application.JobQueryPort with server-recorded
// ownership authorization and non-disclosure policy.
type JobQueryService struct {
	authorizer application.Authorizer
	store      application.JobRecordStore
}

var _ application.JobQueryPort = (*JobQueryService)(nil)

// NewJobQueryService validates dependencies and constructs a JobQueryService.
func NewJobQueryService(authorizer application.Authorizer, store application.JobRecordStore) (*JobQueryService, error) {
	if authorizer == nil || store == nil {
		return nil, fmt.Errorf("JobQueryService requires non-nil authorizer and store: %w", application.ErrInvalidConfig)
	}
	return &JobQueryService{authorizer: authorizer, store: store}, nil
}

// GetJob returns a job's status snapshot only when authorized under current policy.
func (q *JobQueryService) GetJob(ctx context.Context, principal application.Principal, jobID domain.JobID) (application.JobSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return application.JobSnapshot{}, err
	}
	if err := principal.Validate(); err != nil {
		return application.JobSnapshot{}, application.ErrUnauthenticated
	}
	if err := jobID.Validate(); err != nil {
		return application.JobSnapshot{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	snap, ownership, err := q.store.GetJobWithOwner(ctx, jobID)
	if err != nil {
		return application.JobSnapshot{}, err
	}
	if err := q.authorizer.AuthorizeReadJob(ctx, principal, ownership); err != nil {
		return application.JobSnapshot{}, err
	}
	return snap, nil
}

// RequeueService enforces verified operator authorization (CapRetryProcessing)
// before delegating T9 processing requeue to the durable store.
type RequeueService struct {
	authorizer application.Authorizer
	jobs       application.JobRecordStore
	pipelines  application.PipelineStore
	exec       application.JobExecutionStore
	limits     AdmissionLimits
}

// NewRequeueService constructs an immutable operator processing requeue service.
func NewRequeueService(
	authorizer application.Authorizer,
	jobs application.JobRecordStore,
	pipelines application.PipelineStore,
	exec application.JobExecutionStore,
	limits AdmissionLimits,
) (*RequeueService, error) {
	if authorizer == nil || jobs == nil || pipelines == nil || exec == nil {
		return nil, fmt.Errorf("RequeueService requires non-nil dependencies: %w", application.ErrInvalidConfig)
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	return &RequeueService{
		authorizer: authorizer,
		jobs:       jobs,
		pipelines:  pipelines,
		exec:       exec,
		limits:     limits,
	}, nil
}

// RequeueProcessing authorizes the operator against the job's stored ownership
// and requeues an eligible PROCESSING_FAILED job into a new processing generation.
func (r *RequeueService) RequeueProcessing(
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
	if err := r.authorizer.AuthorizeRetryProcessing(ctx, actor, ownership); err != nil {
		return application.JobSnapshot{}, err
	}
	revSnap, err := r.pipelines.GetRevision(ctx, snap.Pipeline, snap.Revision)
	if err != nil {
		return application.JobSnapshot{}, err
	}
	if revSnap.MaxResultBytes > math.MaxInt64-revSnap.MaxEventValueBytes {
		return application.JobSnapshot{}, fmt.Errorf("reserved bytes overflow: %w", application.ErrInvalidConfig)
	}
	return r.exec.RequeueProcessing(ctx, application.ProcessingRequeueRequest{
		JobID:           jobID,
		Actor:           actor.Key(),
		Reason:          reason,
		NewDeadline:     revSnap.ProcessingDeadline,
		ReservedBytes:   revSnap.MaxResultBytes + revSnap.MaxEventValueBytes,
		MaxActiveJobs:   r.limits.MaxActiveJobs,
		MaxLogicalBytes: r.limits.MaxLogicalBytes,
	})
}

func generateCryptoJobID() (domain.JobID, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return domain.ParseJobID("job_" + hex.EncodeToString(b[:]))
}

func generateCryptoEventID() (domain.EventID, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return domain.ParseEventID("evt_" + hex.EncodeToString(b[:]))
}
