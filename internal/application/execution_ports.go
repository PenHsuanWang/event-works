package application

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/PenHsuanWang/event-works/internal/domain"
)

// IdempotencyRecord holds the persisted job snapshot and ownership metadata
// associated with a scoped idempotency key.
type IdempotencyRecord struct {
	Job         JobSnapshot
	Owner       PrincipalKey
	Pipeline    domain.PipelineID
	Fingerprint RequestFingerprint
}

// AdmitJobRequest is the validated persistence command for atomic T1 job admission.
type AdmitJobRequest struct {
	JobID                    domain.JobID
	Principal                PrincipalKey
	Pipeline                 domain.PipelineID
	Revision                 domain.PipelineRevision
	RevisionDigest           string
	ExpectedConfigGeneration int64
	ExpectedConfigDigest     string
	Scope                    IdempotencyScope
	Fingerprint              RequestFingerprint
	Payload                  json.RawMessage
	Metadata                 map[string]string
	CorrelationID            CorrelationID
	TraceParent              TraceParent
	MaxAttempts              int
	ProcessingDeadline       time.Duration
	ReservedBytes            int64
	MaxActiveJobs            int64
	MaxLogicalBytes          int64
}

// AdmitJobResult describes whether CommitAdmission created a new durable job
// or resolved a concurrent same-scope idempotency race to an existing record.
type AdmitJobResult struct {
	Created bool
	Record  IdempotencyRecord
}

// DurableAdmissionStore is the narrow persistence port consumed by the durable
// admission service (T1). Implementations must enforce atomic job, idempotency,
// history, and capacity mutation with deterministic lock ordering.
type DurableAdmissionStore interface {
	LookupIdempotency(ctx context.Context, scope IdempotencyScope) (IdempotencyRecord, bool, error)
	CommitAdmission(ctx context.Context, req AdmitJobRequest) (AdmitJobResult, error)
	ReconcileAdmission(ctx context.Context, scope IdempotencyScope, fingerprint RequestFingerprint, jobID domain.JobID) (AdmitJobResult, bool, error)
}

// JobRecordStore is the narrow persistence port for retrieving a single job
// along with its server-recorded ownership for authorization enforcement.
type JobRecordStore interface {
	GetJobWithOwner(ctx context.Context, jobID domain.JobID) (JobSnapshot, ResourceOwnership, error)
}

// JobClaim carries the leased job snapshot and DB-authoritative timestamps
// returned by T2 ClaimJobs.
type JobClaim struct {
	JobID                     domain.JobID
	Owner                     PrincipalKey
	Pipeline                  domain.PipelineID
	Revision                  domain.PipelineRevision
	Payload                   json.RawMessage
	Metadata                  map[string]string
	CorrelationID             CorrelationID
	TraceParent               TraceParent
	AttemptTotal              int
	Generation                int
	GenerationAttempt         int
	MaxAttempts               int
	LeaseOwner                string
	LeaseFence                int64
	LeaseUntil                time.Time
	ProcessingDeadline        time.Time
	DBNow                     time.Time
	RecoveredFromExpiredLease bool
}

// ResultAndOutboxCommit carries the validated processing output and canonical
// immutable event record to be persisted atomically in T4.
type ResultAndOutboxCommit struct {
	JobID                  domain.JobID
	LeaseOwner             string
	LeaseFence             int64
	Processor              domain.ProcessorKey
	ResultBytes            json.RawMessage
	OutputSchemaDigest     string
	EventID                domain.EventID
	Topic                  string
	PartitionKey           []byte
	EventValueBytes        json.RawMessage
	EventHeaders           map[string]string
	MaxPublicationAttempts int
	PublicationDeadline    time.Duration
	MaxLogicalBytes        int64
}

// ProcessingFailureCommit carries classified processing failure metadata for T5.
type ProcessingFailureCommit struct {
	JobID       domain.JobID
	LeaseOwner  string
	LeaseFence  int64
	Retryable   bool
	FailureCode string
	Backoff     time.Duration
	Reason      string
}

// ProcessingFailureResult reports the resulting job state after T5.
type ProcessingFailureResult struct {
	Terminal bool
	NewState domain.JobState
}

// ReapResult summarizes bounded expired-lease recovery and pre-claim exhaustion.
type ReapResult struct {
	RecoveredExpiredCount int
	FailedExpiredCount    int
	FailedPreClaimCount   int
}

// ProcessingRequeueRequest carries the validated operator processing requeue command for T9.
type ProcessingRequeueRequest struct {
	JobID              domain.JobID
	Actor              PrincipalKey
	Reason             string
	ExpectedGeneration int
	AuditID            AuditID
	NewDeadline        time.Duration
	ReservedBytes      int64
	MaxActiveJobs      int64
	MaxLogicalBytes    int64
}

// ResultReconcileStatus distinguishes whether an ambiguous T4 commit confirmed
// the exact attempted transaction, saw another valid attempt succeed, or remains unresolved.
type ResultReconcileStatus string

const (
	ResultReconcileConfirmedSameAttempt    ResultReconcileStatus = "CONFIRMED_SAME_ATTEMPT"
	ResultReconcileCommittedByOtherAttempt ResultReconcileStatus = "COMMITTED_BY_OTHER_ATTEMPT"
	ResultReconcileUnresolved              ResultReconcileStatus = "UNRESOLVED"
)

// ResultCommitReconciliation carries the verified outcome of reconciling an
// ambiguous T4 CommitResultAndOutbox attempt against durable rows.
type ResultCommitReconciliation struct {
	Status           ResultReconcileStatus
	CommittedEventID domain.EventID
}

// JobClaimEligibility constrains T2 ClaimJobs to exact compiled
// (ProcessorID, ProcessorVersion) keys supported by the claiming runtime (Decision R / F09).
// Production runtimes must pass a non-empty Processors slice with AllowUnscopedForTest=false;
// an empty Processors slice fails closed. AllowUnscopedForTest is an explicit test-only seam
// for direct persistence store tests.
type JobClaimEligibility struct {
	Processors           []domain.ProcessorKey
	AllowUnscopedForTest bool
}

// Validate enforces fail-closed claim eligibility semantics.
func (e JobClaimEligibility) Validate() error {
	if e.AllowUnscopedForTest {
		if len(e.Processors) > 0 {
			return fmt.Errorf("JobClaimEligibility cannot combine AllowUnscopedForTest with explicit Processors: %w", ErrInvalidConfig)
		}
		return nil
	}
	if len(e.Processors) == 0 {
		return fmt.Errorf("JobClaimEligibility requires at least one compiled processor key (empty set fails closed): %w", ErrInvalidConfig)
	}
	for i, k := range e.Processors {
		if err := k.Validate(); err != nil {
			return fmt.Errorf("JobClaimEligibility.Processors[%d]: %w", i, ErrInvalidConfig)
		}
	}
	return nil
}

// ScopedJobClaimer extends JobExecutionStore with exact-processor-scoped T2 claims (Decision R).
type ScopedJobClaimer interface {
	ClaimJobsScoped(ctx context.Context, leaseOwner string, limit int, leaseDuration time.Duration, eligibility JobClaimEligibility) ([]JobClaim, error)
}

// JobExecutionStore is the narrow persistence port consumed by bounded worker
// execution, lease renewal, reaper recovery, atomic T4 outbox commit, T5
// failure handling, and T9 authorized processing requeue.
type JobExecutionStore interface {
	ClaimJobs(ctx context.Context, leaseOwner string, limit int, leaseDuration time.Duration) ([]JobClaim, error)
	RenewLease(ctx context.Context, jobID domain.JobID, leaseOwner string, fence int64, leaseDuration time.Duration) (time.Time, error)
	CommitResultAndOutbox(ctx context.Context, commit ResultAndOutboxCommit) error
	ReconcileResultCommit(ctx context.Context, jobID domain.JobID, expectedEventID domain.EventID, expectedResultBytes json.RawMessage) (ResultCommitReconciliation, error)
	RecordProcessingFailure(ctx context.Context, fail ProcessingFailureCommit) (ProcessingFailureResult, error)
	ReapExpiredAndExhausted(ctx context.Context, limit int) (ReapResult, error)
	RequeueProcessing(ctx context.Context, req ProcessingRequeueRequest) (JobSnapshot, error)
}

// CapacitySnapshot reports the persisted singleton logical capacity counters
// and shared durable capacity integrity gate status (F09).
type CapacitySnapshot struct {
	ActiveJobs           int64
	ActualLogicalBytes   int64
	ReservedLogicalBytes int64
	IntegrityBlocked     bool
	IntegrityBlockedAt   *time.Time
	IntegrityCheckedAt   time.Time
	UpdatedAt            time.Time
}

// CapacityDriftReport compares persisted capacity counters against recomputed
// aggregates across authoritative stored BYTEA payloads, results, publications,
// and per-job accounting columns.
type CapacityDriftReport struct {
	Persisted           CapacitySnapshot
	Recomputed          CapacitySnapshot
	PerJobMismatchCount int64
	Consistent          bool
}

// CapacityStore exposes read and reconciliation checks for logical capacity accounting.
type CapacityStore interface {
	GetCapacity(ctx context.Context) (CapacitySnapshot, error)
	ReconcileCapacity(ctx context.Context) (CapacityDriftReport, error)
}
