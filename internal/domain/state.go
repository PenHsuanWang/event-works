package domain

import (
	"fmt"
	"slices"
)

// JobState represents one of the eight canonical aggregate job states.
// PROCESSED is intentionally not a JobState; it is recorded as a TimelineMilestone.
type JobState string

const (
	JobStateAccepted         JobState = "ACCEPTED"
	JobStateProcessing       JobState = "PROCESSING"
	JobStateProcessRetrying  JobState = "PROCESS_RETRYING"
	JobStateProcessingFailed JobState = "PROCESSING_FAILED"
	JobStatePublishPending   JobState = "PUBLISH_PENDING"
	JobStatePublishRetrying  JobState = "PUBLISH_RETRYING"
	JobStatePublishFailed    JobState = "PUBLISH_FAILED"
	JobStateCompleted        JobState = "COMPLETED"
)

var allJobStates = []JobState{
	JobStateAccepted,
	JobStateProcessing,
	JobStateProcessRetrying,
	JobStateProcessingFailed,
	JobStatePublishPending,
	JobStatePublishRetrying,
	JobStatePublishFailed,
	JobStateCompleted,
}

// AllJobStates returns a defensive copy of the eight canonical job states.
func AllJobStates() []JobState {
	return slices.Clone(allJobStates)
}

// ParseJobState validates and returns a canonical JobState.
func ParseJobState(raw string) (JobState, error) {
	s := JobState(raw)
	if !s.IsValid() {
		return "", fmt.Errorf("job state %q: %w", raw, ErrInvalidState)
	}
	return s, nil
}

// IsValid reports whether s is one of the eight canonical job states.
func (s JobState) IsValid() bool {
	return slices.Contains(allJobStates, s)
}

// IsTerminal reports whether s is a terminal job state (COMPLETED only).
func (s JobState) IsTerminal() bool {
	return s == JobStateCompleted
}

// String returns the canonical state string.
func (s JobState) String() string { return string(s) }

// TimelineMilestone represents a non-state lifecycle milestone recorded in job history.
type TimelineMilestone string

const (
	// MilestoneProcessed marks the atomic result/outbox commit boundary.
	// It is a timeline milestone, not a separate durable JobState.
	MilestoneProcessed TimelineMilestone = "PROCESSED"
)

// JobTransitionReason identifies the semantic cause of a job state transition.
type JobTransitionReason string

const (
	JobTransitionClaim                          JobTransitionReason = "claim"
	JobTransitionRecoverExpiredClaim            JobTransitionReason = "recover_expired_claim"
	JobTransitionProcessingTransientFailure     JobTransitionReason = "processing_transient_failure"
	JobTransitionProcessingPermanentOrExhausted JobTransitionReason = "processing_permanent_or_exhausted"
	JobTransitionProcessingDeadlineExhausted    JobTransitionReason = "processing_deadline_exhausted"
	JobTransitionAuthorizedProcessingRequeue    JobTransitionReason = "authorized_processing_requeue"
	JobTransitionResultAndOutboxCommitted       JobTransitionReason = "result_and_outbox_committed"
	JobTransitionPublishTransientOrAmbiguous    JobTransitionReason = "publish_transient_or_ambiguous"
	JobTransitionPublishRecoverExpiredClaim     JobTransitionReason = "publish_recover_expired_claim"
	JobTransitionPublishPermanentOrExhausted    JobTransitionReason = "publish_permanent_or_exhausted"
	JobTransitionAuthorizedPublishRequeue       JobTransitionReason = "authorized_publish_requeue"
	JobTransitionPublishReceiptCommitted        JobTransitionReason = "publish_receipt_committed"
)

// JobTransitionGuard carries pure semantic preconditions for a job transition.
// Infrastructure enforcement (SQL leases, fences, clocks, broker ACKs) is
// implemented by outbound adapters in later work packages.
type JobTransitionGuard struct {
	HasValidClaim            bool
	HasCurrentFence          bool
	HasRemainingBudget       bool
	DeadlineExhausted        bool
	ClaimExpired             bool
	ResultAndOutboxCommitted bool
	ReceiptCommitted         bool
	AuthorizedRequeue        bool
	HasNoResultOrOutbox      bool
	HasImmutableOutbox       bool
}

// ValidateJobTransition checks whether transitioning a job from `from` to `to`
// for `reason` satisfies the canonical state machine and semantic guards.
func ValidateJobTransition(from, to JobState, reason JobTransitionReason, guard JobTransitionGuard) error {
	if !from.IsValid() {
		return &TransitionError{
			Entity: "job",
			From:   string(from),
			To:     string(to),
			Reason: string(reason),
			Detail: "unknown source state",
			Err:    ErrInvalidState,
		}
	}
	if !to.IsValid() {
		return &TransitionError{
			Entity: "job",
			From:   string(from),
			To:     string(to),
			Reason: string(reason),
			Detail: "unknown target state",
			Err:    ErrInvalidState,
		}
	}
	if from.IsTerminal() {
		return &TransitionError{
			Entity: "job",
			From:   string(from),
			To:     string(to),
			Reason: string(reason),
			Detail: "COMPLETED is terminal",
			Err:    ErrTerminalState,
		}
	}

	switch reason {
	case JobTransitionClaim:
		if (from != JobStateAccepted && from != JobStateProcessRetrying) || to != JobStateProcessing {
			return invalidJobTransition(from, to, reason, "claim requires ACCEPTED or PROCESS_RETRYING -> PROCESSING")
		}
		if !guard.HasValidClaim || !guard.HasRemainingBudget || guard.DeadlineExhausted {
			return invalidJobGuard(from, to, reason, "claim requires valid claim, remaining budget, and unexpired deadline")
		}
		return nil

	case JobTransitionRecoverExpiredClaim:
		if from != JobStateProcessing || to != JobStateProcessing {
			return invalidJobTransition(from, to, reason, "expired processing claim recovery requires PROCESSING -> PROCESSING")
		}
		if !guard.ClaimExpired || !guard.HasValidClaim || !guard.HasRemainingBudget || guard.DeadlineExhausted {
			return invalidJobGuard(from, to, reason, "recovery requires expired claim, valid new claim, remaining budget, and unexpired deadline")
		}
		return nil

	case JobTransitionProcessingTransientFailure:
		if from != JobStateProcessing || to != JobStateProcessRetrying {
			return invalidJobTransition(from, to, reason, "transient processing failure requires PROCESSING -> PROCESS_RETRYING")
		}
		if !guard.HasCurrentFence || !guard.HasRemainingBudget || guard.DeadlineExhausted {
			return invalidJobGuard(from, to, reason, "transient processing failure requires current fence, remaining budget, and unexpired deadline")
		}
		return nil

	case JobTransitionProcessingPermanentOrExhausted:
		if from != JobStateProcessing || to != JobStateProcessingFailed {
			return invalidJobTransition(from, to, reason, "permanent/exhausted processing failure requires PROCESSING -> PROCESSING_FAILED")
		}
		if !guard.HasCurrentFence && !guard.ClaimExpired {
			return invalidJobGuard(from, to, reason, "permanent/exhausted processing failure requires current fence or expired claim recovery")
		}
		return nil

	case JobTransitionProcessingDeadlineExhausted:
		if (from != JobStateAccepted && from != JobStateProcessRetrying) || to != JobStateProcessingFailed {
			return invalidJobTransition(from, to, reason, "pre-claim deadline exhaustion requires ACCEPTED or PROCESS_RETRYING -> PROCESSING_FAILED")
		}
		if !guard.DeadlineExhausted {
			return invalidJobGuard(from, to, reason, "pre-claim deadline exhaustion requires DeadlineExhausted")
		}
		return nil

	case JobTransitionAuthorizedProcessingRequeue:
		if from != JobStateProcessingFailed || to != JobStateProcessRetrying {
			return invalidJobTransition(from, to, reason, "processing requeue requires PROCESSING_FAILED -> PROCESS_RETRYING")
		}
		if !guard.AuthorizedRequeue || !guard.HasNoResultOrOutbox {
			return invalidJobGuard(from, to, reason, "processing requeue requires authorization and absence of committed result/outbox")
		}
		return nil

	case JobTransitionResultAndOutboxCommitted:
		if from != JobStateProcessing || to != JobStatePublishPending {
			return invalidJobTransition(from, to, reason, "result/outbox commit requires PROCESSING -> PUBLISH_PENDING")
		}
		if !guard.HasCurrentFence || !guard.ResultAndOutboxCommitted {
			return invalidJobGuard(from, to, reason, "result/outbox commit requires current fence and atomic result+outbox commit")
		}
		return nil

	case JobTransitionPublishTransientOrAmbiguous:
		if (from != JobStatePublishPending && from != JobStatePublishRetrying) || to != JobStatePublishRetrying {
			return invalidJobTransition(from, to, reason, "transient/ambiguous publish failure requires PUBLISH_PENDING or PUBLISH_RETRYING -> PUBLISH_RETRYING")
		}
		if !guard.HasCurrentFence || !guard.HasRemainingBudget || guard.DeadlineExhausted {
			return invalidJobGuard(from, to, reason, "transient/ambiguous publish failure requires current fence, remaining budget, and unexpired deadline")
		}
		return nil

	case JobTransitionPublishRecoverExpiredClaim:
		if from != JobStatePublishRetrying || to != JobStatePublishRetrying {
			return invalidJobTransition(from, to, reason, "expired publish claim recovery requires PUBLISH_RETRYING -> PUBLISH_RETRYING")
		}
		if !guard.ClaimExpired || !guard.HasValidClaim || !guard.HasRemainingBudget || guard.DeadlineExhausted {
			return invalidJobGuard(from, to, reason, "publish claim recovery requires expired claim, valid new claim, remaining budget, and unexpired deadline")
		}
		return nil

	case JobTransitionPublishPermanentOrExhausted:
		if (from != JobStatePublishPending && from != JobStatePublishRetrying) || to != JobStatePublishFailed {
			return invalidJobTransition(from, to, reason, "permanent/exhausted publish failure requires PUBLISH_PENDING or PUBLISH_RETRYING -> PUBLISH_FAILED")
		}
		if !guard.HasCurrentFence && !guard.DeadlineExhausted && !guard.ClaimExpired {
			return invalidJobGuard(from, to, reason, "permanent/exhausted publish failure requires current fence, expired claim, or deadline exhaustion")
		}
		return nil

	case JobTransitionAuthorizedPublishRequeue:
		if from != JobStatePublishFailed || to != JobStatePublishRetrying {
			return invalidJobTransition(from, to, reason, "publish requeue requires PUBLISH_FAILED -> PUBLISH_RETRYING")
		}
		if !guard.AuthorizedRequeue || !guard.HasImmutableOutbox {
			return invalidJobGuard(from, to, reason, "publish requeue requires authorization and existing immutable outbox event")
		}
		return nil

	case JobTransitionPublishReceiptCommitted:
		if (from != JobStatePublishPending && from != JobStatePublishRetrying) || to != JobStateCompleted {
			return invalidJobTransition(from, to, reason, "completion requires PUBLISH_PENDING or PUBLISH_RETRYING -> COMPLETED")
		}
		if !guard.HasCurrentFence || !guard.ReceiptCommitted {
			return invalidJobGuard(from, to, reason, "completion requires current fence and stored broker ACK receipt")
		}
		return nil

	default:
		return invalidJobTransition(from, to, reason, "unsupported transition reason")
	}
}

func invalidJobTransition(from, to JobState, reason JobTransitionReason, detail string) error {
	return &TransitionError{
		Entity: "job",
		From:   string(from),
		To:     string(to),
		Reason: string(reason),
		Detail: detail,
		Err:    ErrInvalidTransition,
	}
}

func invalidJobGuard(from, to JobState, reason JobTransitionReason, detail string) error {
	return &TransitionError{
		Entity: "job",
		From:   string(from),
		To:     string(to),
		Reason: string(reason),
		Detail: detail,
		Err:    ErrInvalidGuard,
	}
}

// JobLifecycle models the pure aggregate state and timeline milestones of a job.
// State can only change through Transition; there is no unrestricted state setter.
type JobLifecycle struct {
	jobID      JobID
	pipeline   PipelineRef
	state      JobState
	milestones []TimelineMilestone
}

// NewJobLifecycle constructs a new job aggregate starting in ACCEPTED.
func NewJobLifecycle(jobID JobID, pipeline PipelineRef) (JobLifecycle, error) {
	if err := jobID.Validate(); err != nil {
		return JobLifecycle{}, err
	}
	if err := pipeline.Validate(); err != nil {
		return JobLifecycle{}, err
	}
	return JobLifecycle{
		jobID:    jobID,
		pipeline: pipeline,
		state:    JobStateAccepted,
	}, nil
}

// JobID returns the immutable job identifier.
func (j JobLifecycle) JobID() JobID { return j.jobID }

// Pipeline returns the immutable pinned pipeline reference.
func (j JobLifecycle) Pipeline() PipelineRef { return j.pipeline }

// State returns the current canonical job state.
func (j JobLifecycle) State() JobState { return j.state }

// Milestones returns a defensive copy of recorded timeline milestones.
func (j JobLifecycle) Milestones() []TimelineMilestone {
	return slices.Clone(j.milestones)
}

// Transition validates and applies a guarded state transition.
// If validation fails, the aggregate is not mutated.
func (j *JobLifecycle) Transition(to JobState, reason JobTransitionReason, guard JobTransitionGuard) error {
	if j == nil {
		return fmt.Errorf("nil job lifecycle: %w", ErrInvalidState)
	}
	if err := ValidateJobTransition(j.state, to, reason, guard); err != nil {
		return err
	}
	j.state = to
	if reason == JobTransitionResultAndOutboxCommitted {
		j.milestones = append(j.milestones, MilestoneProcessed)
	}
	return nil
}

// PublicationState represents the separate five-state lifecycle of an outbox publication record.
type PublicationState string

const (
	PublicationStatePending  PublicationState = "PENDING"
	PublicationStateSending  PublicationState = "SENDING"
	PublicationStateRetrying PublicationState = "RETRYING"
	PublicationStateFailed   PublicationState = "FAILED"
	PublicationStateAcked    PublicationState = "ACKED"
)

var allPublicationStates = []PublicationState{
	PublicationStatePending,
	PublicationStateSending,
	PublicationStateRetrying,
	PublicationStateFailed,
	PublicationStateAcked,
}

// AllPublicationStates returns a defensive copy of the five canonical publication states.
func AllPublicationStates() []PublicationState {
	return slices.Clone(allPublicationStates)
}

// ParsePublicationState validates and returns a canonical PublicationState.
func ParsePublicationState(raw string) (PublicationState, error) {
	s := PublicationState(raw)
	if !s.IsValid() {
		return "", fmt.Errorf("publication state %q: %w", raw, ErrInvalidState)
	}
	return s, nil
}

// IsValid reports whether s is one of the five canonical publication states.
func (s PublicationState) IsValid() bool {
	return slices.Contains(allPublicationStates, s)
}

// IsTerminal reports whether s is terminal (ACKED only).
func (s PublicationState) IsTerminal() bool {
	return s == PublicationStateAcked
}

// String returns the canonical publication state string.
func (s PublicationState) String() string { return string(s) }

// PublicationTransitionReason identifies the semantic cause of a publication transition.
type PublicationTransitionReason string

const (
	PubTransitionClaim                PublicationTransitionReason = "claim"
	PubTransitionRecoverExpiredClaim  PublicationTransitionReason = "recover_expired_claim"
	PubTransitionTransientOrAmbiguous PublicationTransitionReason = "transient_or_ambiguous"
	PubTransitionPermanentOrExhausted PublicationTransitionReason = "permanent_or_exhausted"
	PubTransitionAuthorizedRequeue    PublicationTransitionReason = "authorized_requeue"
	PubTransitionAckedWithReceipt     PublicationTransitionReason = "acked_with_receipt"
)

// PublicationTransitionGuard carries pure semantic preconditions for a publication transition.
type PublicationTransitionGuard struct {
	HasValidClaim      bool
	HasCurrentFence    bool
	HasRemainingBudget bool
	DeadlineExhausted  bool
	ClaimExpired       bool
	ReceiptCommitted   bool
	AuthorizedRequeue  bool
}

// ValidatePublicationTransition checks whether transitioning a publication record
// from `from` to `to` for `reason` satisfies the canonical publication lifecycle.
func ValidatePublicationTransition(from, to PublicationState, reason PublicationTransitionReason, guard PublicationTransitionGuard) error {
	if !from.IsValid() {
		return &TransitionError{
			Entity: "publication",
			From:   string(from),
			To:     string(to),
			Reason: string(reason),
			Detail: "unknown source state",
			Err:    ErrInvalidState,
		}
	}
	if !to.IsValid() {
		return &TransitionError{
			Entity: "publication",
			From:   string(from),
			To:     string(to),
			Reason: string(reason),
			Detail: "unknown target state",
			Err:    ErrInvalidState,
		}
	}
	if from.IsTerminal() {
		return &TransitionError{
			Entity: "publication",
			From:   string(from),
			To:     string(to),
			Reason: string(reason),
			Detail: "ACKED is terminal",
			Err:    ErrTerminalState,
		}
	}

	switch reason {
	case PubTransitionClaim:
		if (from != PublicationStatePending && from != PublicationStateRetrying) || to != PublicationStateSending {
			return invalidPubTransition(from, to, reason, "claim requires PENDING or RETRYING -> SENDING")
		}
		if !guard.HasValidClaim || !guard.HasRemainingBudget || guard.DeadlineExhausted {
			return invalidPubGuard(from, to, reason, "claim requires valid claim, remaining budget, and unexpired deadline")
		}
		return nil

	case PubTransitionRecoverExpiredClaim:
		if from != PublicationStateSending || to != PublicationStateSending {
			return invalidPubTransition(from, to, reason, "expired claim recovery requires SENDING -> SENDING")
		}
		if !guard.ClaimExpired || !guard.HasValidClaim || !guard.HasRemainingBudget || guard.DeadlineExhausted {
			return invalidPubGuard(from, to, reason, "recovery requires expired claim, valid new claim, remaining budget, and unexpired deadline")
		}
		return nil

	case PubTransitionTransientOrAmbiguous:
		if from != PublicationStateSending || to != PublicationStateRetrying {
			return invalidPubTransition(from, to, reason, "transient/ambiguous failure requires SENDING -> RETRYING")
		}
		if !guard.HasCurrentFence || !guard.HasRemainingBudget || guard.DeadlineExhausted {
			return invalidPubGuard(from, to, reason, "transient/ambiguous failure requires current fence, remaining budget, and unexpired deadline")
		}
		return nil

	case PubTransitionPermanentOrExhausted:
		if (from != PublicationStatePending && from != PublicationStateSending && from != PublicationStateRetrying) || to != PublicationStateFailed {
			return invalidPubTransition(from, to, reason, "permanent/exhausted failure requires PENDING, SENDING, or RETRYING -> FAILED")
		}
		if from == PublicationStateSending {
			if !guard.HasCurrentFence && !guard.ClaimExpired && !guard.DeadlineExhausted {
				return invalidPubGuard(from, to, reason, "SENDING -> FAILED requires current fence, expired claim, or deadline exhaustion")
			}
		} else if !guard.DeadlineExhausted {
			return invalidPubGuard(from, to, reason, "pre-claim publication failure requires DeadlineExhausted")
		}
		return nil

	case PubTransitionAuthorizedRequeue:
		if from != PublicationStateFailed || to != PublicationStateRetrying {
			return invalidPubTransition(from, to, reason, "requeue requires FAILED -> RETRYING")
		}
		if !guard.AuthorizedRequeue {
			return invalidPubGuard(from, to, reason, "requeue requires AuthorizedRequeue")
		}
		return nil

	case PubTransitionAckedWithReceipt:
		if from != PublicationStateSending || to != PublicationStateAcked {
			return invalidPubTransition(from, to, reason, "ACK requires SENDING -> ACKED")
		}
		if !guard.HasCurrentFence || !guard.ReceiptCommitted {
			return invalidPubGuard(from, to, reason, "ACK requires current fence and stored broker receipt")
		}
		return nil

	default:
		return invalidPubTransition(from, to, reason, "unsupported transition reason")
	}
}

func invalidPubTransition(from, to PublicationState, reason PublicationTransitionReason, detail string) error {
	return &TransitionError{
		Entity: "publication",
		From:   string(from),
		To:     string(to),
		Reason: string(reason),
		Detail: detail,
		Err:    ErrInvalidTransition,
	}
}

func invalidPubGuard(from, to PublicationState, reason PublicationTransitionReason, detail string) error {
	return &TransitionError{
		Entity: "publication",
		From:   string(from),
		To:     string(to),
		Reason: string(reason),
		Detail: detail,
		Err:    ErrInvalidGuard,
	}
}

// PublicationLifecycle models the pure aggregate state of an immutable outbox publication.
// State can only change through Transition; there is no unrestricted state setter.
type PublicationLifecycle struct {
	eventID EventID
	jobID   JobID
	state   PublicationState
}

// NewPublicationLifecycle constructs a publication lifecycle starting in PENDING.
func NewPublicationLifecycle(eventID EventID, jobID JobID) (PublicationLifecycle, error) {
	if err := eventID.Validate(); err != nil {
		return PublicationLifecycle{}, err
	}
	if err := jobID.Validate(); err != nil {
		return PublicationLifecycle{}, err
	}
	return PublicationLifecycle{
		eventID: eventID,
		jobID:   jobID,
		state:   PublicationStatePending,
	}, nil
}

// EventID returns the stable event identifier.
func (p PublicationLifecycle) EventID() EventID { return p.eventID }

// JobID returns the owning job identifier.
func (p PublicationLifecycle) JobID() JobID { return p.jobID }

// State returns the current canonical publication state.
func (p PublicationLifecycle) State() PublicationState { return p.state }

// Transition validates and applies a guarded publication state transition.
// If validation fails, the aggregate is not mutated.
func (p *PublicationLifecycle) Transition(to PublicationState, reason PublicationTransitionReason, guard PublicationTransitionGuard) error {
	if p == nil {
		return fmt.Errorf("nil publication lifecycle: %w", ErrInvalidState)
	}
	if err := ValidatePublicationTransition(p.state, to, reason, guard); err != nil {
		return err
	}
	p.state = to
	return nil
}
