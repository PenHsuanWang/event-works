package domain_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/PenHsuanWang/event-works/internal/domain"
)

func TestIdentityParsingAndValidation(t *testing.T) {
	tooLongID := strings.Repeat("a", 129)
	tooLongRev := strings.Repeat("1", 65)

	validIDs := []string{
		"demo-job-01",
		"event_01",
		"default-transform",
		"1.0.0",
		"1.0.0-rc.1+build.42",
		"urn:eventworks:demo:1",
	}
	invalidIDs := []string{
		"",
		" ",
		" demo-01",
		"demo-01 ",
		"demo 01",
		"demo/01",
		"demo\n01",
		"demo\x0001",
		string([]byte{0xff, 0xfe}),
		tooLongID,
	}

	for _, raw := range validIDs {
		if id, err := domain.ParseJobID(raw); err != nil || id.String() != raw || id.IsZero() {
			t.Fatalf("ParseJobID(%q) = (%q, %v), want valid", raw, id, err)
		}
		if id, err := domain.ParseEventID(raw); err != nil || id.String() != raw || id.IsZero() {
			t.Fatalf("ParseEventID(%q) = (%q, %v), want valid", raw, id, err)
		}
		if id, err := domain.ParsePipelineID(raw); err != nil || id.String() != raw || id.IsZero() {
			t.Fatalf("ParsePipelineID(%q) = (%q, %v), want valid", raw, id, err)
		}
		if id, err := domain.ParseProcessorID(raw); err != nil || id.String() != raw || id.IsZero() {
			t.Fatalf("ParseProcessorID(%q) = (%q, %v), want valid", raw, id, err)
		}
		if v, err := domain.ParseProcessorVersion(raw); err != nil || v.String() != raw || v.IsZero() {
			t.Fatalf("ParseProcessorVersion(%q) = (%q, %v), want valid", raw, v, err)
		}
	}

	for _, raw := range invalidIDs {
		if _, err := domain.ParseJobID(raw); !errors.Is(err, domain.ErrInvalidID) {
			t.Fatalf("ParseJobID(%q) err = %v, want ErrInvalidID", raw, err)
		}
		if _, err := domain.ParseEventID(raw); !errors.Is(err, domain.ErrInvalidID) {
			t.Fatalf("ParseEventID(%q) err = %v, want ErrInvalidID", raw, err)
		}
		if _, err := domain.ParsePipelineID(raw); !errors.Is(err, domain.ErrInvalidID) {
			t.Fatalf("ParsePipelineID(%q) err = %v, want ErrInvalidID", raw, err)
		}
		if _, err := domain.ParseProcessorID(raw); !errors.Is(err, domain.ErrInvalidID) {
			t.Fatalf("ParseProcessorID(%q) err = %v, want ErrInvalidID", raw, err)
		}
		if _, err := domain.ParseProcessorVersion(raw); !errors.Is(err, domain.ErrInvalidVersion) {
			t.Fatalf("ParseProcessorVersion(%q) err = %v, want ErrInvalidVersion", raw, err)
		}
	}

	if _, err := domain.ParsePipelineRevision("1"); err != nil {
		t.Fatalf("ParsePipelineRevision(1) unexpected error: %v", err)
	}
	if _, err := domain.ParsePipelineRevision(tooLongRev); !errors.Is(err, domain.ErrInvalidRevision) {
		t.Fatalf("ParsePipelineRevision(tooLong) err = %v, want ErrInvalidRevision", err)
	}
}

func TestZeroValuesAndExactVersions(t *testing.T) {
	var zeroJob domain.JobID
	var zeroEvent domain.EventID
	var zeroPipeline domain.PipelineID
	var zeroRev domain.PipelineRevision
	var zeroProcID domain.ProcessorID
	var zeroProcVer domain.ProcessorVersion
	var zeroKey domain.ProcessorKey
	var zeroRef domain.PipelineRef

	if !zeroJob.IsZero() || zeroJob.Validate() == nil {
		t.Fatal("zero JobID must be invalid")
	}
	if !zeroEvent.IsZero() || zeroEvent.Validate() == nil {
		t.Fatal("zero EventID must be invalid")
	}
	if !zeroPipeline.IsZero() || zeroPipeline.Validate() == nil {
		t.Fatal("zero PipelineID must be invalid")
	}
	if !zeroRev.IsZero() || zeroRev.Validate() == nil {
		t.Fatal("zero PipelineRevision must be invalid")
	}
	if !zeroProcID.IsZero() || zeroProcID.Validate() == nil {
		t.Fatal("zero ProcessorID must be invalid")
	}
	if !zeroProcVer.IsZero() || zeroProcVer.Validate() == nil {
		t.Fatal("zero ProcessorVersion must be invalid")
	}
	if !zeroKey.IsZero() || zeroKey.Validate() == nil {
		t.Fatal("zero ProcessorKey must be invalid")
	}
	if !zeroRef.IsZero() || zeroRef.Validate() == nil {
		t.Fatal("zero PipelineRef must be invalid")
	}

	v1, err := domain.ParseProcessorVersion("1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	v2, err := domain.ParseProcessorVersion("1.0")
	if err != nil {
		t.Fatal(err)
	}
	v3, err := domain.ParseProcessorVersion("v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if v1 == v2 || v1 == v3 || v2 == v3 {
		t.Fatalf("exact processor versions must remain distinct: %q, %q, %q", v1, v2, v3)
	}

	procID, _ := domain.ParseProcessorID("transform")
	k1, err := domain.NewProcessorKey(procID, v1)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := domain.NewProcessorKey(procID, v2)
	if err != nil {
		t.Fatal(err)
	}
	if k1 == k2 {
		t.Fatalf("ProcessorKeys with distinct exact versions must not be equal: %v == %v", k1, k2)
	}

	pipeID, _ := domain.ParsePipelineID("default-transform")
	pipeRev, _ := domain.ParsePipelineRevision("1")
	ref, err := domain.NewPipelineRef(pipeID, pipeRev, k1)
	if err != nil {
		t.Fatalf("NewPipelineRef unexpected error: %v", err)
	}
	if ref.ID() != pipeID || ref.Revision() != pipeRev || ref.Processor() != k1 {
		t.Fatalf("PipelineRef accessors mismatch: %+v", ref)
	}
	if _, err := domain.NewPipelineRef("", pipeRev, k1); !errors.Is(err, domain.ErrInvalidReference) {
		t.Fatalf("invalid PipelineRef err = %v, want ErrInvalidReference", err)
	}
}

func TestJobStatesAndProcessedMilestone(t *testing.T) {
	states := domain.AllJobStates()
	if len(states) != 8 {
		t.Fatalf("AllJobStates() len = %d, want 8", len(states))
	}
	states[0] = "MUTATED"
	if domain.AllJobStates()[0] != domain.JobStateAccepted {
		t.Fatal("AllJobStates returned aliased slice")
	}

	if _, err := domain.ParseJobState(string(domain.MilestoneProcessed)); !errors.Is(err, domain.ErrInvalidState) {
		t.Fatalf("PROCESSED must not be accepted as a JobState, got err=%v", err)
	}
	if _, err := domain.ParseJobState(""); !errors.Is(err, domain.ErrInvalidState) {
		t.Fatalf("empty JobState must fail with ErrInvalidState, got %v", err)
	}
	if _, err := domain.ParseJobState("CANCELLED"); !errors.Is(err, domain.ErrInvalidState) {
		t.Fatalf("CANCELLED must fail with ErrInvalidState, got %v", err)
	}

	for _, s := range domain.AllJobStates() {
		parsed, err := domain.ParseJobState(string(s))
		if err != nil || parsed != s {
			t.Fatalf("ParseJobState(%q) = (%q, %v)", s, parsed, err)
		}
		if s == domain.JobStateCompleted && !s.IsTerminal() {
			t.Fatal("COMPLETED must be terminal")
		}
		if s != domain.JobStateCompleted && s.IsTerminal() {
			t.Fatalf("%q must not be terminal", s)
		}
	}
}

func TestJobTransitionMatrix(t *testing.T) {
	type transitionCase struct {
		name   string
		from   domain.JobState
		to     domain.JobState
		reason domain.JobTransitionReason
		guard  domain.JobTransitionGuard
	}

	allowed := []transitionCase{
		{
			name: "accepted_claim",
			from: domain.JobStateAccepted, to: domain.JobStateProcessing,
			reason: domain.JobTransitionClaim,
			guard:  domain.JobTransitionGuard{HasValidClaim: true, HasRemainingBudget: true},
		},
		{
			name: "accepted_deadline_exhausted",
			from: domain.JobStateAccepted, to: domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingDeadlineExhausted,
			guard:  domain.JobTransitionGuard{DeadlineExhausted: true},
		},
		{
			name: "accepted_budget_exhausted",
			from: domain.JobStateAccepted, to: domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingBudgetExhausted,
			guard:  domain.JobTransitionGuard{BudgetExhausted: true},
		},
		{
			name: "processing_recover_expired_claim",
			from: domain.JobStateProcessing, to: domain.JobStateProcessing,
			reason: domain.JobTransitionRecoverExpiredClaim,
			guard:  domain.JobTransitionGuard{ClaimExpired: true, HasValidClaim: true, HasRemainingBudget: true},
		},
		{
			name: "processing_transient_failure",
			from: domain.JobStateProcessing, to: domain.JobStateProcessRetrying,
			reason: domain.JobTransitionProcessingTransientFailure,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, HasRemainingBudget: true},
		},
		{
			name: "processing_active_owner_permanent_failure",
			from: domain.JobStateProcessing, to: domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, PermanentFailure: true},
		},
		{
			name: "processing_active_owner_budget_exhausted",
			from: domain.JobStateProcessing, to: domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, BudgetExhausted: true},
		},
		{
			name: "processing_expired_claim_budget_exhausted",
			from: domain.JobStateProcessing, to: domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{ClaimExpired: true, BudgetExhausted: true},
		},
		{
			name: "processing_expired_claim_deadline_exhausted",
			from: domain.JobStateProcessing, to: domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{ClaimExpired: true, DeadlineExhausted: true},
		},
		{
			name: "processing_result_and_outbox_committed",
			from: domain.JobStateProcessing, to: domain.JobStatePublishPending,
			reason: domain.JobTransitionResultAndOutboxCommitted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, ResultAndOutboxCommitted: true},
		},
		{
			name: "process_retrying_claim",
			from: domain.JobStateProcessRetrying, to: domain.JobStateProcessing,
			reason: domain.JobTransitionClaim,
			guard:  domain.JobTransitionGuard{HasValidClaim: true, HasRemainingBudget: true},
		},
		{
			name: "process_retrying_deadline_exhausted",
			from: domain.JobStateProcessRetrying, to: domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingDeadlineExhausted,
			guard:  domain.JobTransitionGuard{DeadlineExhausted: true},
		},
		{
			name: "process_retrying_budget_exhausted",
			from: domain.JobStateProcessRetrying, to: domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingBudgetExhausted,
			guard:  domain.JobTransitionGuard{BudgetExhausted: true},
		},
		{
			name: "processing_failed_authorized_requeue",
			from: domain.JobStateProcessingFailed, to: domain.JobStateProcessRetrying,
			reason: domain.JobTransitionAuthorizedProcessingRequeue,
			guard:  domain.JobTransitionGuard{AuthorizedRequeue: true, HasNoResultOrOutbox: true},
		},
		{
			name: "publish_pending_transient",
			from: domain.JobStatePublishPending, to: domain.JobStatePublishRetrying,
			reason: domain.JobTransitionPublishTransientOrAmbiguous,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, HasRemainingBudget: true},
		},
		{
			name: "publish_pending_active_permanent",
			from: domain.JobStatePublishPending, to: domain.JobStatePublishFailed,
			reason: domain.JobTransitionPublishPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, PermanentFailure: true},
		},
		{
			name: "publish_pending_preclaim_deadline_exhausted",
			from: domain.JobStatePublishPending, to: domain.JobStatePublishFailed,
			reason: domain.JobTransitionPublishPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{DeadlineExhausted: true},
		},
		{
			name: "publish_pending_preclaim_budget_exhausted",
			from: domain.JobStatePublishPending, to: domain.JobStatePublishFailed,
			reason: domain.JobTransitionPublishPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{BudgetExhausted: true},
		},
		{
			name: "publish_pending_completed",
			from: domain.JobStatePublishPending, to: domain.JobStateCompleted,
			reason: domain.JobTransitionPublishReceiptCommitted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, ReceiptCommitted: true},
		},
		{
			name: "publish_retrying_transient",
			from: domain.JobStatePublishRetrying, to: domain.JobStatePublishRetrying,
			reason: domain.JobTransitionPublishTransientOrAmbiguous,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, HasRemainingBudget: true},
		},
		{
			name: "publish_retrying_recover_expired_claim",
			from: domain.JobStatePublishRetrying, to: domain.JobStatePublishRetrying,
			reason: domain.JobTransitionPublishRecoverExpiredClaim,
			guard:  domain.JobTransitionGuard{ClaimExpired: true, HasValidClaim: true, HasRemainingBudget: true},
		},
		{
			name: "publish_retrying_expired_budget_exhausted",
			from: domain.JobStatePublishRetrying, to: domain.JobStatePublishFailed,
			reason: domain.JobTransitionPublishPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{ClaimExpired: true, BudgetExhausted: true},
		},
		{
			name: "publish_retrying_completed",
			from: domain.JobStatePublishRetrying, to: domain.JobStateCompleted,
			reason: domain.JobTransitionPublishReceiptCommitted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, ReceiptCommitted: true},
		},
		{
			name: "publish_failed_authorized_requeue",
			from: domain.JobStatePublishFailed, to: domain.JobStatePublishRetrying,
			reason: domain.JobTransitionAuthorizedPublishRequeue,
			guard:  domain.JobTransitionGuard{AuthorizedRequeue: true, HasImmutableOutbox: true},
		},
	}

	allowedPairs := make(map[[2]domain.JobState]bool)
	for _, tc := range allowed {
		allowedPairs[[2]domain.JobState{tc.from, tc.to}] = true
		if err := domain.ValidateJobTransition(tc.from, tc.to, tc.reason, tc.guard); err != nil {
			t.Fatalf("allowed transition %s (%s -> %s) failed: %v", tc.name, tc.from, tc.to, err)
		}
		if err := domain.ValidateJobTransition(tc.from, tc.to, tc.reason, domain.JobTransitionGuard{}); !errors.Is(err, domain.ErrInvalidGuard) {
			t.Fatalf("empty guard for %s (%s -> %s) err = %v, want ErrInvalidGuard", tc.name, tc.from, tc.to, err)
		}
	}

	allReasons := []domain.JobTransitionReason{
		domain.JobTransitionClaim,
		domain.JobTransitionRecoverExpiredClaim,
		domain.JobTransitionProcessingTransientFailure,
		domain.JobTransitionProcessingPermanentOrExhausted,
		domain.JobTransitionProcessingDeadlineExhausted,
		domain.JobTransitionProcessingBudgetExhausted,
		domain.JobTransitionAuthorizedProcessingRequeue,
		domain.JobTransitionResultAndOutboxCommitted,
		domain.JobTransitionPublishTransientOrAmbiguous,
		domain.JobTransitionPublishRecoverExpiredClaim,
		domain.JobTransitionPublishPermanentOrExhausted,
		domain.JobTransitionAuthorizedPublishRequeue,
		domain.JobTransitionPublishReceiptCommitted,
		domain.JobTransitionReason("unknown_reason"),
	}
	consistentFullGuard := domain.JobTransitionGuard{
		HasValidClaim:            true,
		HasCurrentFence:          true,
		LeaseActive:              true,
		HasRemainingBudget:       true,
		ResultAndOutboxCommitted: true,
		ReceiptCommitted:         true,
		AuthorizedRequeue:        true,
		HasImmutableOutbox:       true,
	}

	for _, from := range domain.AllJobStates() {
		for _, to := range domain.AllJobStates() {
			if allowedPairs[[2]domain.JobState{from, to}] {
				continue
			}
			for _, reason := range allReasons {
				err := domain.ValidateJobTransition(from, to, reason, consistentFullGuard)
				if err == nil {
					t.Fatalf("forbidden transition %s -> %s (%s) unexpectedly succeeded", from, to, reason)
				}
				if from == domain.JobStateCompleted && !errors.Is(err, domain.ErrTerminalState) {
					t.Fatalf("transition from COMPLETED (%s -> %s) err = %v, want ErrTerminalState", from, to, err)
				}
				if from != domain.JobStateCompleted && !errors.Is(err, domain.ErrInvalidTransition) {
					t.Fatalf("forbidden transition %s -> %s (%s) err = %v, want ErrInvalidTransition", from, to, reason, err)
				}
			}
		}
	}

	if err := domain.ValidateJobTransition(domain.JobState("UNKNOWN"), domain.JobStateProcessing, domain.JobTransitionClaim, consistentFullGuard); !errors.Is(err, domain.ErrInvalidState) {
		t.Fatalf("unknown source state err = %v, want ErrInvalidState", err)
	}
	if err := domain.ValidateJobTransition(domain.JobStateAccepted, domain.JobState("PROCESSED"), domain.JobTransitionClaim, consistentFullGuard); !errors.Is(err, domain.ErrInvalidState) {
		t.Fatalf("PROCESSED target state err = %v, want ErrInvalidState", err)
	}
}

func TestJobGuardHardeningRegressionCases(t *testing.T) {
	rejected := []struct {
		name   string
		from   domain.JobState
		to     domain.JobState
		reason domain.JobTransitionReason
		guard  domain.JobTransitionGuard
	}{
		{
			name:   "expired_owner_matching_fence_result_commit",
			from:   domain.JobStateProcessing,
			to:     domain.JobStatePublishPending,
			reason: domain.JobTransitionResultAndOutboxCommitted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: false, ClaimExpired: true, ResultAndOutboxCommitted: true},
		},
		{
			name:   "matching_fence_without_active_lease_result_commit",
			from:   domain.JobStateProcessing,
			to:     domain.JobStatePublishPending,
			reason: domain.JobTransitionResultAndOutboxCommitted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: false, ResultAndOutboxCommitted: true},
		},
		{
			name:   "expired_owner_matching_fence_ack_completion",
			from:   domain.JobStatePublishPending,
			to:     domain.JobStateCompleted,
			reason: domain.JobTransitionPublishReceiptCommitted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: false, ClaimExpired: true, ReceiptCommitted: true},
		},
		{
			name:   "matching_fence_without_active_lease_ack_completion",
			from:   domain.JobStatePublishRetrying,
			to:     domain.JobStateCompleted,
			reason: domain.JobTransitionPublishReceiptCommitted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: false, ReceiptCommitted: true},
		},
		{
			name:   "expired_owner_transient_processing_failure",
			from:   domain.JobStateProcessing,
			to:     domain.JobStateProcessRetrying,
			reason: domain.JobTransitionProcessingTransientFailure,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, ClaimExpired: true, HasRemainingBudget: true},
		},
		{
			name:   "expired_claim_with_remaining_budget_must_not_terminalize_processing",
			from:   domain.JobStateProcessing,
			to:     domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{ClaimExpired: true, HasRemainingBudget: true},
		},
		{
			name:   "expired_claim_alone_must_not_terminalize_processing",
			from:   domain.JobStateProcessing,
			to:     domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{ClaimExpired: true},
		},
		{
			name:   "expired_claim_with_remaining_budget_must_not_terminalize_publish",
			from:   domain.JobStatePublishRetrying,
			to:     domain.JobStatePublishFailed,
			reason: domain.JobTransitionPublishPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{ClaimExpired: true, HasRemainingBudget: true},
		},
		{
			name:   "expired_claim_exhausted_budget_must_not_recover_processing",
			from:   domain.JobStateProcessing,
			to:     domain.JobStateProcessing,
			reason: domain.JobTransitionRecoverExpiredClaim,
			guard:  domain.JobTransitionGuard{ClaimExpired: true, HasValidClaim: true, BudgetExhausted: true},
		},
		{
			name:   "expired_claim_exhausted_deadline_must_not_recover_processing",
			from:   domain.JobStateProcessing,
			to:     domain.JobStateProcessing,
			reason: domain.JobTransitionRecoverExpiredClaim,
			guard:  domain.JobTransitionGuard{ClaimExpired: true, HasValidClaim: true, HasRemainingBudget: true, DeadlineExhausted: true},
		},
		{
			name:   "contradictory_lease_active_and_claim_expired",
			from:   domain.JobStateProcessing,
			to:     domain.JobStatePublishPending,
			reason: domain.JobTransitionResultAndOutboxCommitted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, ClaimExpired: true, ResultAndOutboxCommitted: true},
		},
		{
			name:   "contradictory_remaining_and_exhausted_budget",
			from:   domain.JobStateAccepted,
			to:     domain.JobStateProcessing,
			reason: domain.JobTransitionClaim,
			guard:  domain.JobTransitionGuard{HasValidClaim: true, HasRemainingBudget: true, BudgetExhausted: true},
		},
		{
			name:   "contradictory_no_outbox_and_immutable_outbox",
			from:   domain.JobStateProcessingFailed,
			to:     domain.JobStateProcessRetrying,
			reason: domain.JobTransitionAuthorizedProcessingRequeue,
			guard:  domain.JobTransitionGuard{AuthorizedRequeue: true, HasNoResultOrOutbox: true, HasImmutableOutbox: true},
		},
		{
			name:   "contradictory_result_committed_and_no_result",
			from:   domain.JobStateProcessing,
			to:     domain.JobStatePublishPending,
			reason: domain.JobTransitionResultAndOutboxCommitted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, ResultAndOutboxCommitted: true, HasNoResultOrOutbox: true},
		},
		{
			name:   "active_owner_processing_failure_without_permanent_or_exhausted_cause",
			from:   domain.JobStateProcessing,
			to:     domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingPermanentOrExhausted,
			guard:  domain.JobTransitionGuard{HasCurrentFence: true, LeaseActive: true, HasRemainingBudget: true},
		},
		{
			name:   "preclaim_budget_exhaustion_with_active_lease_rejected",
			from:   domain.JobStateProcessRetrying,
			to:     domain.JobStateProcessingFailed,
			reason: domain.JobTransitionProcessingBudgetExhausted,
			guard:  domain.JobTransitionGuard{BudgetExhausted: true, LeaseActive: true},
		},
		{
			name:   "processing_requeue_missing_no_result_guard",
			from:   domain.JobStateProcessingFailed,
			to:     domain.JobStateProcessRetrying,
			reason: domain.JobTransitionAuthorizedProcessingRequeue,
			guard:  domain.JobTransitionGuard{AuthorizedRequeue: true},
		},
		{
			name:   "publish_requeue_missing_immutable_outbox_guard",
			from:   domain.JobStatePublishFailed,
			to:     domain.JobStatePublishRetrying,
			reason: domain.JobTransitionAuthorizedPublishRequeue,
			guard:  domain.JobTransitionGuard{AuthorizedRequeue: true},
		},
	}

	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			if err := domain.ValidateJobTransition(tc.from, tc.to, tc.reason, tc.guard); !errors.Is(err, domain.ErrInvalidGuard) {
				t.Fatalf("%s: err = %v, want ErrInvalidGuard", tc.name, err)
			}
		})
	}
}

func TestJobLifecycleNonMutationAndMilestones(t *testing.T) {
	jobID, _ := domain.ParseJobID("demo-job-01")
	pipeID, _ := domain.ParsePipelineID("default-transform")
	pipeRev, _ := domain.ParsePipelineRevision("1")
	procID, _ := domain.ParseProcessorID("transform")
	procVer, _ := domain.ParseProcessorVersion("1.0.0")
	key, _ := domain.NewProcessorKey(procID, procVer)
	ref, _ := domain.NewPipelineRef(pipeID, pipeRev, key)

	job, err := domain.NewJobLifecycle(jobID, ref)
	if err != nil {
		t.Fatalf("NewJobLifecycle unexpected error: %v", err)
	}
	if job.State() != domain.JobStateAccepted {
		t.Fatalf("initial state = %s, want ACCEPTED", job.State())
	}

	// Direct completion from ACCEPTED must fail and not mutate state.
	err = job.Transition(domain.JobStateCompleted, domain.JobTransitionPublishReceiptCommitted, domain.JobTransitionGuard{
		HasCurrentFence:  true,
		LeaseActive:      true,
		ReceiptCommitted: true,
	})
	if !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("direct completion err = %v, want ErrInvalidTransition", err)
	}
	var te *domain.TransitionError
	if !errors.As(err, &te) || te.Entity != "job" {
		t.Fatalf("expected *TransitionError, got %T (%v)", err, err)
	}
	if job.State() != domain.JobStateAccepted {
		t.Fatalf("failed transition mutated state to %s", job.State())
	}

	// Claim and attempt result commit with expired lease -> must fail and not mutate state or milestones.
	if err := job.Transition(domain.JobStateProcessing, domain.JobTransitionClaim, domain.JobTransitionGuard{
		HasValidClaim:      true,
		HasRemainingBudget: true,
	}); err != nil {
		t.Fatalf("claim failed: %v", err)
	}
	if err := job.Transition(domain.JobStatePublishPending, domain.JobTransitionResultAndOutboxCommitted, domain.JobTransitionGuard{
		HasCurrentFence:          true,
		ClaimExpired:             true,
		ResultAndOutboxCommitted: true,
	}); !errors.Is(err, domain.ErrInvalidGuard) {
		t.Fatalf("expired owner result commit err = %v, want ErrInvalidGuard", err)
	}
	if job.State() != domain.JobStateProcessing || len(job.Milestones()) != 0 {
		t.Fatalf("rejected commit mutated job: state=%s milestones=%v", job.State(), job.Milestones())
	}

	// Valid active owner commits result+outbox -> PUBLISH_PENDING + PROCESSED milestone.
	if err := job.Transition(domain.JobStatePublishPending, domain.JobTransitionResultAndOutboxCommitted, domain.JobTransitionGuard{
		HasCurrentFence:          true,
		LeaseActive:              true,
		ResultAndOutboxCommitted: true,
	}); err != nil {
		t.Fatalf("commit result/outbox failed: %v", err)
	}

	milestones := job.Milestones()
	if len(milestones) != 1 || milestones[0] != domain.MilestoneProcessed {
		t.Fatalf("milestones = %v, want [PROCESSED]", milestones)
	}
	milestones[0] = "TAMPERED"
	if job.Milestones()[0] != domain.MilestoneProcessed {
		t.Fatal("Milestones returned aliased slice")
	}

	// Publish retry must never transition back to PROCESSING.
	if err := job.Transition(domain.JobStateProcessing, domain.JobTransitionClaim, domain.JobTransitionGuard{
		HasValidClaim:      true,
		HasRemainingBudget: true,
	}); !errors.Is(err, domain.ErrInvalidTransition) {
		t.Fatalf("publish->processing err = %v, want ErrInvalidTransition", err)
	}
	if job.State() != domain.JobStatePublishPending {
		t.Fatalf("state mutated after invalid publish->processing: %s", job.State())
	}

	// Valid active owner commits ACK receipt -> COMPLETED.
	if err := job.Transition(domain.JobStateCompleted, domain.JobTransitionPublishReceiptCommitted, domain.JobTransitionGuard{
		HasCurrentFence:  true,
		LeaseActive:      true,
		ReceiptCommitted: true,
	}); err != nil {
		t.Fatalf("completion failed: %v", err)
	}

	// COMPLETED cannot transition to anything.
	if err := job.Transition(domain.JobStatePublishRetrying, domain.JobTransitionAuthorizedPublishRequeue, domain.JobTransitionGuard{
		AuthorizedRequeue:  true,
		HasImmutableOutbox: true,
	}); !errors.Is(err, domain.ErrTerminalState) {
		t.Fatalf("transition out of COMPLETED err = %v, want ErrTerminalState", err)
	}
	if job.State() != domain.JobStateCompleted {
		t.Fatalf("COMPLETED mutated to %s", job.State())
	}
}

func TestPublicationTransitionMatrixAndGuardHardening(t *testing.T) {
	if len(domain.AllPublicationStates()) != 5 {
		t.Fatalf("AllPublicationStates len = %d, want 5", len(domain.AllPublicationStates()))
	}
	if _, err := domain.ParsePublicationState("COMPLETED"); !errors.Is(err, domain.ErrInvalidState) {
		t.Fatalf("job state COMPLETED must not parse as PublicationState, got %v", err)
	}

	type pubCase struct {
		name   string
		from   domain.PublicationState
		to     domain.PublicationState
		reason domain.PublicationTransitionReason
		guard  domain.PublicationTransitionGuard
	}

	allowed := []pubCase{
		{
			name: "pending_claim",
			from: domain.PublicationStatePending, to: domain.PublicationStateSending,
			reason: domain.PubTransitionClaim,
			guard:  domain.PublicationTransitionGuard{HasValidClaim: true, HasRemainingBudget: true},
		},
		{
			name: "pending_deadline_exhausted",
			from: domain.PublicationStatePending, to: domain.PublicationStateFailed,
			reason: domain.PubTransitionPermanentOrExhausted,
			guard:  domain.PublicationTransitionGuard{DeadlineExhausted: true},
		},
		{
			name: "pending_budget_exhausted",
			from: domain.PublicationStatePending, to: domain.PublicationStateFailed,
			reason: domain.PubTransitionPermanentOrExhausted,
			guard:  domain.PublicationTransitionGuard{BudgetExhausted: true},
		},
		{
			name: "sending_recover_expired_claim",
			from: domain.PublicationStateSending, to: domain.PublicationStateSending,
			reason: domain.PubTransitionRecoverExpiredClaim,
			guard:  domain.PublicationTransitionGuard{ClaimExpired: true, HasValidClaim: true, HasRemainingBudget: true},
		},
		{
			name: "sending_transient_or_ambiguous",
			from: domain.PublicationStateSending, to: domain.PublicationStateRetrying,
			reason: domain.PubTransitionTransientOrAmbiguous,
			guard:  domain.PublicationTransitionGuard{HasCurrentFence: true, LeaseActive: true, HasRemainingBudget: true},
		},
		{
			name: "sending_active_permanent",
			from: domain.PublicationStateSending, to: domain.PublicationStateFailed,
			reason: domain.PubTransitionPermanentOrExhausted,
			guard:  domain.PublicationTransitionGuard{HasCurrentFence: true, LeaseActive: true, PermanentFailure: true},
		},
		{
			name: "sending_expired_budget_exhausted",
			from: domain.PublicationStateSending, to: domain.PublicationStateFailed,
			reason: domain.PubTransitionPermanentOrExhausted,
			guard:  domain.PublicationTransitionGuard{ClaimExpired: true, BudgetExhausted: true},
		},
		{
			name: "sending_expired_deadline_exhausted",
			from: domain.PublicationStateSending, to: domain.PublicationStateFailed,
			reason: domain.PubTransitionPermanentOrExhausted,
			guard:  domain.PublicationTransitionGuard{ClaimExpired: true, DeadlineExhausted: true},
		},
		{
			name: "sending_acked",
			from: domain.PublicationStateSending, to: domain.PublicationStateAcked,
			reason: domain.PubTransitionAckedWithReceipt,
			guard:  domain.PublicationTransitionGuard{HasCurrentFence: true, LeaseActive: true, ReceiptCommitted: true},
		},
		{
			name: "retrying_claim",
			from: domain.PublicationStateRetrying, to: domain.PublicationStateSending,
			reason: domain.PubTransitionClaim,
			guard:  domain.PublicationTransitionGuard{HasValidClaim: true, HasRemainingBudget: true},
		},
		{
			name: "retrying_deadline_exhausted",
			from: domain.PublicationStateRetrying, to: domain.PublicationStateFailed,
			reason: domain.PubTransitionPermanentOrExhausted,
			guard:  domain.PublicationTransitionGuard{DeadlineExhausted: true},
		},
		{
			name: "retrying_budget_exhausted",
			from: domain.PublicationStateRetrying, to: domain.PublicationStateFailed,
			reason: domain.PubTransitionPermanentOrExhausted,
			guard:  domain.PublicationTransitionGuard{BudgetExhausted: true},
		},
		{
			name: "failed_authorized_requeue",
			from: domain.PublicationStateFailed, to: domain.PublicationStateRetrying,
			reason: domain.PubTransitionAuthorizedRequeue,
			guard:  domain.PublicationTransitionGuard{AuthorizedRequeue: true},
		},
	}

	allowedPairs := make(map[[2]domain.PublicationState]bool)
	for _, tc := range allowed {
		allowedPairs[[2]domain.PublicationState{tc.from, tc.to}] = true
		if err := domain.ValidatePublicationTransition(tc.from, tc.to, tc.reason, tc.guard); err != nil {
			t.Fatalf("allowed pub transition %s (%s -> %s) failed: %v", tc.name, tc.from, tc.to, err)
		}
		if err := domain.ValidatePublicationTransition(tc.from, tc.to, tc.reason, domain.PublicationTransitionGuard{}); !errors.Is(err, domain.ErrInvalidGuard) {
			t.Fatalf("empty guard for %s (%s -> %s) err = %v, want ErrInvalidGuard", tc.name, tc.from, tc.to, err)
		}
	}

	allReasons := []domain.PublicationTransitionReason{
		domain.PubTransitionClaim,
		domain.PubTransitionRecoverExpiredClaim,
		domain.PubTransitionTransientOrAmbiguous,
		domain.PubTransitionPermanentOrExhausted,
		domain.PubTransitionAuthorizedRequeue,
		domain.PubTransitionAckedWithReceipt,
		domain.PublicationTransitionReason("unknown_reason"),
	}
	consistentFullGuard := domain.PublicationTransitionGuard{
		HasValidClaim:      true,
		HasCurrentFence:    true,
		LeaseActive:        true,
		HasRemainingBudget: true,
		ReceiptCommitted:   true,
		AuthorizedRequeue:  true,
	}

	// Exhaustive 5x5 publication state matrix check for all forbidden pairs across all reasons.
	for _, from := range domain.AllPublicationStates() {
		for _, to := range domain.AllPublicationStates() {
			if allowedPairs[[2]domain.PublicationState{from, to}] {
				continue
			}
			for _, reason := range allReasons {
				err := domain.ValidatePublicationTransition(from, to, reason, consistentFullGuard)
				if err == nil {
					t.Fatalf("forbidden pub transition %s -> %s (%s) unexpectedly succeeded", from, to, reason)
				}
				if from == domain.PublicationStateAcked && !errors.Is(err, domain.ErrTerminalState) {
					t.Fatalf("transition from ACKED (%s -> %s) err = %v, want ErrTerminalState", from, to, err)
				}
				if from != domain.PublicationStateAcked && !errors.Is(err, domain.ErrInvalidTransition) {
					t.Fatalf("forbidden pub transition %s -> %s (%s) err = %v, want ErrInvalidTransition", from, to, reason, err)
				}
			}
		}
	}

	// Publication guard hardening negative cases (F02-A, F02-B, F02-C).
	rejectedGuards := []pubCase{
		{
			name: "expired_owner_matching_fence_ack",
			from: domain.PublicationStateSending, to: domain.PublicationStateAcked,
			reason: domain.PubTransitionAckedWithReceipt,
			guard:  domain.PublicationTransitionGuard{HasCurrentFence: true, ClaimExpired: true, ReceiptCommitted: true},
		},
		{
			name: "matching_fence_without_active_lease_ack",
			from: domain.PublicationStateSending, to: domain.PublicationStateAcked,
			reason: domain.PubTransitionAckedWithReceipt,
			guard:  domain.PublicationTransitionGuard{HasCurrentFence: true, LeaseActive: false, ReceiptCommitted: true},
		},
		{
			name: "expired_claim_with_remaining_budget_must_not_fail_sending",
			from: domain.PublicationStateSending, to: domain.PublicationStateFailed,
			reason: domain.PubTransitionPermanentOrExhausted,
			guard:  domain.PublicationTransitionGuard{ClaimExpired: true, HasRemainingBudget: true},
		},
		{
			name: "expired_claim_alone_must_not_fail_sending",
			from: domain.PublicationStateSending, to: domain.PublicationStateFailed,
			reason: domain.PubTransitionPermanentOrExhausted,
			guard:  domain.PublicationTransitionGuard{ClaimExpired: true},
		},
		{
			name: "expired_claim_exhausted_budget_must_not_recover_sending",
			from: domain.PublicationStateSending, to: domain.PublicationStateSending,
			reason: domain.PubTransitionRecoverExpiredClaim,
			guard:  domain.PublicationTransitionGuard{ClaimExpired: true, HasValidClaim: true, BudgetExhausted: true},
		},
		{
			name: "contradictory_lease_active_and_claim_expired",
			from: domain.PublicationStateSending, to: domain.PublicationStateAcked,
			reason: domain.PubTransitionAckedWithReceipt,
			guard:  domain.PublicationTransitionGuard{HasCurrentFence: true, LeaseActive: true, ClaimExpired: true, ReceiptCommitted: true},
		},
		{
			name: "contradictory_remaining_and_exhausted_budget",
			from: domain.PublicationStatePending, to: domain.PublicationStateSending,
			reason: domain.PubTransitionClaim,
			guard:  domain.PublicationTransitionGuard{HasValidClaim: true, HasRemainingBudget: true, BudgetExhausted: true},
		},
	}
	for _, tc := range rejectedGuards {
		t.Run(tc.name, func(t *testing.T) {
			if err := domain.ValidatePublicationTransition(tc.from, tc.to, tc.reason, tc.guard); !errors.Is(err, domain.ErrInvalidGuard) {
				t.Fatalf("%s: err = %v, want ErrInvalidGuard", tc.name, err)
			}
		})
	}

	// End-to-end PublicationLifecycle non-mutation and ACKED terminal behavior.
	eventID, _ := domain.ParseEventID("demo-event-01")
	jobID, _ := domain.ParseJobID("demo-job-01")
	pub, err := domain.NewPublicationLifecycle(eventID, jobID)
	if err != nil {
		t.Fatalf("NewPublicationLifecycle unexpected error: %v", err)
	}
	if err := pub.Transition(domain.PublicationStateAcked, domain.PubTransitionAckedWithReceipt, domain.PublicationTransitionGuard{
		HasCurrentFence:  true,
		LeaseActive:      true,
		ReceiptCommitted: true,
	}); !errors.Is(err, domain.ErrInvalidTransition) || pub.State() != domain.PublicationStatePending {
		t.Fatalf("PENDING->ACKED err=%v state=%s", err, pub.State())
	}

	steps := []struct {
		to     domain.PublicationState
		reason domain.PublicationTransitionReason
		guard  domain.PublicationTransitionGuard
	}{
		{domain.PublicationStateSending, domain.PubTransitionClaim, domain.PublicationTransitionGuard{HasValidClaim: true, HasRemainingBudget: true}},
		{domain.PublicationStateSending, domain.PubTransitionRecoverExpiredClaim, domain.PublicationTransitionGuard{ClaimExpired: true, HasValidClaim: true, HasRemainingBudget: true}},
		{domain.PublicationStateRetrying, domain.PubTransitionTransientOrAmbiguous, domain.PublicationTransitionGuard{HasCurrentFence: true, LeaseActive: true, HasRemainingBudget: true}},
		{domain.PublicationStateSending, domain.PubTransitionClaim, domain.PublicationTransitionGuard{HasValidClaim: true, HasRemainingBudget: true}},
		{domain.PublicationStateFailed, domain.PubTransitionPermanentOrExhausted, domain.PublicationTransitionGuard{HasCurrentFence: true, LeaseActive: true, PermanentFailure: true}},
		{domain.PublicationStateRetrying, domain.PubTransitionAuthorizedRequeue, domain.PublicationTransitionGuard{AuthorizedRequeue: true}},
		{domain.PublicationStateSending, domain.PubTransitionClaim, domain.PublicationTransitionGuard{HasValidClaim: true, HasRemainingBudget: true}},
		{domain.PublicationStateAcked, domain.PubTransitionAckedWithReceipt, domain.PublicationTransitionGuard{HasCurrentFence: true, LeaseActive: true, ReceiptCommitted: true}},
	}
	for _, step := range steps {
		if err := pub.Transition(step.to, step.reason, step.guard); err != nil {
			t.Fatalf("pub transition to %s (%s) failed: %v", step.to, step.reason, err)
		}
	}
	if !pub.State().IsTerminal() {
		t.Fatal("ACKED must be terminal")
	}
	if err := pub.Transition(domain.PublicationStateRetrying, domain.PubTransitionAuthorizedRequeue, domain.PublicationTransitionGuard{
		AuthorizedRequeue: true,
	}); !errors.Is(err, domain.ErrTerminalState) || pub.State() != domain.PublicationStateAcked {
		t.Fatalf("transition out of ACKED err=%v state=%s", err, pub.State())
	}
}
