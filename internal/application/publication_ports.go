package application

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/PenHsuanWang/event-works/internal/domain"
)

const (
	// MaxPublicationKeyBytes bounds Kafka partition key size (Decision Q).
	MaxPublicationKeyBytes = 256
	// MaxPublicationHeaderCount bounds header entries per Kafka record.
	MaxPublicationHeaderCount = 32
	// MaxPublicationHeaderBytes bounds total encoded header name+value bytes per Kafka record.
	MaxPublicationHeaderBytes = 8192
)

// PublicationRecord is the immutable, defensively copied durable event record
// handed to EventPublisher.Publish. Publishers must never regenerate, mutate,
// or reserialize ValueBytes, Key, Topic, EventID, or Headers.
type PublicationRecord struct {
	eventID      domain.EventID
	jobID        domain.JobID
	topic        string
	partitionKey []byte
	valueBytes   json.RawMessage
	headers      map[string]string
}

// NewPublicationRecord validates and constructs an immutable PublicationRecord,
// defensively copying mutable byte slices and headers.
func NewPublicationRecord(
	eventID domain.EventID,
	jobID domain.JobID,
	topic string,
	partitionKey []byte,
	valueBytes json.RawMessage,
	headers map[string]string,
) (PublicationRecord, error) {
	if err := eventID.Validate(); err != nil {
		return PublicationRecord{}, fmt.Errorf("event_id: %w", ErrInvalidInput)
	}
	if err := jobID.Validate(); err != nil {
		return PublicationRecord{}, fmt.Errorf("job_id: %w", ErrInvalidInput)
	}
	if err := validateKafkaTopicName(topic); err != nil {
		return PublicationRecord{}, err
	}
	if len(partitionKey) == 0 || len(partitionKey) > MaxPublicationKeyBytes || !utf8.Valid(partitionKey) {
		return PublicationRecord{}, fmt.Errorf("partition key must be 1..%d valid UTF-8 bytes: %w", MaxPublicationKeyBytes, ErrInvalidInput)
	}
	if len(valueBytes) < 2 || !utf8.Valid(valueBytes) {
		return PublicationRecord{}, fmt.Errorf("event value bytes invalid: %w", ErrInvalidInput)
	}
	if err := validatePublicationEnvelopeBytes(valueBytes, eventID, jobID); err != nil {
		return PublicationRecord{}, err
	}
	if err := ValidatePublicationHeaders(headers); err != nil {
		return PublicationRecord{}, err
	}
	return PublicationRecord{
		eventID:      eventID,
		jobID:        jobID,
		topic:        topic,
		partitionKey: bytes.Clone(partitionKey),
		valueBytes:   json.RawMessage(bytes.Clone(valueBytes)),
		headers:      maps.Clone(headers),
	}, nil
}

// validatePublicationEnvelopeBytes verifies that persisted immutable event value
// bytes form a strict RFC 8259 UTF-8 JSON object whose root "event_id" and
// "job_id" string members correspond exactly to the record's immutable identities,
// without reserializing or mutating the raw bytes (F05).
func validatePublicationEnvelopeBytes(raw []byte, wantEventID domain.EventID, wantJobID domain.JobID) error {
	if err := ValidateJSONObject(context.Background(), raw); err != nil {
		return fmt.Errorf("event value bytes invalid json object: %w", ErrInvalidInput)
	}
	var root map[string]json.RawMessage
	if err := json.Unmarshal(raw, &root); err != nil {
		return fmt.Errorf("decode event envelope: %w", ErrInvalidInput)
	}
	evRaw, hasEv := root["event_id"]
	if !hasEv {
		return fmt.Errorf("event envelope missing event_id: %w", ErrInvalidInput)
	}
	var gotEv string
	if err := json.Unmarshal(evRaw, &gotEv); err != nil || gotEv != wantEventID.String() {
		return fmt.Errorf("event envelope event_id mismatch: %w", ErrInvalidInput)
	}
	jobRaw, hasJob := root["job_id"]
	if !hasJob {
		return fmt.Errorf("event envelope missing job_id: %w", ErrInvalidInput)
	}
	var gotJob string
	if err := json.Unmarshal(jobRaw, &gotJob); err != nil || gotJob != wantJobID.String() {
		return fmt.Errorf("event envelope job_id mismatch: %w", ErrInvalidInput)
	}
	return nil
}

// ValidatePublicationHeaders enforces count, UTF-8 validity, total encoded byte
// ceiling, and prohibition of credential-bearing header names.
func ValidatePublicationHeaders(headers map[string]string) error {
	if len(headers) > MaxPublicationHeaderCount {
		return fmt.Errorf("publication headers count %d exceeds limit %d: %w", len(headers), MaxPublicationHeaderCount, ErrInvalidInput)
	}
	totalBytes := 0
	for k, v := range headers {
		if len(k) == 0 || len(k) > 128 || strings.TrimSpace(k) != k || !utf8.ValidString(k) {
			return fmt.Errorf("invalid publication header key %q: %w", k, ErrInvalidInput)
		}
		if !utf8.ValidString(v) || len(v) > 2048 {
			return fmt.Errorf("invalid publication header value for %q: %w", k, ErrInvalidInput)
		}
		lower := strings.ToLower(k)
		for _, forbidden := range []string{"authorization", "cookie", "password", "secret", "token", "dsn", "api-key", "apikey"} {
			if strings.Contains(lower, forbidden) {
				return fmt.Errorf("forbidden sensitive publication header %q: %w", k, ErrInvalidInput)
			}
		}
		totalBytes += len(k) + len(v)
		if totalBytes > MaxPublicationHeaderBytes {
			return fmt.Errorf("publication headers total bytes exceed limit %d: %w", MaxPublicationHeaderBytes, ErrInvalidInput)
		}
	}
	return nil
}

func (r PublicationRecord) EventID() domain.EventID { return r.eventID }
func (r PublicationRecord) JobID() domain.JobID     { return r.jobID }
func (r PublicationRecord) Topic() string           { return r.topic }
func (r PublicationRecord) PartitionKey() []byte    { return bytes.Clone(r.partitionKey) }
func (r PublicationRecord) ValueBytes() json.RawMessage {
	return json.RawMessage(bytes.Clone(r.valueBytes))
}
func (r PublicationRecord) Headers() map[string]string { return maps.Clone(r.headers) }

// PublishReceipt carries broker-confirmed acknowledgement metadata returned
// exclusively after synchronous broker ACK (never local buffer enqueue).
type PublishReceipt struct {
	Topic     string
	Partition int32
	Offset    int64
	AckedAt   time.Time
}

// Validate enforces valid topic, non-negative partition/offset, and non-zero UTC timestamp.
func (r PublishReceipt) Validate() error {
	if err := validateKafkaTopicName(r.Topic); err != nil {
		return err
	}
	if r.Partition < 0 {
		return fmt.Errorf("receipt partition %d must be >= 0: %w", r.Partition, ErrInvalidInput)
	}
	if r.Offset < 0 {
		return fmt.Errorf("receipt offset %d must be >= 0: %w", r.Offset, ErrInvalidInput)
	}
	if r.AckedAt.IsZero() {
		return fmt.Errorf("receipt acked_at must not be zero: %w", ErrInvalidInput)
	}
	return nil
}

// PublishFailureClass classifies broker/transport publication failures without
// leaking concrete Kafka SDK types into application packages.
type PublishFailureClass string

const (
	// PublishFailureTransient indicates a retryable transient broker/network/buffer fault.
	PublishFailureTransient PublishFailureClass = "TRANSIENT"
	// PublishFailureAmbiguous indicates the broker outcome is unknown (e.g. timeout/cancel);
	// safe to retry the exact immutable event within budget (duplicates possible).
	PublishFailureAmbiguous PublishFailureClass = "AMBIGUOUS"
	// PublishFailurePermanent indicates an operator/configuration/ACL/size defect that must
	// not be retried automatically.
	PublishFailurePermanent PublishFailureClass = "PERMANENT"
)

// PublishError carries classified, sanitized publication failure metadata.
// Never embeds broker hostnames, credentials, or raw payloads.
type PublishError struct {
	Class   PublishFailureClass
	Code    string
	Message string
	Cause   error
}

// Error returns a sanitized failure description.
func (e *PublishError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("publish %s (%s): %s", e.Class, e.Code, e.Message)
}

// Unwrap maps to ErrPublishPermanent or ErrPublishTransient for errors.Is checks.
func (e *PublishError) Unwrap() error {
	if e == nil {
		return nil
	}
	if e.Class == PublishFailurePermanent {
		return ErrPublishPermanent
	}
	return ErrPublishTransient
}

// IsRetryable reports whether this publication failure may be retried within budget.
func (e *PublishError) IsRetryable() bool {
	return e != nil && (e.Class == PublishFailureTransient || e.Class == PublishFailureAmbiguous)
}

// ClassifyPublishError inspects an error returned by EventPublisher.Publish and
// returns (retryable, sanitizedCode, sanitizedReason).
func ClassifyPublishError(err error) (retryable bool, code, reason string) {
	if err == nil {
		return false, "", ""
	}
	var pubErr *PublishError
	if errors.As(err, &pubErr) {
		c := pubErr.Code
		if c == "" {
			if pubErr.IsRetryable() {
				c = "PUBLISH_TRANSIENT"
			} else {
				c = "PUBLISH_PERMANENT"
			}
		}
		r := pubErr.Message
		if r == "" {
			r = c
		}
		return pubErr.IsRetryable(), c, r
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true, "PUBLISH_DELIVERY_TIMEOUT", "publication delivery timed out (outcome ambiguous)"
	}
	if errors.Is(err, ErrPublishPermanent) || errors.Is(err, ErrInvalidConfig) || errors.Is(err, ErrPayloadTooLarge) {
		return false, "PUBLISH_PERMANENT", "permanent publication error"
	}
	return true, "PUBLISH_TRANSIENT", "transient or ambiguous publication error"
}

// EventPublisher is the narrow consumer-owned outbound port for immutable Kafka
// publication. Implementations wrap one reusable producer client and confine
// concrete Kafka SDK types to the adapter package.
type EventPublisher interface {
	Publish(ctx context.Context, record PublicationRecord) (PublishReceipt, error)
	Close()
}

// PublicationClaim carries a fenced, leased durable publication returned by T6.
type PublicationClaim struct {
	Record                    PublicationRecord
	Pipeline                  domain.PipelineID
	JobCreatedAt              time.Time
	AttemptTotal              int
	Generation                int
	GenerationAttempt         int
	MaxAttempts               int
	LeaseOwner                string
	LeaseFence                int64
	LeaseUntil                time.Time
	Deadline                  time.Time
	DBNow                     time.Time
	RecoveredFromExpiredLease bool
}

// PublicationReceiptCommit carries the validated broker ACK receipt for atomic T7.
type PublicationReceiptCommit struct {
	EventID    domain.EventID
	JobID      domain.JobID
	LeaseOwner string
	LeaseFence int64
	Receipt    PublishReceipt
}

// PublicationReceiptCommitResult carries authoritative persisted durable T7 completion
// evidence returned strictly after T7 commits (F04-A). CompletedAt is the PostgreSQL
// clock_timestamp() recorded on the atomic COMPLETED job_history row (a durable
// transition-time proxy rather than physical WAL fsync time).
type PublicationReceiptCommitResult struct {
	CompletedAt time.Time
}

// PublicationReconcileStatus classifies ambiguous T7 SQL commit reconciliation.
type PublicationReconcileStatus string

const (
	PublicationReconcileConfirmedSameReceipt    PublicationReconcileStatus = "CONFIRMED_SAME_RECEIPT"
	PublicationReconcileCommittedByOtherReceipt PublicationReconcileStatus = "COMMITTED_BY_OTHER_RECEIPT"
	PublicationReconcileUnresolved              PublicationReconcileStatus = "UNRESOLVED"
)

// PublicationReceiptReconciliation carries the verified durable outcome of T7 reconciliation.
// CompletedAt is the authoritative persisted COMPLETED job_history timestamp (durable
// transition-time proxy) when Status confirms durable completion (F04-A).
type PublicationReceiptReconciliation struct {
	Status      PublicationReconcileStatus
	Receipt     PublishReceipt
	CompletedAt time.Time
}

// PublicationFailureCommit carries classified publication failure metadata for T8.
type PublicationFailureCommit struct {
	EventID     domain.EventID
	JobID       domain.JobID
	LeaseOwner  string
	LeaseFence  int64
	Retryable   bool
	FailureCode string
	Backoff     time.Duration
	Reason      string
}

// PublicationFailureResult reports the resulting publication and job states after T8.
type PublicationFailureResult struct {
	Terminal         bool
	PublicationState domain.PublicationState
	JobState         domain.JobState
}

// PublicationReapResult summarizes bounded publication reaper recovery & exhaustion.
type PublicationReapResult struct {
	RecoveredExpiredCount int
	FailedExpiredCount    int
	FailedPreClaimCount   int
}

// PublicationRequeueRequest carries the validated operator publication requeue command for T9.
type PublicationRequeueRequest struct {
	JobID              domain.JobID
	EventID            domain.EventID
	Actor              PrincipalKey
	Reason             string
	ExpectedGeneration int
	AuditID            AuditID
	NewDeadline        time.Duration
	MaxActiveJobs      int64
}

// PublicationClaimEligibility constrains T6 ClaimPublications to exact approved
// Kafka destination topics configured on the claiming runtime (Decision R / F09).
// Production runtimes must pass a non-empty AllowedTopics list with AllowUnscopedForTest=false;
// an empty AllowedTopics list fails closed. AllowUnscopedForTest is an explicit test-only seam
// for direct persistence store tests.
type PublicationClaimEligibility struct {
	AllowedTopics        []string
	AllowUnscopedForTest bool
}

// Validate enforces fail-closed publication claim eligibility semantics.
func (e PublicationClaimEligibility) Validate() error {
	if e.AllowUnscopedForTest {
		if len(e.AllowedTopics) > 0 {
			return fmt.Errorf("PublicationClaimEligibility cannot combine AllowUnscopedForTest with explicit AllowedTopics: %w", ErrInvalidConfig)
		}
		return nil
	}
	if len(e.AllowedTopics) == 0 {
		return fmt.Errorf("PublicationClaimEligibility requires at least one approved destination topic (empty set fails closed): %w", ErrInvalidConfig)
	}
	for i, topic := range e.AllowedTopics {
		if err := validateKafkaTopicName(topic); err != nil {
			return fmt.Errorf("PublicationClaimEligibility.AllowedTopics[%d]: %w", i, err)
		}
	}
	return nil
}

// ScopedPublicationClaimer extends PublicationStore with approved-topic-scoped T6 claims (Decision R).
type ScopedPublicationClaimer interface {
	ClaimPublicationsScoped(ctx context.Context, leaseOwner string, limit int, leaseDuration time.Duration, eligibility PublicationClaimEligibility) ([]PublicationClaim, error)
}

// PublicationStore is the narrow consumer-owned persistence port for T6-T9
// publication lifecycle operations. Implementations enforce global lock ordering
// (capacity -> jobs -> publications -> job_history) and DB-time fencing.
type PublicationStore interface {
	ClaimPublications(ctx context.Context, leaseOwner string, limit int, leaseDuration time.Duration) ([]PublicationClaim, error)
	RenewPublicationLease(ctx context.Context, eventID domain.EventID, jobID domain.JobID, leaseOwner string, fence int64, leaseDuration time.Duration) (time.Time, error)
	CommitPublicationReceipt(ctx context.Context, commit PublicationReceiptCommit) (PublicationReceiptCommitResult, error)
	ReconcilePublicationReceipt(ctx context.Context, jobID domain.JobID, expectedEventID domain.EventID, expected PublishReceipt) (PublicationReceiptReconciliation, error)
	RecordPublicationFailure(ctx context.Context, fail PublicationFailureCommit) (PublicationFailureResult, error)
	ReapExpiredAndExhaustedPublications(ctx context.Context, limit int) (PublicationReapResult, error)
	RequeuePublication(ctx context.Context, req PublicationRequeueRequest) (JobSnapshot, error)
}
