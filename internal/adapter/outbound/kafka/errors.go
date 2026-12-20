package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/PenHsuanWang/event-works/internal/application"
)

// classifyKafkaError maps concrete franz-go / Kafka broker errors into sanitized,
// consumer-owned application.PublishError values without leaking broker addresses,
// credentials, or arbitrary upstream error strings.
func classifyKafkaError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &application.PublishError{
			Class:   application.PublishFailureAmbiguous,
			Code:    "KAFKA_DELIVERY_TIMEOUT",
			Message: "kafka delivery timed out; broker outcome is ambiguous",
			Cause:   err,
		}
	}
	if errors.Is(err, context.Canceled) {
		return &application.PublishError{
			Class:   application.PublishFailureAmbiguous,
			Code:    "KAFKA_DELIVERY_CANCELED",
			Message: "kafka delivery canceled; broker outcome is ambiguous",
			Cause:   err,
		}
	}
	if errors.Is(err, kgo.ErrRecordTimeout) || errors.Is(err, kgo.ErrRecordRetries) {
		return &application.PublishError{
			Class:   application.PublishFailureAmbiguous,
			Code:    "KAFKA_DELIVERY_TIMEOUT",
			Message: "kafka client delivery timeout or retry ceiling reached; outcome ambiguous",
			Cause:   err,
		}
	}
	if errors.Is(err, kgo.ErrMaxBuffered) {
		return &application.PublishError{
			Class:   application.PublishFailureTransient,
			Code:    "KAFKA_BUFFER_FULL",
			Message: "kafka producer buffer ceiling reached",
			Cause:   err,
		}
	}
	if errors.Is(err, kgo.ErrClientClosed) {
		return &application.PublishError{
			Class:   application.PublishFailureAmbiguous,
			Code:    "KAFKA_CLIENT_CLOSED",
			Message: "kafka producer client closed during delivery",
			Cause:   err,
		}
	}

	var kErr *kerr.Error
	if errors.As(err, &kErr) {
		switch kErr.Code {
		case kerr.UnknownTopicOrPartition.Code, kerr.InvalidTopicException.Code:
			return &application.PublishError{
				Class:   application.PublishFailurePermanent,
				Code:    "KAFKA_TOPIC_INVALID",
				Message: "kafka destination topic does not exist or is invalid",
				Cause:   kErr,
			}
		case kerr.TopicAuthorizationFailed.Code, kerr.ClusterAuthorizationFailed.Code:
			return &application.PublishError{
				Class:   application.PublishFailurePermanent,
				Code:    "KAFKA_ACL_DENIED",
				Message: "kafka broker denied write authorization",
				Cause:   kErr,
			}
		case kerr.SaslAuthenticationFailed.Code, kerr.UnsupportedSaslMechanism.Code, kerr.IllegalSaslState.Code:
			return &application.PublishError{
				Class:   application.PublishFailurePermanent,
				Code:    "KAFKA_AUTH_FAILED",
				Message: "kafka authentication rejected by broker",
				Cause:   kErr,
			}
		case kerr.MessageTooLarge.Code, kerr.RecordListTooLarge.Code:
			return &application.PublishError{
				Class:   application.PublishFailurePermanent,
				Code:    "KAFKA_RECORD_TOO_LARGE",
				Message: "kafka record exceeds broker maximum message size",
				Cause:   kErr,
			}
		case kerr.InvalidRequiredAcks.Code, kerr.UnsupportedVersion.Code:
			return &application.PublishError{
				Class:   application.PublishFailurePermanent,
				Code:    "KAFKA_CONFIG_INCOMPATIBLE",
				Message: "kafka broker rejected producer durability or protocol configuration",
				Cause:   kErr,
			}
		}
		if kErr.Retriable {
			return &application.PublishError{
				Class:   application.PublishFailureTransient,
				Code:    "KAFKA_BROKER_RETRIABLE",
				Message: "retriable kafka broker error",
				Cause:   kErr,
			}
		}
		return &application.PublishError{
			Class:   application.PublishFailurePermanent,
			Code:    "KAFKA_BROKER_REJECTED",
			Message: "non-retriable kafka broker error",
			Cause:   kErr,
		}
	}

	// Unclassified network / transport / dial errors: treat as ambiguous/transient
	// so bounded application retry handles temporary broker outages without losing events.
	return &application.PublishError{
		Class:   application.PublishFailureAmbiguous,
		Code:    "KAFKA_TRANSPORT_ERROR",
		Message: "kafka broker transport or network failure",
		Cause:   err,
	}
}
