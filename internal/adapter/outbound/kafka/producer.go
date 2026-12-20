package kafka

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"maps"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/PenHsuanWang/event-works/internal/application"
)

// Producer implements application.EventPublisher backed by a single reusable
// franz-go idempotent all-ISR producer client (Decisions M & N).
//
// Bounded cancellation policy (Decision N):
//   - Configured with kgo.RequiredAcks(kgo.AllISRAcks()), idempotent writes
//     enabled (default), no auto topic creation, bounded buffers/retries, and
//     kgo.AllowIdempotentProduceCancellation() so a cancelled/timed-out relay
//     attempt finishes promptly rather than pinning a worker slot indefinitely.
//   - Any cancelled or timed-out in-flight send is classified as PublishFailureAmbiguous
//     (broker may have appended the record; application retry preserves exact
//     immutable event_id/bytes so downstream consumers deduplicate by event_id).
type Producer struct {
	client                *kgo.Client
	allowedTopics         map[string]struct{}
	deliveryTimeout       time.Duration
	requestTimeout        time.Duration
	maxRecordValueBytes   int
	maxKeyBytes           int
	maxProducerBatchBytes int

	closeOnce sync.Once
}

// EffectiveTimeouts returns the producer's effective (requestTimeout, deliveryTimeout)
// for configuration mapping verification.
func (p *Producer) EffectiveTimeouts() (requestTimeout, deliveryTimeout time.Duration) {
	if p == nil {
		return 0, 0
	}
	return p.requestTimeout, p.deliveryTimeout
}

var _ application.EventPublisher = (*Producer)(nil)

// NewProducer validates cfg and initializes one reusable franz-go producer client.
func NewProducer(cfg Config) (*Producer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	// Timing hierarchy (F07):
	//   - RequestTimeout -> kgo.ProduceRequestTimeout (per-RPC broker Produce timeout)
	//   - DeliveryTimeout -> kgo.RecordDeliveryTimeout (total producer deadline across client retries)
	//   - RequestTimeoutOverhead -> bounded overhead for network framing & metadata RPCs
	//   - Caller's ctx deadline -> relay attempt deadline (cooperative cancellation via AllowIdempotentProduceCancellation)
	// Note: SDK timeouts are cooperative hints and do not constitute a hard preemptive OS kill bound.
	reqTimeout := cfg.EffectiveRequestTimeout()
	overhead := min(reqTimeout, 5*time.Second)
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchMaxBytes(int32(cfg.MaxProducerBatchBytes)),
		kgo.MaxBufferedRecords(cfg.MaxBufferedRecords),
		kgo.MaxBufferedBytes(cfg.MaxBufferedBytes),
		kgo.RecordDeliveryTimeout(cfg.DeliveryTimeout),
		kgo.ProduceRequestTimeout(reqTimeout),
		kgo.RecordRetries(cfg.RequestRetries),
		// Decision N: Approved bounded cancellation while keeping idempotent producer enabled.
		kgo.AllowIdempotentProduceCancellation(),
		// Keep metadata and request overhead bounded so broker outages fail promptly.
		kgo.RequestTimeoutOverhead(overhead),
		kgo.DialTimeout(min(reqTimeout, 5*time.Second)),
	}
	// Note: kgo.AllowAutoTopicCreation() is intentionally NEVER enabled (Decision M).

	if cfg.RequireTLS {
		tlsCfg, err := cfg.buildTLSConfig()
		if err != nil {
			return nil, err
		}
		if cfg.Dialer != nil {
			baseDialer := cfg.Dialer
			opts = append(opts, kgo.Dialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
				rawConn, dErr := baseDialer(ctx, network, addr)
				if dErr != nil {
					return nil, dErr
				}
				host, _, splitErr := net.SplitHostPort(addr)
				if splitErr != nil {
					_ = rawConn.Close()
					return nil, splitErr
				}
				clone := tlsCfg.Clone()
				if clone.ServerName == "" {
					clone.ServerName = host
				}
				tlsConn := tls.Client(rawConn, clone)
				if hErr := tlsConn.HandshakeContext(ctx); hErr != nil {
					_ = rawConn.Close()
					return nil, hErr
				}
				return tlsConn, nil
			}))
		} else {
			opts = append(opts, kgo.DialTLSConfig(tlsCfg))
		}
	} else if cfg.Dialer != nil {
		opts = append(opts, kgo.Dialer(cfg.Dialer))
	}
	if mech, err := cfg.buildSASLMechanism(); err != nil {
		return nil, err
	} else if mech != nil {
		opts = append(opts, kgo.SASL(mech))
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("initialize kafka producer: %w", application.ErrInvalidConfig)
	}

	return &Producer{
		client:                client,
		allowedTopics:         cloneAllowedTopics(cfg.AllowedTopics),
		deliveryTimeout:       cfg.DeliveryTimeout,
		requestTimeout:        reqTimeout,
		maxRecordValueBytes:   cfg.MaxRecordValueBytes,
		maxKeyBytes:           cfg.MaxKeyBytes,
		maxProducerBatchBytes: cfg.MaxProducerBatchBytes,
	}, nil
}

// Publish synchronously sends the exact immutable PublicationRecord to its
// persisted destination topic and returns a PublishReceipt only upon confirmed
// broker ACK. Never regenerates or mutates stored bytes, key, topic, or headers.
func (p *Producer) Publish(ctx context.Context, record application.PublicationRecord) (application.PublishReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return application.PublishReceipt{}, classifyKafkaError(err)
	}
	if p == nil || p.client == nil {
		return application.PublishReceipt{}, &application.PublishError{
			Class:   application.PublishFailurePermanent,
			Code:    "KAFKA_PRODUCER_UNINITIALIZED",
			Message: "kafka producer is not initialized",
		}
	}

	topic := record.Topic()
	if _, allowed := p.allowedTopics[topic]; !allowed {
		return application.PublishReceipt{}, &application.PublishError{
			Class:   application.PublishFailurePermanent,
			Code:    "TOPIC_NOT_AUTHORIZED",
			Message: "persisted destination topic is not in the approved topic allowlist",
		}
	}

	keyBytes := record.PartitionKey()
	valBytes := []byte(record.ValueBytes())
	headersMap := record.Headers()

	if len(keyBytes) == 0 || len(keyBytes) > p.maxKeyBytes {
		return application.PublishReceipt{}, &application.PublishError{
			Class:   application.PublishFailurePermanent,
			Code:    "KAFKA_KEY_INVALID",
			Message: "publication partition key exceeds configured bounds",
		}
	}
	if len(valBytes) < 2 || len(valBytes) > p.maxRecordValueBytes {
		return application.PublishReceipt{}, &application.PublishError{
			Class:   application.PublishFailurePermanent,
			Code:    "KAFKA_RECORD_TOO_LARGE",
			Message: "publication event value exceeds configured byte ceiling",
		}
	}

	kHeaders, headerBytes, err := buildDeterministicKafkaHeaders(headersMap)
	if err != nil {
		return application.PublishReceipt{}, &application.PublishError{
			Class:   application.PublishFailurePermanent,
			Code:    "KAFKA_HEADERS_INVALID",
			Message: "publication headers failed validation",
			Cause:   err,
		}
	}
	totalEncoded := len(valBytes) + len(keyBytes) + headerBytes + recordFramingOverheadBytes
	if totalEncoded > p.maxProducerBatchBytes {
		return application.PublishReceipt{}, &application.PublishError{
			Class:   application.PublishFailurePermanent,
			Code:    "KAFKA_RECORD_TOO_LARGE",
			Message: "encoded kafka record including key, headers, and framing exceeds producer batch ceiling",
		}
	}

	sendCtx := ctx
	var cancel context.CancelFunc
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > p.deliveryTimeout {
		sendCtx, cancel = context.WithTimeout(ctx, p.deliveryTimeout)
		defer cancel()
	}

	// Copy key/value slices into the kgo.Record so caller buffers are never aliased.
	kRec := &kgo.Record{
		Topic:   topic,
		Key:     bytes.Clone(keyBytes),
		Value:   bytes.Clone(valBytes),
		Headers: kHeaders,
	}

	results := p.client.ProduceSync(sendCtx, kRec)
	if err := results.FirstErr(); err != nil {
		return application.PublishReceipt{}, classifyKafkaError(err)
	}
	if len(results) != 1 || results[0].Record == nil {
		return application.PublishReceipt{}, &application.PublishError{
			Class:   application.PublishFailureAmbiguous,
			Code:    "KAFKA_RECEIPT_MISSING",
			Message: "kafka producer returned empty acknowledgement result",
		}
	}
	acked := results[0].Record
	receipt := application.PublishReceipt{
		Topic:     acked.Topic,
		Partition: acked.Partition,
		Offset:    acked.Offset,
		AckedAt:   time.Now().UTC(),
	}
	if err := receipt.Validate(); err != nil {
		return application.PublishReceipt{}, &application.PublishError{
			Class:   application.PublishFailureAmbiguous,
			Code:    "KAFKA_RECEIPT_INVALID",
			Message: "kafka broker returned invalid receipt metadata",
			Cause:   err,
		}
	}
	return receipt, nil
}

// Ping performs a bounded, read-only broker connectivity check (zero topic administration)
// for cached runtime diagnostics (Decision W).
func (p *Producer) Ping(ctx context.Context) error {
	if p == nil || p.client == nil {
		return fmt.Errorf("kafka producer closed: %w", application.ErrDependencyUnavailable)
	}
	return p.client.Ping(ctx)
}

// Close flushes/closes the underlying reusable franz-go client safely.
// Callers must stop new relay claims and await active Publish calls before calling Close.
func (p *Producer) Close() {
	if p == nil || p.client == nil {
		return
	}
	p.closeOnce.Do(func() {
		p.client.Close()
	})
}

// buildDeterministicKafkaHeaders converts the validated JSONB string header map
// into sorted kgo.RecordHeader slices (Decision N).
func buildDeterministicKafkaHeaders(headers map[string]string) ([]kgo.RecordHeader, int, error) {
	if err := application.ValidatePublicationHeaders(headers); err != nil {
		return nil, 0, err
	}
	if len(headers) == 0 {
		return nil, 0, nil
	}
	keys := slices.Sorted(maps.Keys(headers))
	out := make([]kgo.RecordHeader, 0, len(keys))
	total := 0
	for _, k := range keys {
		v := headers[k]
		out = append(out, kgo.RecordHeader{
			Key:   k,
			Value: []byte(v),
		})
		total += len(k) + len(v)
	}
	return out, total, nil
}
