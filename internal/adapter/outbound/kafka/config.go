// Package kafka implements the producer-only external Kafka outbound adapter
// for EventWorks using github.com/twmb/franz-go.
//
// It is the sole production owner of github.com/twmb/franz-go. It performs no
// Kafka cluster administration, topic provisioning, or production consumption.
package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const (
	// DefaultClientID is the default Kafka client.id.
	DefaultClientID = "eventworks"
	// DefaultDeliveryTimeout bounds synchronous single-attempt Kafka delivery across client retries.
	DefaultDeliveryTimeout = 10 * time.Second
	// DefaultRequestTimeout bounds each individual broker Produce RPC request.
	DefaultRequestTimeout = 5 * time.Second
	// DefaultRequestRetries bounds franz-go client-internal retries within one attempt.
	DefaultRequestRetries = 3
	// DefaultMaxBufferedRecords bounds in-memory producer buffering.
	DefaultMaxBufferedRecords = 64
	// DefaultMaxBufferedBytes bounds in-memory producer buffer bytes (16 MiB).
	DefaultMaxBufferedBytes = 16 << 20
	// DefaultMaxRecordValueBytes matches Decision Q event value cap (256 KiB).
	DefaultMaxRecordValueBytes = 262144
	// DefaultMaxKeyBytes matches Decision Q key cap (256 bytes).
	DefaultMaxKeyBytes = application.MaxPublicationKeyBytes
	// DefaultMaxProducerBatchBytes accounts for key, headers, and Kafka batch framing
	// overhead above the 256 KiB event value cap (512 KiB conservative default).
	DefaultMaxProducerBatchBytes = 524288

	recordFramingOverheadBytes = 1024
)

// SASLMechanism enumerates approved Kafka SASL authentication mechanisms (Decision M).
type SASLMechanism string

const (
	SASLNone        SASLMechanism = ""
	SASLPlain       SASLMechanism = "PLAIN"
	SASLSCRAMSHA256 SASLMechanism = "SCRAM-SHA-256"
	SASLSCRAMSHA512 SASLMechanism = "SCRAM-SHA-512"
)

// Config holds adapter-local validated Kafka producer settings.
// Adapters never import internal/config; bootstrap maps configuration into this struct.
type Config struct {
	Brokers               []string
	ClientID              string
	AllowedTopics         []string
	DeliveryTimeout       time.Duration
	RequestTimeout        time.Duration
	RequestRetries        int
	MaxBufferedRecords    int
	MaxBufferedBytes      int
	MaxRecordValueBytes   int
	MaxKeyBytes           int
	MaxProducerBatchBytes int

	// Security policy (Decision M): governed profiles require TLS certificate and
	// hostname verification (RequireTLS=true). Plaintext is permitted ONLY when
	// RequireTLS=false AND AllowInsecureTestMode=true in isolated test environments.
	RequireTLS            bool
	AllowInsecureTestMode bool
	TLSCACertPEM          []byte
	TLSClientCertPEM      []byte
	TLSClientKeyPEM       []byte

	SASLMechanism SASLMechanism
	SASLUsername  string
	SASLPassword  string

	// Dialer optionally overrides network dialing for every broker connection,
	// including metadata-advertised broker addresses (used by isolated test
	// harnesses to enforce loopback/allowlist network boundaries; nil in production).
	Dialer func(ctx context.Context, network, addr string) (net.Conn, error)
}

// String redacts all credentials and key material so logs/errors never leak secrets.
func (c Config) String() string {
	return fmt.Sprintf("kafka.Config{Brokers:%d, ClientID:%q, AllowedTopics:%d, RequireTLS:%t, SASL:%q, Password:[REDACTED], ClientKey:[REDACTED]}",
		len(c.Brokers), c.ClientID, len(c.AllowedTopics), c.RequireTLS, c.SASLMechanism)
}

// Validate enforces Decision M/N transport security, broker address syntax,
// topic allowlist, and conservative record/buffer bounds.
func (c Config) Validate() error {
	if len(c.Brokers) == 0 || len(c.Brokers) > 64 {
		return fmt.Errorf("kafka Brokers must contain 1..64 host:port entries: %w", application.ErrInvalidConfig)
	}
	for _, b := range c.Brokers {
		host, port, err := net.SplitHostPort(strings.TrimSpace(b))
		if err != nil || host == "" || port == "" || strings.TrimSpace(b) != b {
			return fmt.Errorf("kafka broker entry must be trimmed host:port: %w", application.ErrInvalidConfig)
		}
	}
	if len(c.ClientID) == 0 || len(c.ClientID) > 128 || strings.TrimSpace(c.ClientID) != c.ClientID {
		return fmt.Errorf("kafka ClientID must be 1..128 trimmed characters: %w", application.ErrInvalidConfig)
	}
	if len(c.AllowedTopics) == 0 {
		return fmt.Errorf("kafka AllowedTopics must explicitly list approved destination topics: %w", application.ErrInvalidConfig)
	}
	for _, t := range c.AllowedTopics {
		if err := validateTopic(t); err != nil {
			return err
		}
	}
	if c.DeliveryTimeout < 1*time.Second || c.DeliveryTimeout > 5*time.Minute {
		return fmt.Errorf("kafka DeliveryTimeout must be between 1s and 5m: %w", application.ErrInvalidConfig)
	}
	reqTimeout := c.EffectiveRequestTimeout()
	if reqTimeout < 1*time.Second || reqTimeout > c.DeliveryTimeout {
		return fmt.Errorf("kafka RequestTimeout (%s) must be between 1s and DeliveryTimeout (%s): %w",
			reqTimeout, c.DeliveryTimeout, application.ErrInvalidConfig)
	}
	if c.RequestRetries < 0 || c.RequestRetries > 10 {
		return fmt.Errorf("kafka RequestRetries must be between 0 and 10: %w", application.ErrInvalidConfig)
	}
	if c.MaxBufferedRecords < 1 || c.MaxBufferedRecords > 10000 {
		return fmt.Errorf("kafka MaxBufferedRecords must be between 1 and 10000: %w", application.ErrInvalidConfig)
	}
	if c.MaxBufferedBytes < 65536 || c.MaxBufferedBytes > 128<<20 {
		return fmt.Errorf("kafka MaxBufferedBytes must be between 64KiB and 128MiB: %w", application.ErrInvalidConfig)
	}
	if c.MaxRecordValueBytes < 1024 || c.MaxRecordValueBytes > 10<<20 {
		return fmt.Errorf("kafka MaxRecordValueBytes must be between 1024 and 10MiB: %w", application.ErrInvalidConfig)
	}
	if c.MaxKeyBytes < 1 || c.MaxKeyBytes > application.MaxPublicationKeyBytes {
		return fmt.Errorf("kafka MaxKeyBytes must be between 1 and %d: %w", application.MaxPublicationKeyBytes, application.ErrInvalidConfig)
	}
	minBatch := c.MaxRecordValueBytes + c.MaxKeyBytes + application.MaxPublicationHeaderBytes + recordFramingOverheadBytes
	if c.MaxProducerBatchBytes < minBatch || c.MaxProducerBatchBytes > 16<<20 {
		return fmt.Errorf("kafka MaxProducerBatchBytes (%d) must be >= %d (value+key+headers+framing) and <= 16MiB: %w",
			c.MaxProducerBatchBytes, minBatch, application.ErrInvalidConfig)
	}
	if c.MaxBufferedBytes < c.MaxProducerBatchBytes {
		return fmt.Errorf("kafka MaxBufferedBytes (%d) must be >= MaxProducerBatchBytes (%d): %w",
			c.MaxBufferedBytes, c.MaxProducerBatchBytes, application.ErrInvalidConfig)
	}

	// Decision M transport security policy.
	if c.RequireTLS && c.AllowInsecureTestMode {
		return fmt.Errorf("kafka config cannot simultaneously require TLS and allow insecure test mode: %w", application.ErrInvalidConfig)
	}
	if !c.RequireTLS && !c.AllowInsecureTestMode {
		return fmt.Errorf("kafka insecure plaintext mode requires explicit AllowInsecureTestMode=true: %w", application.ErrInvalidConfig)
	}
	if !c.RequireTLS && (len(c.TLSCACertPEM) > 0 || len(c.TLSClientCertPEM) > 0 || len(c.TLSClientKeyPEM) > 0) {
		return fmt.Errorf("kafka TLS certificates supplied while RequireTLS=false: %w", application.ErrInvalidConfig)
	}
	if (len(c.TLSClientCertPEM) > 0) != (len(c.TLSClientKeyPEM) > 0) {
		return fmt.Errorf("kafka mTLS requires both TLSClientCertPEM and TLSClientKeyPEM: %w", application.ErrInvalidConfig)
	}
	if c.RequireTLS {
		if _, err := c.buildTLSConfig(); err != nil {
			return err
		}
	}
	if _, err := c.buildSASLMechanism(); err != nil {
		return err
	}
	return nil
}

// EffectiveRequestTimeout returns the configured per-RPC RequestTimeout,
// defaulting cleanly to min(DefaultRequestTimeout, DeliveryTimeout) when omitted.
func (c Config) EffectiveRequestTimeout() time.Duration {
	if c.RequestTimeout != 0 {
		return c.RequestTimeout
	}
	return min(DefaultRequestTimeout, c.DeliveryTimeout)
}

func (c Config) buildTLSConfig() (*tls.Config, error) {
	if !c.RequireTLS {
		return nil, nil
	}
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: false, // Governed profiles NEVER disable certificate/hostname verification.
	}
	if len(c.TLSCACertPEM) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(c.TLSCACertPEM) {
			return nil, fmt.Errorf("invalid kafka TLSCACertPEM: %w", application.ErrInvalidConfig)
		}
		tlsCfg.RootCAs = pool
	}
	if len(c.TLSClientCertPEM) > 0 {
		cert, err := tls.X509KeyPair(c.TLSClientCertPEM, c.TLSClientKeyPEM)
		if err != nil {
			return nil, fmt.Errorf("invalid kafka mTLS client keypair: %w", application.ErrInvalidConfig)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

func (c Config) buildSASLMechanism() (sasl.Mechanism, error) {
	switch c.SASLMechanism {
	case SASLNone:
		if c.SASLUsername != "" || c.SASLPassword != "" {
			return nil, fmt.Errorf("kafka SASL credentials provided without SASLMechanism: %w", application.ErrInvalidConfig)
		}
		return nil, nil
	case SASLPlain:
		if !c.RequireTLS {
			return nil, fmt.Errorf("kafka SASL PLAIN is forbidden without verified TLS: %w", application.ErrInvalidConfig)
		}
		if c.SASLUsername == "" || c.SASLPassword == "" {
			return nil, fmt.Errorf("kafka SASL PLAIN requires non-empty username and password: %w", application.ErrInvalidConfig)
		}
		return plain.Auth{User: c.SASLUsername, Pass: c.SASLPassword}.AsMechanism(), nil
	case SASLSCRAMSHA256:
		if c.SASLUsername == "" || c.SASLPassword == "" {
			return nil, fmt.Errorf("kafka SASL SCRAM-SHA-256 requires non-empty username and password: %w", application.ErrInvalidConfig)
		}
		return scram.Auth{User: c.SASLUsername, Pass: c.SASLPassword}.AsSha256Mechanism(), nil
	case SASLSCRAMSHA512:
		if c.SASLUsername == "" || c.SASLPassword == "" {
			return nil, fmt.Errorf("kafka SASL SCRAM-SHA-512 requires non-empty username and password: %w", application.ErrInvalidConfig)
		}
		return scram.Auth{User: c.SASLUsername, Pass: c.SASLPassword}.AsSha512Mechanism(), nil
	default:
		return nil, fmt.Errorf("unsupported kafka SASLMechanism %q: %w", c.SASLMechanism, application.ErrInvalidConfig)
	}
}

func validateTopic(topic string) error {
	if len(topic) == 0 || len(topic) > 249 || topic == "." || topic == ".." {
		return fmt.Errorf("invalid kafka topic %q: %w", topic, application.ErrInvalidConfig)
	}
	for i := 0; i < len(topic); i++ {
		ch := topic[i]
		ok := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-'
		if !ok {
			return fmt.Errorf("invalid kafka topic character in %q: %w", topic, application.ErrInvalidConfig)
		}
	}
	return nil
}

func cloneAllowedTopics(topics []string) map[string]struct{} {
	m := make(map[string]struct{}, len(topics))
	for _, t := range slices.Clone(topics) {
		m[t] = struct{}{}
	}
	return m
}
