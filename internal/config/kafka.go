package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	// PR05 Decision M/Q Kafka producer development defaults (non-production candidates).
	DefaultKafkaDeliveryTimeout    = 10 * time.Second
	DefaultKafkaRequestTimeout     = 5 * time.Second
	DefaultKafkaMaxBufferedRecords = 64
	DefaultKafkaMaxBufferedBytes   = 4 << 20 // 4 MiB
	DefaultKafkaMaxRecordBytes     = 262144  // 256 KiB
	DefaultKafkaMaxClientRetries   = 2

	MaxAllowedKafkaBrokers         = 32
	MaxAllowedKafkaBufferedRecords = 1024
	MaxAllowedKafkaBufferedBytes   = 64 << 20
	MaxAllowedKafkaRecordBytes     = 10 << 20
	MaxAllowedKafkaClientRetries   = 10
)

// KafkaConfig holds bounded, security-governed external Kafka producer configuration.
// Foundation startup does not require KafkaConfig when business runtime is disabled.
type KafkaConfig struct {
	BootstrapBrokers      []string
	ClientID              string
	AllowedTopics         []string
	DeliveryTimeout       time.Duration
	RequestTimeout        time.Duration
	MaxBufferedRecords    int
	MaxBufferedBytes      int
	MaxRecordBytes        int
	MaxClientRetries      int
	RequireTLS            bool
	AllowInsecureTestMode bool
	TLSCAFile             string
	TLSClientCertFile     string
	TLSClientKeyFile      string
	SASLMechanism         string
	SASLUsername          string
	SASLPassword          string
}

// DefaultKafkaConfig returns Decision M/Q defaults with governed TLS enabled.
func DefaultKafkaConfig() KafkaConfig {
	return KafkaConfig{
		ClientID:           "eventworks-dev",
		DeliveryTimeout:    DefaultKafkaDeliveryTimeout,
		RequestTimeout:     DefaultKafkaRequestTimeout,
		MaxBufferedRecords: DefaultKafkaMaxBufferedRecords,
		MaxBufferedBytes:   DefaultKafkaMaxBufferedBytes,
		MaxRecordBytes:     DefaultKafkaMaxRecordBytes,
		MaxClientRetries:   DefaultKafkaMaxClientRetries,
		RequireTLS:         true,
	}
}

// String redacts credentials and private-key paths so config formatting never leaks secrets.
func (c KafkaConfig) String() string {
	return fmt.Sprintf(
		"KafkaConfig{Brokers:%d, ClientID:%q, AllowedTopics:%d, DeliveryTimeout:%s, RequireTLS:%t, SASL:%q, SASLPassword:[REDACTED], TLSClientKey:[REDACTED]}",
		len(c.BootstrapBrokers), c.ClientID, len(c.AllowedTopics), c.DeliveryTimeout, c.RequireTLS, c.SASLMechanism,
	)
}

// Validate enforces governed TLS+hostname verification, SASL-over-TLS policy,
// explicit topic allowlist, and bounded delivery/buffer limits.
func (c KafkaConfig) Validate() error {
	if len(c.BootstrapBrokers) == 0 || len(c.BootstrapBrokers) > MaxAllowedKafkaBrokers {
		return fmt.Errorf("KafkaConfig.BootstrapBrokers must have 1..%d entries", MaxAllowedKafkaBrokers)
	}
	for _, b := range c.BootstrapBrokers {
		if strings.TrimSpace(b) != b || b == "" || strings.Contains(b, "://") {
			return fmt.Errorf("KafkaConfig.BootstrapBrokers contains invalid entry %q", b)
		}
		host, portStr, err := net.SplitHostPort(b)
		if err != nil || strings.TrimSpace(host) == "" {
			return fmt.Errorf("KafkaConfig.BootstrapBrokers entry %q must be host:port", b)
		}
		p, err := strconv.Atoi(portStr)
		if err != nil || p < 1 || p > 65535 {
			return fmt.Errorf("KafkaConfig.BootstrapBrokers entry %q has invalid port", b)
		}
	}
	if len(c.ClientID) == 0 || len(c.ClientID) > 128 || strings.TrimSpace(c.ClientID) != c.ClientID {
		return fmt.Errorf("KafkaConfig.ClientID must be 1..128 trimmed characters")
	}
	if len(c.AllowedTopics) == 0 {
		return fmt.Errorf("KafkaConfig.AllowedTopics must explicitly list allowed destination topics")
	}
	for _, topic := range c.AllowedTopics {
		if err := validateKafkaTopicConfigName(topic); err != nil {
			return err
		}
	}
	if c.DeliveryTimeout < 100*time.Millisecond || c.DeliveryTimeout > 5*time.Minute {
		return fmt.Errorf("KafkaConfig.DeliveryTimeout must be between 100ms and 5m")
	}
	if c.RequestTimeout < 100*time.Millisecond || c.RequestTimeout > c.DeliveryTimeout {
		return fmt.Errorf("KafkaConfig.RequestTimeout must be between 100ms and DeliveryTimeout")
	}
	if c.MaxBufferedRecords < 1 || c.MaxBufferedRecords > MaxAllowedKafkaBufferedRecords {
		return fmt.Errorf("KafkaConfig.MaxBufferedRecords must be between 1 and %d", MaxAllowedKafkaBufferedRecords)
	}
	if c.MaxBufferedBytes < 65536 || c.MaxBufferedBytes > MaxAllowedKafkaBufferedBytes {
		return fmt.Errorf("KafkaConfig.MaxBufferedBytes must be between 65536 and %d", MaxAllowedKafkaBufferedBytes)
	}
	if c.MaxRecordBytes < 1024 || c.MaxRecordBytes > MaxAllowedKafkaRecordBytes {
		return fmt.Errorf("KafkaConfig.MaxRecordBytes must be between 1024 and %d", MaxAllowedKafkaRecordBytes)
	}
	if c.MaxRecordBytes > c.MaxBufferedBytes {
		return fmt.Errorf("KafkaConfig.MaxRecordBytes must not exceed MaxBufferedBytes")
	}
	if c.MaxClientRetries < 0 || c.MaxClientRetries > MaxAllowedKafkaClientRetries {
		return fmt.Errorf("KafkaConfig.MaxClientRetries must be between 0 and %d", MaxAllowedKafkaClientRetries)
	}

	if c.RequireTLS && c.AllowInsecureTestMode {
		return fmt.Errorf("KafkaConfig cannot simultaneously require TLS and allow insecure test mode")
	}
	if !c.RequireTLS && !c.AllowInsecureTestMode {
		return fmt.Errorf("KafkaConfig plaintext mode requires explicit AllowInsecureTestMode=true")
	}
	if (c.TLSClientCertFile == "") != (c.TLSClientKeyFile == "") {
		return fmt.Errorf("KafkaConfig.TLSClientCertFile and TLSClientKeyFile must both be set for mTLS")
	}
	if (c.TLSCAFile != "" || c.TLSClientCertFile != "") && !c.RequireTLS {
		return fmt.Errorf("KafkaConfig TLS certificate settings require RequireTLS=true")
	}

	switch strings.ToUpper(strings.TrimSpace(c.SASLMechanism)) {
	case "":
		if c.SASLUsername != "" || c.SASLPassword != "" {
			return fmt.Errorf("KafkaConfig SASL credentials provided without SASLMechanism")
		}
	case "PLAIN":
		if !c.RequireTLS {
			return fmt.Errorf("KafkaConfig SASL PLAIN is forbidden without RequireTLS=true")
		}
		if c.SASLUsername == "" || c.SASLPassword == "" {
			return fmt.Errorf("KafkaConfig SASL PLAIN requires non-empty username and password")
		}
	case "SCRAM-SHA-256", "SCRAM-SHA-512":
		if c.SASLUsername == "" || c.SASLPassword == "" {
			return fmt.Errorf("KafkaConfig SASL %s requires non-empty username and password", c.SASLMechanism)
		}
	default:
		return fmt.Errorf("KafkaConfig.SASLMechanism %q is unsupported (allowed: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)", c.SASLMechanism)
	}
	return nil
}

func validateKafkaTopicConfigName(topic string) error {
	if len(topic) == 0 || len(topic) > 249 || topic == "." || topic == ".." {
		return fmt.Errorf("invalid Kafka topic name %q", topic)
	}
	for i := 0; i < len(topic); i++ {
		c := topic[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-'
		if !ok {
			return fmt.Errorf("invalid Kafka topic character in %q", topic)
		}
	}
	return nil
}
