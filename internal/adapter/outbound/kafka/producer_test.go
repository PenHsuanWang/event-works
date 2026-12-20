package kafka_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/kafka"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

func validGovernedKafkaConfig() kafka.Config {
	return kafka.Config{
		Brokers:               []string{"broker1.example.internal:9093"},
		ClientID:              kafka.DefaultClientID,
		AllowedTopics:         []string{"eventworks.data.processed"},
		DeliveryTimeout:       kafka.DefaultDeliveryTimeout,
		RequestRetries:        kafka.DefaultRequestRetries,
		MaxBufferedRecords:    kafka.DefaultMaxBufferedRecords,
		MaxBufferedBytes:      kafka.DefaultMaxBufferedBytes,
		MaxRecordValueBytes:   kafka.DefaultMaxRecordValueBytes,
		MaxKeyBytes:           kafka.DefaultMaxKeyBytes,
		MaxProducerBatchBytes: kafka.DefaultMaxProducerBatchBytes,
		RequireTLS:            true,
		SASLMechanism:         kafka.SASLSCRAMSHA512,
		SASLUsername:          "ew-producer",
		SASLPassword:          "super-secret-kafka-pass",
	}
}

func TestKafkaConfigSecurityAndRedaction(t *testing.T) {
	cfg := validGovernedKafkaConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid governed Kafka config rejected: %v", err)
	}
	if strings.Contains(cfg.String(), "super-secret-kafka-pass") {
		t.Fatalf("kafka.Config.String leaked SASL password: %s", cfg.String())
	}

	// SASL PLAIN over verified TLS is allowed in governed profile.
	plainTLS := validGovernedKafkaConfig()
	plainTLS.SASLMechanism = kafka.SASLPlain
	if err := plainTLS.Validate(); err != nil {
		t.Fatalf("SASL PLAIN over TLS rejected: %v", err)
	}

	// Explicit isolated test mode without TLS is allowed (without SASL PLAIN).
	testCfg := validGovernedKafkaConfig()
	testCfg.RequireTLS = false
	testCfg.AllowInsecureTestMode = true
	testCfg.SASLMechanism = kafka.SASLNone
	testCfg.SASLUsername = ""
	testCfg.SASLPassword = ""
	if err := testCfg.Validate(); err != nil {
		t.Fatalf("explicit isolated test config rejected: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*kafka.Config)
	}{
		{"empty_brokers", func(c *kafka.Config) { c.Brokers = nil }},
		{"bad_broker_no_port", func(c *kafka.Config) { c.Brokers = []string{"broker1.internal"} }},
		{"empty_topics", func(c *kafka.Config) { c.AllowedTopics = nil }},
		{"invalid_topic", func(c *kafka.Config) { c.AllowedTopics = []string{".."} }},
		{"both_tls_and_insecure", func(c *kafka.Config) { c.RequireTLS = true; c.AllowInsecureTestMode = true }},
		{"plaintext_without_opt_in", func(c *kafka.Config) {
			c.RequireTLS = false
			c.AllowInsecureTestMode = false
			c.SASLMechanism = kafka.SASLNone
			c.SASLUsername = ""
			c.SASLPassword = ""
		}},
		{"sasl_plain_without_tls_rejected", func(c *kafka.Config) {
			c.RequireTLS = false
			c.AllowInsecureTestMode = true
			c.SASLMechanism = kafka.SASLPlain
		}},
		{"sasl_creds_without_mechanism", func(c *kafka.Config) { c.SASLMechanism = kafka.SASLNone }},
		{"unsupported_sasl", func(c *kafka.Config) { c.SASLMechanism = "OAUTH_UNKNOWN" }},
		{"mtls_cert_without_key", func(c *kafka.Config) { c.TLSClientCertPEM = []byte("cert") }},
		{"invalid_ca_pem", func(c *kafka.Config) { c.TLSCACertPEM = []byte("not-a-pem") }},
		{"batch_smaller_than_value_plus_overhead", func(c *kafka.Config) { c.MaxProducerBatchBytes = c.MaxRecordValueBytes }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := validGovernedKafkaConfig()
			tc.mutate(&bad)
			if err := bad.Validate(); !errors.Is(err, application.ErrInvalidConfig) {
				t.Fatalf("%s: err = %v, want ErrInvalidConfig", tc.name, err)
			}
		})
	}
}

func TestKafkaProducerRejectsUnauthorizedTopicAndOversizedValueBeforeDial(t *testing.T) {
	cfg := validGovernedKafkaConfig()
	cfg.RequireTLS = false
	cfg.AllowInsecureTestMode = true
	cfg.SASLMechanism = kafka.SASLNone
	cfg.SASLUsername = ""
	cfg.SASLPassword = ""
	cfg.MaxRecordValueBytes = 2048
	cfg.MaxProducerBatchBytes = 16384

	prod, err := kafka.NewProducer(cfg)
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	defer prod.Close()

	evID, _ := domain.ParseEventID("evt-1")
	jobID, _ := domain.ParseJobID("job-1")

	// Unauthorized topic fails permanently BEFORE any broker I/O.
	unauthRec, err := application.NewPublicationRecord(evID, jobID, "unauthorized.topic", []byte("k1"), []byte(`{"event_id":"evt-1","job_id":"job-1","ok":true}`), nil)
	if err != nil {
		t.Fatalf("NewPublicationRecord: %v", err)
	}
	if _, err := prod.Publish(context.Background(), unauthRec); !errors.Is(err, application.ErrPublishPermanent) {
		t.Fatalf("unauthorized topic err = %v, want ErrPublishPermanent", err)
	}

	// Oversized event value fails permanently BEFORE any broker I/O.
	bigVal := []byte(`{"event_id":"evt-1","job_id":"job-1","x":"` + strings.Repeat("a", 2100) + `"}`)
	bigRec, err := application.NewPublicationRecord(evID, jobID, "eventworks.data.processed", []byte("k1"), bigVal, nil)
	if err != nil {
		t.Fatalf("NewPublicationRecord big: %v", err)
	}
	if _, err := prod.Publish(context.Background(), bigRec); !errors.Is(err, application.ErrPublishPermanent) {
		t.Fatalf("oversized record err = %v, want ErrPublishPermanent", err)
	}

	// Pre-canceled context classifies as ambiguous/transient without blocking.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	okRec, _ := application.NewPublicationRecord(evID, jobID, "eventworks.data.processed", []byte("k1"), []byte(`{"event_id":"evt-1","job_id":"job-1","ok":true}`), map[string]string{"b": "2", "a": "1"})
	if _, err := prod.Publish(canceledCtx, okRec); !errors.Is(err, application.ErrPublishTransient) {
		t.Fatalf("canceled Publish err = %v, want ErrPublishTransient (ambiguous)", err)
	}

	// F05: PublicationRecord rejects malformed JSON or mismatched event_id/job_id envelope identity.
	if _, err := application.NewPublicationRecord(evID, jobID, "eventworks.data.processed", []byte("k1"), []byte(`{"event_id":"wrong","job_id":"job-1"}`), nil); !errors.Is(err, application.ErrInvalidInput) {
		t.Fatalf("mismatched event_id err = %v, want ErrInvalidInput", err)
	}
	if _, err := application.NewPublicationRecord(evID, jobID, "eventworks.data.processed", []byte("k1"), []byte(`{"event_id":"evt-1","job_id":"wrong"}`), nil); !errors.Is(err, application.ErrInvalidInput) {
		t.Fatalf("mismatched job_id err = %v, want ErrInvalidInput", err)
	}
	if _, err := application.NewPublicationRecord(evID, jobID, "eventworks.data.processed", []byte("k1"), []byte(`not-json`), nil); !errors.Is(err, application.ErrInvalidInput) {
		t.Fatalf("malformed json err = %v, want ErrInvalidInput", err)
	}
}

func TestF07KafkaRequestTimeoutMapping(t *testing.T) {
	cfg := validGovernedKafkaConfig()
	cfg.RequireTLS = false
	cfg.AllowInsecureTestMode = true
	cfg.SASLMechanism = kafka.SASLNone
	cfg.SASLUsername = ""
	cfg.SASLPassword = ""
	cfg.DeliveryTimeout = 8 * time.Second
	cfg.RequestTimeout = 3 * time.Second

	prod, err := kafka.NewProducer(cfg)
	if err != nil {
		t.Fatalf("NewProducer with explicit RequestTimeout: %v", err)
	}
	defer prod.Close()
	reqTO, delTO := prod.EffectiveTimeouts()
	if reqTO != 3*time.Second || delTO != 8*time.Second {
		t.Fatalf("EffectiveTimeouts = (%s, %s), want (3s, 8s)", reqTO, delTO)
	}

	// RequestTimeout > DeliveryTimeout rejected.
	bad := cfg
	bad.RequestTimeout = 9 * time.Second
	if _, err := kafka.NewProducer(bad); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("RequestTimeout > DeliveryTimeout err = %v, want ErrInvalidConfig", err)
	}
	// RequestTimeout < 1s rejected.
	bad = cfg
	bad.RequestTimeout = 500 * time.Millisecond
	if _, err := kafka.NewProducer(bad); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("RequestTimeout < 1s err = %v, want ErrInvalidConfig", err)
	}
}
