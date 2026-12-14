package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PenHsuanWang/event-works/internal/config"
)

func validBusinessJSON() string {
	return `{
  "http_addr": "127.0.0.1:18080",
  "auth": {
    "issuer": "https://idp.example.internal",
    "audience": "eventworks-api",
    "allowed_algorithms": ["RS256"],
    "allowed_types": ["at+jwt"],
    "jwks_url": "https://idp.example.internal/.well-known/jwks.json",
    "roles_claim": "roles",
    "scopes_claim": "scope"
  },
  "authz": {
    "roles": {
      "submitter": {
        "capabilities": ["jobs:submit", "jobs:read:own"],
        "allowed_pipelines": ["pipe-transform"]
      }
    }
  },
  "postgres": {
    "dsn": "postgres://ew_runtime:top-secret-db@db.example.internal:5432/eventworks?sslmode=verify-full",
    "require_tls": true
  },
  "kafka": {
    "bootstrap_brokers": ["kafka-1.example.internal:9093"],
    "client_id": "eventworks-dev",
    "allowed_topics": ["eventworks.processed.v1"],
    "require_tls": true,
    "sasl_mechanism": "SCRAM-SHA-256",
    "sasl_username": "ew-producer",
    "sasl_password": "top-secret-kafka-password"
  },
  "pipelines": [
    {
      "id": "pipe-transform",
      "revision": "v1",
      "enabled": true,
      "processor_id": "transform",
      "processor_version": "1.0.0",
      "input_schema_id": "transform-in.v1.json",
      "input_schema_file": "schemas/in.json",
      "output_schema_id": "transform-out.v1.json",
      "output_schema_file": "schemas/out.json",
      "destination_topic": "eventworks.processed.v1",
      "partition_key_mode": "job_id",
      "event_type": "eventworks.job.processed"
    }
  ]
}`
}

func TestConfigLoadDefaultFoundationModeRequiresNoBusinessConfig(t *testing.T) {
	cfg, err := config.Load(func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatalf("Foundation default Load failed: %v", err)
	}
	if cfg.BusinessEnabled || cfg.Business != nil || cfg.HTTPAddr != "127.0.0.1:8080" {
		t.Fatalf("unexpected Foundation config: %+v", cfg)
	}

	// Explicit false also stays Foundation mode.
	cfg, err = config.Load(func(k string) (string, bool) {
		if k == "EVENTWORKS_BUSINESS_ENABLED" {
			return "false", true
		}
		return "", false
	})
	if err != nil || cfg.BusinessEnabled {
		t.Fatalf("explicit false failed: cfg=%+v err=%v", cfg, err)
	}

	// Invalid boolean rejected.
	if _, err := config.Load(func(k string) (string, bool) {
		if k == "EVENTWORKS_BUSINESS_ENABLED" {
			return "yes-please", true
		}
		return "", false
	}); err == nil {
		t.Fatal("expected invalid EVENTWORKS_BUSINESS_ENABLED to fail")
	}

	// Business enabled without config file fails closed.
	if _, err := config.Load(func(k string) (string, bool) {
		if k == "EVENTWORKS_BUSINESS_ENABLED" {
			return "true", true
		}
		return "", false
	}); err == nil {
		t.Fatal("expected EVENTWORKS_BUSINESS_ENABLED=true without EVENTWORKS_CONFIG_FILE to fail")
	}
}

func TestBusinessConfigStrictJSONParsingAndEnvOverrides(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfgPath, []byte(validBusinessJSON()), 0o600); err != nil {
		t.Fatal(err)
	}

	env := map[string]string{
		"EVENTWORKS_BUSINESS_ENABLED":        "true",
		"EVENTWORKS_CONFIG_FILE":             cfgPath,
		"EVENTWORKS_HTTP_ADDR":               "127.0.0.1:19090",
		"EVENTWORKS_KAFKA_BOOTSTRAP_SERVERS": "kafka-a.internal:9093, kafka-b.internal:9093",
		"EVENTWORKS_KAFKA_CLIENT_ID":         "ew-override",
		"EVENTWORKS_KAFKA_SASL_PASSWORD":     "override-secret",
	}
	cfg, err := config.Load(func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	})
	if err != nil {
		t.Fatalf("Load valid business config failed: %v", err)
	}
	if !cfg.BusinessEnabled || cfg.Business == nil {
		t.Fatal("expected BusinessEnabled=true with populated BusinessConfig")
	}
	if cfg.HTTPAddr != "127.0.0.1:19090" {
		t.Fatalf("HTTPAddr = %q, want env override 127.0.0.1:19090", cfg.HTTPAddr)
	}
	if len(cfg.Business.Kafka.BootstrapBrokers) != 2 || cfg.Business.Kafka.ClientID != "ew-override" {
		t.Fatalf("env overrides not applied to Kafka config: %+v", cfg.Business.Kafka)
	}
	// Redaction check.
	redacted := cfg.Business.String()
	for _, secret := range []string{"top-secret-db", "top-secret-kafka-password", "override-secret"} {
		if strings.Contains(redacted, secret) {
			t.Fatalf("BusinessConfig.String leaked secret %q: %s", secret, redacted)
		}
	}
}

func TestBusinessConfigRejectsStrictJSONAndSecurityDefects(t *testing.T) {
	base := validBusinessJSON()
	cases := []struct {
		name string
		raw  string
	}{
		{"unknown_top_field", strings.Replace(base, `"http_addr"`, `"unknown_flag": true, "http_addr"`, 1)},
		{"case_variant_field", strings.Replace(base, `"http_addr"`, `"HTTP_ADDR"`, 1)},
		{"duplicate_key", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": "a", "client_id": "eventworks-dev",`, 1)},
		{"trailing_token", base + " {}"},
		{"invalid_utf8", base + string([]byte{0xff})},
		{"illegal_whitespace_vtab", "\v" + base},
		{"topic_not_in_allowlist", strings.Replace(base, `"destination_topic": "eventworks.processed.v1"`, `"destination_topic": "eventworks.unlisted.v1"`, 1)},
		{"sasl_plain_without_tls", strings.Replace(strings.Replace(base, `"require_tls": true,`, `"require_tls": false, "allow_insecure_test_mode": true,`, 2), `"SCRAM-SHA-256"`, `"PLAIN"`, 1)},
		{"pool_headroom_too_small", strings.Replace(base, `"require_tls": true`, `"require_tls": true, "max_conns": 4`, 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := config.ParseBusinessConfigJSON([]byte(tc.raw), "/tmp", nil); err == nil {
				t.Fatalf("%s: expected ParseBusinessConfigJSON to fail", tc.name)
			}
		})
	}
}

func TestKafkaConfigValidation(t *testing.T) {
	k := config.DefaultKafkaConfig()
	k.BootstrapBrokers = []string{"kafka.example.internal:9093"}
	k.AllowedTopics = []string{"eventworks.processed.v1"}
	if err := k.Validate(); err != nil {
		t.Fatalf("valid KafkaConfig failed: %v", err)
	}

	// Plaintext without AllowInsecureTestMode rejected.
	bad := k
	bad.RequireTLS = false
	if err := bad.Validate(); err == nil {
		t.Fatal("expected RequireTLS=false without AllowInsecureTestMode to fail")
	}

	// Both RequireTLS and AllowInsecureTestMode rejected.
	bad = k
	bad.AllowInsecureTestMode = true
	if err := bad.Validate(); err == nil {
		t.Fatal("expected simultaneous RequireTLS and AllowInsecureTestMode to fail")
	}

	// SASL PLAIN over plaintext rejected even in test mode.
	bad = k
	bad.RequireTLS = false
	bad.AllowInsecureTestMode = true
	bad.SASLMechanism = "PLAIN"
	bad.SASLUsername = "u"
	bad.SASLPassword = "p"
	if err := bad.Validate(); err == nil {
		t.Fatal("expected SASL PLAIN without TLS to fail")
	}
}
