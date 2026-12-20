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
  "config_generation": 1,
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
		"EVENTWORKS_CURSOR_HMAC_SECRET":      "sentinel-cursor-hmac-secret-0123456789abcdef",
		"EVENTWORKS_DIAGNOSTICS_AUTH_TOKEN":  "sentinel-diag-auth-token-0123456789abcdef",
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
	// Redaction check (including PR06 cursor HMAC secret and diagnostic auth token).
	redacted := cfg.Business.String()
	for _, secret := range []string{
		"top-secret-db",
		"top-secret-kafka-password",
		"override-secret",
		"sentinel-cursor-hmac-secret",
		"sentinel-diag-auth-token",
	} {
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

	// F07: RequestTimeout must be in [1s, DeliveryTimeout].
	bad = k
	bad.RequestTimeout = k.DeliveryTimeout + 1
	if err := bad.Validate(); err == nil {
		t.Fatal("expected RequestTimeout > DeliveryTimeout to fail")
	}
	bad = k
	bad.RequestTimeout = 500_000_000 // 500ms < 1s
	if err := bad.Validate(); err == nil {
		t.Fatal("expected RequestTimeout < 1s to fail")
	}
}

func TestF06StrictConfigNullTypesOverflowAndEnvOverrides(t *testing.T) {
	base := validBusinessJSON()
	cases := []struct {
		name string
		raw  string
	}{
		{"null_pipeline_enabled", strings.Replace(base, `"enabled": true`, `"enabled": null`, 1)},
		{"null_postgres_require_tls", strings.Replace(base, `"require_tls": true`, `"require_tls": null`, 1)},
		{"null_kafka_require_tls", strings.Replace(base, `"require_tls": true,`, `"require_tls": null,`, 1)},
		{"null_duration_field", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": "eventworks-dev", "delivery_timeout_seconds": null,`, 1)},
		{"null_integer_field", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": "eventworks-dev", "max_buffered_records": null,`, 1)},
		{"null_string_field", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": null,`, 1)},
		{"null_string_slice_element", strings.Replace(base, `["RS256"]`, `["RS256", null]`, 1)},
		{"null_pipelines_array", strings.Replace(base, `"pipelines": [`, `"pipelines": null, "ignored": [`, 1)},
		{"duration_overflow_wrapping_seconds", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": "eventworks-dev", "delivery_timeout_seconds": 1844674408,`, 1)},
		{"duration_huge_int64_overflow", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": "eventworks-dev", "delivery_timeout_seconds": 9223372036854775807,`, 1)},
		{"duration_ms_overflow_wrapping", strings.Replace(base, `"pipelines": [`, `"runtime": {"poll_interval_ms": 9223372036854775}, "pipelines": [`, 1)},
		{"int32_overflow_max_conns", strings.Replace(base, `"require_tls": true`, `"require_tls": true, "max_conns": 4294967308`, 1)},
		{"negative_integer_field", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": "eventworks-dev", "max_client_retries": -1,`, 1)},
		{"float_for_integer_field", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": "eventworks-dev", "max_client_retries": 2.5,`, 1)},
		{"scientific_notation_for_integer", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": "eventworks-dev", "max_client_retries": 1e1,`, 1)},
		{"f07_kafka_delivery_gt_runtime_publish_timeout", strings.Replace(base, `"client_id": "eventworks-dev",`, `"client_id": "eventworks-dev", "delivery_timeout_seconds": 20,`, 1)},
		{"f09_missing_config_generation", strings.Replace(base, `"config_generation": 1,`, ``, 1)},
		{"f09_zero_config_generation", strings.Replace(base, `"config_generation": 1,`, `"config_generation": 0,`, 1)},
		{"f09_null_config_generation", strings.Replace(base, `"config_generation": 1,`, `"config_generation": null,`, 1)},
		{"f09_overflow_config_generation", strings.Replace(base, `"config_generation": 1,`, `"config_generation": 1000000001,`, 1)},
		{"f09_null_allow_revision_rollback", strings.Replace(base, `"config_generation": 1,`, `"config_generation": 1, "allow_revision_rollback": null,`, 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := config.ParseBusinessConfigJSON([]byte(tc.raw), "/tmp", nil); err == nil {
				t.Fatalf("F06/F07 case %s: expected ParseBusinessConfigJSON to fail", tc.name)
			}
		})
	}

	// Invalid/empty env overrides rejected without leaking secrets.
	envCases := []struct {
		name string
		key  string
		val  string
	}{
		{"empty_dsn_override", "EVENTWORKS_DATABASE_DSN", "   "},
		{"empty_brokers_override", "EVENTWORKS_KAFKA_BOOTSTRAP_SERVERS", "kafka:9093, "},
		{"empty_sasl_password_override", "EVENTWORKS_KAFKA_SASL_PASSWORD", ""},
		{"empty_http_addr_override", "EVENTWORKS_HTTP_ADDR", " "},
	}
	for _, tc := range envCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.ParseBusinessConfigJSON([]byte(base), "/tmp", func(k string) (string, bool) {
				if k == tc.key {
					return tc.val, true
				}
				return "", false
			})
			if err == nil {
				t.Fatalf("%s: expected empty override to fail", tc.name)
			}
			if strings.Contains(err.Error(), "top-secret") {
				t.Fatalf("%s: error leaked secret: %v", tc.name, err)
			}
		})
	}
}

func TestDocumentedBusinessConfigExampleIsValid(t *testing.T) {
	examplePath := filepath.Join("..", "..", "docs", "design", "draft", "business-config.example.json")
	cfg, err := config.LoadBusinessConfigFile(examplePath, func(k string) (string, bool) {
		if k == "EVENTWORKS_CURSOR_HMAC_SECRET" {
			return "example-test-cursor-hmac-secret-32bytes!", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("LoadBusinessConfigFile(%s) failed: %v", examplePath, err)
	}
	if len(cfg.Pipelines) != 1 {
		t.Fatalf("pipelines = %d, want 1", len(cfg.Pipelines))
	}
	p := cfg.Pipelines[0]
	for _, rel := range []string{p.InputSchemaFile, p.OutputSchemaFile} {
		resolved := cfg.ResolvePath(rel)
		if _, err := os.Stat(resolved); err != nil {
			t.Fatalf("example schema file %s (resolved %s) missing: %v", rel, resolved, err)
		}
	}
}
