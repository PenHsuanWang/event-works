package config

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	// MaxBusinessConfigFileBytes caps EVENTWORKS_CONFIG_FILE size at 1 MiB.
	MaxBusinessConfigFileBytes int64 = 1 << 20
	// MaxLocalSchemaFileBytes caps each local JSON schema file at 256 KiB.
	MaxLocalSchemaFileBytes int64 = 256 << 10
	// MaxConfiguredPipelines caps pipelines loaded from a single config file.
	MaxConfiguredPipelines = 128
)

// AuthzGrantConfig defines one server-owned role or scope authorization grant.
type AuthzGrantConfig struct {
	Capabilities      []string
	AllowedPipelines  []string
	AllowAllPipelines bool
}

// AuthzConfig defines server-owned deny-by-default role and scope mappings.
type AuthzConfig struct {
	Roles  map[string]AuthzGrantConfig
	Scopes map[string]AuthzGrantConfig
}

// PipelineConfig defines one configured pipeline revision and activation entry.
type PipelineConfig struct {
	ID                     string
	Revision               string
	Enabled                bool
	ProcessorID            string
	ProcessorVersion       string
	InputSchemaID          string
	InputSchemaFile        string
	OutputSchemaID         string
	OutputSchemaFile       string
	AdditionalSchemaFiles  map[string]string
	DestinationTopic       string
	PartitionKeyMode       string
	PartitionKeyField      string
	EventType              string
	MaxProcessingAttempts  int
	ProcessingDeadline     time.Duration
	MaxPublicationAttempts int
	PublicationDeadline    time.Duration
	MaxResultBytes         int64
	MaxEventValueBytes     int64
}

// BusinessConfig holds the complete validated configuration required only when
// EVENTWORKS_BUSINESS_ENABLED=true. Foundation mode never loads or requires it.
type BusinessConfig struct {
	HTTPAddr       string
	HTTPLimits     HTTPAdmissionLimits
	Auth           JWTAuthConfig
	StaticJWKSFile string
	Authz          AuthzConfig
	Runtime        DurableRuntimeConfig
	Kafka          KafkaConfig
	Pipelines      []PipelineConfig
	BaseDir        string
}

// String redacts all secret-bearing fields so logging never leaks credentials.
func (c BusinessConfig) String() string {
	return fmt.Sprintf(
		"BusinessConfig{HTTPAddr:%q, AuthIssuer:%q, Pipelines:%d, Postgres:%s, Kafka:%s}",
		c.HTTPAddr, c.Auth.Issuer, len(c.Pipelines), c.Runtime.Postgres.String(), c.Kafka.String(),
	)
}

// Validate enforces fail-closed validation across auth, authz, runtime, postgres,
// kafka, and pipeline configuration, including cross-component consistency.
func (c BusinessConfig) Validate() error {
	if err := c.HTTPLimits.Validate(); err != nil {
		return fmt.Errorf("http_limits: %w", err)
	}
	if err := c.Auth.Validate(); err != nil {
		return fmt.Errorf("auth: %w", err)
	}
	if c.Auth.JWKSURL == "" && strings.TrimSpace(c.StaticJWKSFile) == "" {
		return fmt.Errorf("auth requires either jwks_url or static_jwks_file")
	}
	if c.Auth.JWKSURL != "" && strings.TrimSpace(c.StaticJWKSFile) != "" {
		return fmt.Errorf("auth cannot configure both jwks_url and static_jwks_file")
	}
	if len(c.Authz.Roles) == 0 && len(c.Authz.Scopes) == 0 {
		return fmt.Errorf("authz must define at least one role or scope grant")
	}
	if err := c.Runtime.Validate(); err != nil {
		return fmt.Errorf("runtime: %w", err)
	}
	if err := c.Kafka.Validate(); err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	if len(c.Pipelines) == 0 || len(c.Pipelines) > MaxConfiguredPipelines {
		return fmt.Errorf("pipelines must contain 1..%d entries", MaxConfiguredPipelines)
	}
	seenIDs := make(map[string]struct{}, len(c.Pipelines))
	for i, p := range c.Pipelines {
		if strings.TrimSpace(p.ID) == "" || strings.TrimSpace(p.Revision) == "" {
			return fmt.Errorf("pipelines[%d] requires non-empty id and revision", i)
		}
		if _, dup := seenIDs[p.ID]; dup {
			return fmt.Errorf("pipelines contains duplicate pipeline id %q", p.ID)
		}
		seenIDs[p.ID] = struct{}{}
		if strings.TrimSpace(p.ProcessorID) == "" || strings.TrimSpace(p.ProcessorVersion) == "" {
			return fmt.Errorf("pipelines[%d] requires processor_id and processor_version", i)
		}
		if strings.TrimSpace(p.InputSchemaID) == "" || strings.TrimSpace(p.InputSchemaFile) == "" {
			return fmt.Errorf("pipelines[%d] requires input_schema_id and input_schema_file", i)
		}
		if strings.TrimSpace(p.OutputSchemaID) == "" || strings.TrimSpace(p.OutputSchemaFile) == "" {
			return fmt.Errorf("pipelines[%d] requires output_schema_id and output_schema_file", i)
		}
		if !slices.Contains(c.Kafka.AllowedTopics, p.DestinationTopic) {
			return fmt.Errorf("pipelines[%d] destination_topic %q is not in kafka.allowed_topics", i, p.DestinationTopic)
		}
		if strings.TrimSpace(p.EventType) == "" {
			return fmt.Errorf("pipelines[%d] requires non-empty event_type", i)
		}
		if p.MaxResultBytes > c.Runtime.MaxResultBytes || p.MaxEventValueBytes > c.Runtime.MaxEventValueBytes {
			return fmt.Errorf("pipelines[%d] byte limits exceed runtime limits", i)
		}
		if p.MaxEventValueBytes > int64(c.Kafka.MaxRecordBytes) {
			return fmt.Errorf("pipelines[%d] max_event_value_bytes exceeds kafka.max_record_bytes", i)
		}
	}
	return nil
}

// ResolvePath resolves a configured local file path relative to the config file directory.
func (c BusinessConfig) ResolvePath(p string) string {
	if filepath.IsAbs(p) || c.BaseDir == "" {
		return p
	}
	return filepath.Join(c.BaseDir, p)
}

// LoadBusinessConfigFile reads a bounded UTF-8 strict JSON configuration file,
// applies explicit environment variable overrides, and validates all sections.
func LoadBusinessConfigFile(path string, lookup func(string) (string, bool)) (*BusinessConfig, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("EVENTWORKS_CONFIG_FILE must be set when EVENTWORKS_BUSINESS_ENABLED=true")
	}
	raw, err := readBoundedFile(path, MaxBusinessConfigFileBytes)
	if err != nil {
		return nil, fmt.Errorf("read EVENTWORKS_CONFIG_FILE: %w", err)
	}
	absPath, err := filepath.Abs(path)
	if err != nil {
		absPath = path
	}
	baseDir := filepath.Dir(absPath)

	cfg, err := ParseBusinessConfigJSON(raw, baseDir, lookup)
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

// ParseBusinessConfigJSON strictly parses raw UTF-8 JSON bytes into a validated
// BusinessConfig with explicit environment overrides applied.
func ParseBusinessConfigJSON(raw []byte, baseDir string, lookup func(string) (string, bool)) (*BusinessConfig, error) {
	if err := validateStrictConfigJSON(raw); err != nil {
		return nil, err
	}
	root, err := decodeStrictObjectMap(raw, "config", keySet(
		"http_addr", "http_limits", "auth", "authz", "postgres", "kafka", "runtime", "pipelines",
	))
	if err != nil {
		return nil, err
	}

	cfg := &BusinessConfig{
		HTTPLimits: DefaultHTTPAdmissionLimits(),
		Runtime:    DefaultDurableRuntimeConfig(),
		Kafka:      DefaultKafkaConfig(),
		BaseDir:    baseDir,
	}

	if v, ok, err := decodeStringField(root, "http_addr"); err != nil {
		return nil, err
	} else if ok {
		cfg.HTTPAddr = v
	}

	if rawLimits, ok := root["http_limits"]; ok {
		if err := parseHTTPLimits(rawLimits, &cfg.HTTPLimits); err != nil {
			return nil, err
		}
	}

	rawAuth, ok := root["auth"]
	if !ok {
		return nil, fmt.Errorf("config requires \"auth\" object")
	}
	if err := parseAuthSection(rawAuth, &cfg.Auth, &cfg.StaticJWKSFile); err != nil {
		return nil, err
	}

	rawAuthz, ok := root["authz"]
	if !ok {
		return nil, fmt.Errorf("config requires \"authz\" object")
	}
	if err := parseAuthzSection(rawAuthz, &cfg.Authz); err != nil {
		return nil, err
	}

	if rawPG, ok := root["postgres"]; ok {
		if err := parsePostgresSection(rawPG, &cfg.Runtime.Postgres); err != nil {
			return nil, err
		}
	}
	if rawKafka, ok := root["kafka"]; ok {
		if err := parseKafkaSection(rawKafka, &cfg.Kafka); err != nil {
			return nil, err
		}
	}
	if rawRT, ok := root["runtime"]; ok {
		if err := parseRuntimeSection(rawRT, &cfg.Runtime); err != nil {
			return nil, err
		}
	}

	rawPipelines, ok := root["pipelines"]
	if !ok {
		return nil, fmt.Errorf("config requires \"pipelines\" array")
	}
	if err := parsePipelinesSection(rawPipelines, cfg.Runtime, &cfg.Pipelines); err != nil {
		return nil, err
	}

	// Explicit documented environment overrides (precedence: env > file > defaults).
	if lookup != nil {
		if v, ok := lookup("EVENTWORKS_HTTP_ADDR"); ok {
			cfg.HTTPAddr = v
		}
		if v, ok := lookup("EVENTWORKS_DATABASE_DSN"); ok {
			cfg.Runtime.Postgres.DSN = v
		}
		if v, ok := lookup("EVENTWORKS_KAFKA_BOOTSTRAP_SERVERS"); ok {
			parts := strings.Split(v, ",")
			var brokers []string
			for _, p := range parts {
				t := strings.TrimSpace(p)
				if t != "" {
					brokers = append(brokers, t)
				}
			}
			cfg.Kafka.BootstrapBrokers = brokers
		}
		if v, ok := lookup("EVENTWORKS_KAFKA_CLIENT_ID"); ok {
			cfg.Kafka.ClientID = v
		}
		if v, ok := lookup("EVENTWORKS_KAFKA_SASL_USERNAME"); ok {
			cfg.Kafka.SASLUsername = v
		}
		if v, ok := lookup("EVENTWORKS_KAFKA_SASL_PASSWORD"); ok {
			cfg.Kafka.SASLPassword = v
		}
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func parseHTTPLimits(raw []byte, dst *HTTPAdmissionLimits) error {
	m, err := decodeStrictObjectMap(raw, "http_limits", keySet(
		"max_body_bytes", "max_payload_bytes", "max_json_depth", "max_auth_header_bytes",
	))
	if err != nil {
		return err
	}
	if v, ok, err := decodeInt64Field(m, "max_body_bytes"); err != nil {
		return err
	} else if ok {
		dst.MaxBodyBytes = v
	}
	if v, ok, err := decodeInt64Field(m, "max_payload_bytes"); err != nil {
		return err
	} else if ok {
		dst.MaxPayloadBytes = v
	}
	if v, ok, err := decodeInt64Field(m, "max_json_depth"); err != nil {
		return err
	} else if ok {
		dst.MaxJSONDepth = int(v)
	}
	if v, ok, err := decodeInt64Field(m, "max_auth_header_bytes"); err != nil {
		return err
	} else if ok {
		dst.MaxAuthHeaderBytes = int(v)
	}
	return nil
}

func parseAuthSection(raw []byte, dst *JWTAuthConfig, staticFile *string) error {
	m, err := decodeStrictObjectMap(raw, "auth", keySet(
		"issuer", "audience", "allowed_algorithms", "allowed_types",
		"clock_skew_seconds", "roles_claim", "scopes_claim",
		"jwks_url", "jwks_timeout_seconds", "jwks_cache_ttl_seconds",
		"jwks_min_refresh_seconds", "jwks_max_response_bytes", "static_jwks_file",
	))
	if err != nil {
		return err
	}
	dst.ClockSkew = DefaultMaxClockSkew
	dst.JWKSTimeout = DefaultJWKSTimeout
	dst.JWKSCacheTTL = DefaultJWKSCacheTTL
	dst.JWKSMinRefreshInterval = DefaultJWKSMinRefreshInterval
	dst.JWKSMaxResponseBytes = DefaultJWKSMaxResponseBytes

	if v, ok, err := decodeStringField(m, "issuer"); err != nil {
		return err
	} else if ok {
		dst.Issuer = v
	}
	if v, ok, err := decodeStringField(m, "audience"); err != nil {
		return err
	} else if ok {
		dst.Audience = v
	}
	if v, ok, err := decodeStringSliceField(m, "allowed_algorithms"); err != nil {
		return err
	} else if ok {
		dst.AllowedAlgorithms = v
	}
	if v, ok, err := decodeStringSliceField(m, "allowed_types"); err != nil {
		return err
	} else if ok {
		dst.AllowedTypes = v
	}
	if v, ok, err := decodeInt64Field(m, "clock_skew_seconds"); err != nil {
		return err
	} else if ok {
		dst.ClockSkew = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeStringField(m, "roles_claim"); err != nil {
		return err
	} else if ok {
		dst.RolesClaim = v
	}
	if v, ok, err := decodeStringField(m, "scopes_claim"); err != nil {
		return err
	} else if ok {
		dst.ScopesClaim = v
	}
	if v, ok, err := decodeStringField(m, "jwks_url"); err != nil {
		return err
	} else if ok {
		dst.JWKSURL = v
	}
	if v, ok, err := decodeInt64Field(m, "jwks_timeout_seconds"); err != nil {
		return err
	} else if ok {
		dst.JWKSTimeout = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeInt64Field(m, "jwks_cache_ttl_seconds"); err != nil {
		return err
	} else if ok {
		dst.JWKSCacheTTL = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeInt64Field(m, "jwks_min_refresh_seconds"); err != nil {
		return err
	} else if ok {
		dst.JWKSMinRefreshInterval = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeInt64Field(m, "jwks_max_response_bytes"); err != nil {
		return err
	} else if ok {
		dst.JWKSMaxResponseBytes = v
	}
	if v, ok, err := decodeStringField(m, "static_jwks_file"); err != nil {
		return err
	} else if ok {
		*staticFile = v
	}
	return nil
}

func parseAuthzSection(raw []byte, dst *AuthzConfig) error {
	m, err := decodeStrictObjectMap(raw, "authz", keySet("roles", "scopes"))
	if err != nil {
		return err
	}
	if rawRoles, ok := m["roles"]; ok {
		roles, err := parseGrantMap(rawRoles, "authz.roles")
		if err != nil {
			return err
		}
		dst.Roles = roles
	}
	if rawScopes, ok := m["scopes"]; ok {
		scopes, err := parseGrantMap(rawScopes, "authz.scopes")
		if err != nil {
			return err
		}
		dst.Scopes = scopes
	}
	return nil
}

func parseGrantMap(raw []byte, section string) (map[string]AuthzGrantConfig, error) {
	var entries map[string]json.RawMessage
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("%s must be an object: %w", section, err)
	}
	out := make(map[string]AuthzGrantConfig, len(entries))
	for name, gRaw := range entries {
		gm, err := decodeStrictObjectMap(gRaw, section+"."+name, keySet(
			"capabilities", "allowed_pipelines", "allow_all_pipelines",
		))
		if err != nil {
			return nil, err
		}
		var g AuthzGrantConfig
		if v, ok, err := decodeStringSliceField(gm, "capabilities"); err != nil {
			return nil, err
		} else if ok {
			g.Capabilities = v
		}
		if v, ok, err := decodeStringSliceField(gm, "allowed_pipelines"); err != nil {
			return nil, err
		} else if ok {
			g.AllowedPipelines = v
		}
		if v, ok, err := decodeBoolField(gm, "allow_all_pipelines"); err != nil {
			return nil, err
		} else if ok {
			g.AllowAllPipelines = v
		}
		out[name] = g
	}
	return out, nil
}

func parsePostgresSection(raw []byte, dst *PostgresConfig) error {
	m, err := decodeStrictObjectMap(raw, "postgres", keySet(
		"dsn", "max_conns", "min_conns",
		"connect_timeout_seconds", "operation_timeout_seconds",
		"lock_timeout_seconds", "statement_timeout_seconds",
		"require_tls", "allow_insecure_test_mode",
	))
	if err != nil {
		return err
	}
	if v, ok, err := decodeStringField(m, "dsn"); err != nil {
		return err
	} else if ok {
		dst.DSN = v
	}
	if v, ok, err := decodeInt64Field(m, "max_conns"); err != nil {
		return err
	} else if ok {
		dst.MaxConns = int32(v)
	}
	if v, ok, err := decodeInt64Field(m, "min_conns"); err != nil {
		return err
	} else if ok {
		dst.MinConns = int32(v)
	}
	if v, ok, err := decodeInt64Field(m, "connect_timeout_seconds"); err != nil {
		return err
	} else if ok {
		dst.ConnectTimeout = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeInt64Field(m, "operation_timeout_seconds"); err != nil {
		return err
	} else if ok {
		dst.OperationTimeout = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeInt64Field(m, "lock_timeout_seconds"); err != nil {
		return err
	} else if ok {
		dst.LockTimeout = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeInt64Field(m, "statement_timeout_seconds"); err != nil {
		return err
	} else if ok {
		dst.StatementTimeout = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeBoolField(m, "require_tls"); err != nil {
		return err
	} else if ok {
		dst.RequireTLS = v
	}
	if v, ok, err := decodeBoolField(m, "allow_insecure_test_mode"); err != nil {
		return err
	} else if ok {
		dst.AllowInsecureTestMode = v
	}
	return nil
}

func parseKafkaSection(raw []byte, dst *KafkaConfig) error {
	m, err := decodeStrictObjectMap(raw, "kafka", keySet(
		"bootstrap_brokers", "client_id", "allowed_topics",
		"delivery_timeout_seconds", "request_timeout_seconds",
		"max_buffered_records", "max_buffered_bytes", "max_record_bytes",
		"max_client_retries", "require_tls", "allow_insecure_test_mode",
		"tls_ca_file", "tls_client_cert_file", "tls_client_key_file",
		"sasl_mechanism", "sasl_username", "sasl_password",
	))
	if err != nil {
		return err
	}
	if v, ok, err := decodeStringSliceField(m, "bootstrap_brokers"); err != nil {
		return err
	} else if ok {
		dst.BootstrapBrokers = v
	}
	if v, ok, err := decodeStringField(m, "client_id"); err != nil {
		return err
	} else if ok {
		dst.ClientID = v
	}
	if v, ok, err := decodeStringSliceField(m, "allowed_topics"); err != nil {
		return err
	} else if ok {
		dst.AllowedTopics = v
	}
	if v, ok, err := decodeInt64Field(m, "delivery_timeout_seconds"); err != nil {
		return err
	} else if ok {
		dst.DeliveryTimeout = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeInt64Field(m, "request_timeout_seconds"); err != nil {
		return err
	} else if ok {
		dst.RequestTimeout = time.Duration(v) * time.Second
	}
	if v, ok, err := decodeInt64Field(m, "max_buffered_records"); err != nil {
		return err
	} else if ok {
		dst.MaxBufferedRecords = int(v)
	}
	if v, ok, err := decodeInt64Field(m, "max_buffered_bytes"); err != nil {
		return err
	} else if ok {
		dst.MaxBufferedBytes = int(v)
	}
	if v, ok, err := decodeInt64Field(m, "max_record_bytes"); err != nil {
		return err
	} else if ok {
		dst.MaxRecordBytes = int(v)
	}
	if v, ok, err := decodeInt64Field(m, "max_client_retries"); err != nil {
		return err
	} else if ok {
		dst.MaxClientRetries = int(v)
	}
	if v, ok, err := decodeBoolField(m, "require_tls"); err != nil {
		return err
	} else if ok {
		dst.RequireTLS = v
	}
	if v, ok, err := decodeBoolField(m, "allow_insecure_test_mode"); err != nil {
		return err
	} else if ok {
		dst.AllowInsecureTestMode = v
	}
	if v, ok, err := decodeStringField(m, "tls_ca_file"); err != nil {
		return err
	} else if ok {
		dst.TLSCAFile = v
	}
	if v, ok, err := decodeStringField(m, "tls_client_cert_file"); err != nil {
		return err
	} else if ok {
		dst.TLSClientCertFile = v
	}
	if v, ok, err := decodeStringField(m, "tls_client_key_file"); err != nil {
		return err
	} else if ok {
		dst.TLSClientKeyFile = v
	}
	if v, ok, err := decodeStringField(m, "sasl_mechanism"); err != nil {
		return err
	} else if ok {
		dst.SASLMechanism = v
	}
	if v, ok, err := decodeStringField(m, "sasl_username"); err != nil {
		return err
	} else if ok {
		dst.SASLUsername = v
	}
	if v, ok, err := decodeStringField(m, "sasl_password"); err != nil {
		return err
	} else if ok {
		dst.SASLPassword = v
	}
	return nil
}

func parseRuntimeSection(raw []byte, dst *DurableRuntimeConfig) error {
	m, err := decodeStrictObjectMap(raw, "runtime", keySet(
		"worker_slots", "claim_batch_size", "poll_interval_ms",
		"attempt_timeout_seconds", "lease_duration_seconds", "renewal_interval_seconds",
		"reap_interval_seconds", "reap_batch_size",
		"max_processing_attempts", "processing_deadline_seconds",
		"relay_slots", "relay_claim_batch_size",
		"publish_delivery_timeout_seconds", "publication_lease_duration_seconds",
		"publication_renewal_interval_seconds", "max_publication_attempts",
		"publication_deadline_seconds", "shutdown_timeout_seconds",
		"retry_base_delay_ms", "retry_max_delay_ms",
		"max_active_jobs", "max_logical_bytes", "max_result_bytes", "max_event_value_bytes",
	))
	if err != nil {
		return err
	}
	setInt := func(k string, target *int) error {
		if v, ok, err := decodeInt64Field(m, k); err != nil {
			return err
		} else if ok {
			*target = int(v)
		}
		return nil
	}
	setInt64 := func(k string, target *int64) error {
		if v, ok, err := decodeInt64Field(m, k); err != nil {
			return err
		} else if ok {
			*target = v
		}
		return nil
	}
	setDurSec := func(k string, target *time.Duration) error {
		if v, ok, err := decodeInt64Field(m, k); err != nil {
			return err
		} else if ok {
			*target = time.Duration(v) * time.Second
		}
		return nil
	}
	setDurMS := func(k string, target *time.Duration) error {
		if v, ok, err := decodeInt64Field(m, k); err != nil {
			return err
		} else if ok {
			*target = time.Duration(v) * time.Millisecond
		}
		return nil
	}
	for _, fn := range []func() error{
		func() error { return setInt("worker_slots", &dst.WorkerSlots) },
		func() error { return setInt("claim_batch_size", &dst.ClaimBatchSize) },
		func() error { return setDurMS("poll_interval_ms", &dst.PollInterval) },
		func() error { return setDurSec("attempt_timeout_seconds", &dst.AttemptTimeout) },
		func() error { return setDurSec("lease_duration_seconds", &dst.LeaseDuration) },
		func() error { return setDurSec("renewal_interval_seconds", &dst.RenewalInterval) },
		func() error { return setDurSec("reap_interval_seconds", &dst.ReapInterval) },
		func() error { return setInt("reap_batch_size", &dst.ReapBatchSize) },
		func() error { return setInt("max_processing_attempts", &dst.MaxProcessingAttempts) },
		func() error { return setDurSec("processing_deadline_seconds", &dst.ProcessingDeadline) },
		func() error { return setInt("relay_slots", &dst.RelaySlots) },
		func() error { return setInt("relay_claim_batch_size", &dst.RelayClaimBatchSize) },
		func() error { return setDurSec("publish_delivery_timeout_seconds", &dst.PublishDeliveryTimeout) },
		func() error { return setDurSec("publication_lease_duration_seconds", &dst.PublicationLeaseDuration) },
		func() error {
			return setDurSec("publication_renewal_interval_seconds", &dst.PublicationRenewalInterval)
		},
		func() error { return setInt("max_publication_attempts", &dst.MaxPublicationAttempts) },
		func() error { return setDurSec("publication_deadline_seconds", &dst.PublicationDeadline) },
		func() error { return setDurSec("shutdown_timeout_seconds", &dst.ShutdownTimeout) },
		func() error { return setDurMS("retry_base_delay_ms", &dst.RetryBaseDelay) },
		func() error { return setDurMS("retry_max_delay_ms", &dst.RetryMaxDelay) },
		func() error { return setInt64("max_active_jobs", &dst.MaxActiveJobs) },
		func() error { return setInt64("max_logical_bytes", &dst.MaxLogicalBytes) },
		func() error { return setInt64("max_result_bytes", &dst.MaxResultBytes) },
		func() error { return setInt64("max_event_value_bytes", &dst.MaxEventValueBytes) },
	} {
		if err := fn(); err != nil {
			return err
		}
	}
	return nil
}

func parsePipelinesSection(raw []byte, rt DurableRuntimeConfig, dst *[]PipelineConfig) error {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return fmt.Errorf("pipelines must be a JSON array: %w", err)
	}
	allowed := keySet(
		"id", "revision", "enabled", "processor_id", "processor_version",
		"input_schema_id", "input_schema_file", "output_schema_id", "output_schema_file",
		"additional_schemas", "destination_topic", "partition_key_mode", "partition_key_field",
		"event_type", "max_processing_attempts", "processing_deadline_seconds",
		"max_publication_attempts", "publication_deadline_seconds",
		"max_result_bytes", "max_event_value_bytes",
	)
	out := make([]PipelineConfig, 0, len(items))
	for i, item := range items {
		m, err := decodeStrictObjectMap(item, fmt.Sprintf("pipelines[%d]", i), allowed)
		if err != nil {
			return err
		}
		p := PipelineConfig{
			Enabled:                true,
			PartitionKeyMode:       "job_id",
			MaxProcessingAttempts:  rt.MaxProcessingAttempts,
			ProcessingDeadline:     rt.ProcessingDeadline,
			MaxPublicationAttempts: rt.MaxPublicationAttempts,
			PublicationDeadline:    rt.PublicationDeadline,
			MaxResultBytes:         rt.MaxResultBytes,
			MaxEventValueBytes:     rt.MaxEventValueBytes,
		}
		if v, ok, err := decodeStringField(m, "id"); err != nil {
			return err
		} else if ok {
			p.ID = v
		}
		if v, ok, err := decodeStringField(m, "revision"); err != nil {
			return err
		} else if ok {
			p.Revision = v
		}
		if v, ok, err := decodeBoolField(m, "enabled"); err != nil {
			return err
		} else if ok {
			p.Enabled = v
		}
		if v, ok, err := decodeStringField(m, "processor_id"); err != nil {
			return err
		} else if ok {
			p.ProcessorID = v
		}
		if v, ok, err := decodeStringField(m, "processor_version"); err != nil {
			return err
		} else if ok {
			p.ProcessorVersion = v
		}
		if v, ok, err := decodeStringField(m, "input_schema_id"); err != nil {
			return err
		} else if ok {
			p.InputSchemaID = v
		}
		if v, ok, err := decodeStringField(m, "input_schema_file"); err != nil {
			return err
		} else if ok {
			p.InputSchemaFile = v
		}
		if v, ok, err := decodeStringField(m, "output_schema_id"); err != nil {
			return err
		} else if ok {
			p.OutputSchemaID = v
		}
		if v, ok, err := decodeStringField(m, "output_schema_file"); err != nil {
			return err
		} else if ok {
			p.OutputSchemaFile = v
		}
		if v, ok, err := decodeStringMapField(m, "additional_schemas"); err != nil {
			return err
		} else if ok {
			p.AdditionalSchemaFiles = v
		}
		if v, ok, err := decodeStringField(m, "destination_topic"); err != nil {
			return err
		} else if ok {
			p.DestinationTopic = v
		}
		if v, ok, err := decodeStringField(m, "partition_key_mode"); err != nil {
			return err
		} else if ok {
			p.PartitionKeyMode = v
		}
		if v, ok, err := decodeStringField(m, "partition_key_field"); err != nil {
			return err
		} else if ok {
			p.PartitionKeyField = v
		}
		if v, ok, err := decodeStringField(m, "event_type"); err != nil {
			return err
		} else if ok {
			p.EventType = v
		}
		if v, ok, err := decodeInt64Field(m, "max_processing_attempts"); err != nil {
			return err
		} else if ok {
			p.MaxProcessingAttempts = int(v)
		}
		if v, ok, err := decodeInt64Field(m, "processing_deadline_seconds"); err != nil {
			return err
		} else if ok {
			p.ProcessingDeadline = time.Duration(v) * time.Second
		}
		if v, ok, err := decodeInt64Field(m, "max_publication_attempts"); err != nil {
			return err
		} else if ok {
			p.MaxPublicationAttempts = int(v)
		}
		if v, ok, err := decodeInt64Field(m, "publication_deadline_seconds"); err != nil {
			return err
		} else if ok {
			p.PublicationDeadline = time.Duration(v) * time.Second
		}
		if v, ok, err := decodeInt64Field(m, "max_result_bytes"); err != nil {
			return err
		} else if ok {
			p.MaxResultBytes = v
		}
		if v, ok, err := decodeInt64Field(m, "max_event_value_bytes"); err != nil {
			return err
		} else if ok {
			p.MaxEventValueBytes = v
		}
		out = append(out, p)
	}
	*dst = out
	return nil
}

// ReadBoundedFile reads a local file strictly up to maxBytes (rejecting oversized files).
func readBoundedFile(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("file exceeds maximum size %d bytes", maxBytes)
	}
	return raw, nil
}
