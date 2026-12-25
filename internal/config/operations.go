package config

import (
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"
)

const (
	// MinCursorHMACSecretBytes enforces minimum HMAC-SHA256 cursor secret length (Decision T).
	MinCursorHMACSecretBytes = 32
	// MinDiagnosticAuthTokenBytes enforces minimum static diagnostic token length (Decision W).
	MinDiagnosticAuthTokenBytes = 32
)

// OperationsConfig holds validated PR06 operations API & background observation settings.
type OperationsConfig struct {
	CursorHMACSecretEnv  string
	CursorHMACSecret     string
	BacklogProbeInterval time.Duration
	KafkaProbeInterval   time.Duration
}

// DefaultOperationsConfig returns safe PR06 defaults.
func DefaultOperationsConfig() OperationsConfig {
	return OperationsConfig{
		BacklogProbeInterval: 5 * time.Second,
		KafkaProbeInterval:   10 * time.Second,
	}
}

// String redacts secret material so logs never disclose the cursor HMAC secret.
func (c OperationsConfig) String() string {
	return fmt.Sprintf("OperationsConfig{HasCursorSecret:%t, BacklogProbe:%s, KafkaProbe:%s}",
		len(c.CursorHMACSecret) > 0, c.BacklogProbeInterval, c.KafkaProbeInterval)
}

// Validate enforces bounds on OperationsConfig.
func (c OperationsConfig) Validate(requireGovernedSecret bool) error {
	if c.BacklogProbeInterval < 250*time.Millisecond || c.BacklogProbeInterval > 5*time.Minute {
		return fmt.Errorf("operations.backlog_probe_interval must be between 250ms and 5m")
	}
	if c.KafkaProbeInterval < 250*time.Millisecond || c.KafkaProbeInterval > 5*time.Minute {
		return fmt.Errorf("operations.kafka_probe_interval must be between 250ms and 5m")
	}
	if len(c.CursorHMACSecret) > 0 && len(c.CursorHMACSecret) < MinCursorHMACSecretBytes {
		return fmt.Errorf("operations cursor HMAC secret must be at least %d bytes", MinCursorHMACSecretBytes)
	}
	if requireGovernedSecret && len(c.CursorHMACSecret) < MinCursorHMACSecretBytes {
		return fmt.Errorf("governed profile requires operations cursor HMAC secret (>= %d bytes)", MinCursorHMACSecretBytes)
	}
	return nil
}

// TelemetryConfig holds validated PR06 Prometheus & OpenTelemetry export settings (Decision V).
type TelemetryConfig struct {
	BuildVersion          string
	OTLPEndpoint          string
	RequireTLS            bool
	AllowInsecureTestMode bool
	SampleRatio           float64
	MaxQueueSize          int
	MaxExportBatchSize    int
	ExportTimeout         time.Duration
}

// DefaultTelemetryConfig returns approved PR06 development defaults (export disabled when endpoint empty).
func DefaultTelemetryConfig() TelemetryConfig {
	return TelemetryConfig{
		BuildVersion:       "dev",
		RequireTLS:         true,
		SampleRatio:        0.1,
		MaxQueueSize:       2048,
		MaxExportBatchSize: 512,
		ExportTimeout:      3 * time.Second,
	}
}

// String redacts OTLP endpoint host details if sensitive.
func (c TelemetryConfig) String() string {
	return fmt.Sprintf("TelemetryConfig{BuildVersion:%q, OTLPEnabled:%t, RequireTLS:%t, SampleRatio:%g, MaxQueue:%d}",
		c.BuildVersion, strings.TrimSpace(c.OTLPEndpoint) != "", c.RequireTLS, c.SampleRatio, c.MaxQueueSize)
}

// Validate enforces bounded queues, sampling, TLS verification, and no embedded credentials.
func (c TelemetryConfig) Validate() error {
	if len(c.BuildVersion) > 64 {
		return fmt.Errorf("telemetry.build_version must be <= 64 characters")
	}
	if c.SampleRatio < 0 || c.SampleRatio > 1 {
		return fmt.Errorf("telemetry.sample_ratio must be between 0.0 and 1.0")
	}
	if c.MaxQueueSize < 1 || c.MaxQueueSize > 65536 {
		return fmt.Errorf("telemetry.max_queue_size must be between 1 and 65536")
	}
	if c.MaxExportBatchSize < 1 || c.MaxExportBatchSize > c.MaxQueueSize {
		return fmt.Errorf("telemetry.max_export_batch_size must be between 1 and max_queue_size")
	}
	if c.ExportTimeout < 100*time.Millisecond || c.ExportTimeout > 30*time.Second {
		return fmt.Errorf("telemetry.export_timeout must be between 100ms and 30s")
	}
	ep := strings.TrimSpace(c.OTLPEndpoint)
	if ep == "" {
		return nil
	}
	if c.RequireTLS && c.AllowInsecureTestMode {
		return fmt.Errorf("telemetry cannot set both require_tls and allow_insecure_test_mode")
	}
	u, err := url.Parse(ep)
	if err != nil || u.Host == "" {
		return fmt.Errorf("telemetry.otlp_endpoint must be a valid URL")
	}
	if u.User != nil {
		return fmt.Errorf("telemetry.otlp_endpoint must not embed credentials")
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
	case "http":
		if c.RequireTLS || !c.AllowInsecureTestMode {
			return fmt.Errorf("insecure http:// telemetry.otlp_endpoint requires allow_insecure_test_mode=true with require_tls=false")
		}
	default:
		return fmt.Errorf("telemetry.otlp_endpoint scheme must be https (or http in isolated test mode)")
	}
	return nil
}

// DiagnosticsConfig holds validated PR06 separate diagnostic listener settings (Decision W).
// Disabled by default (Addr == ""); EnablePprof defaults strictly to false.
type DiagnosticsConfig struct {
	Addr                         string
	AllowUnauthenticatedLoopback bool
	AuthTokenEnv                 string
	AuthToken                    string
	TLSCertFile                  string
	TLSKeyFile                   string
	EnablePprof                  bool
}

// DefaultDiagnosticsConfig returns safe disabled-by-default diagnostics settings.
func DefaultDiagnosticsConfig() DiagnosticsConfig {
	return DiagnosticsConfig{}
}

// String redacts auth tokens from logs.
func (c DiagnosticsConfig) String() string {
	return fmt.Sprintf("DiagnosticsConfig{Enabled:%t, HasAuthToken:%t, EnablePprof:%t}",
		strings.TrimSpace(c.Addr) != "", len(c.AuthToken) > 0, c.EnablePprof)
}

// Validate enforces Decision W listener protection and pprof access rules.
func (c DiagnosticsConfig) Validate() error {
	addr := strings.TrimSpace(c.Addr)
	if addr == "" {
		if c.EnablePprof {
			return fmt.Errorf("diagnostics.enable_pprof requires diagnostics.addr to be configured")
		}
		return nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("diagnostics.addr must be host:port")
	}
	loopback := isLoopbackDiagnosticHost(host)
	hasToken := len(c.AuthToken) > 0
	if hasToken && len(c.AuthToken) < MinDiagnosticAuthTokenBytes {
		return fmt.Errorf("diagnostics auth token must be at least %d bytes", MinDiagnosticAuthTokenBytes)
	}
	hasTLS := strings.TrimSpace(c.TLSCertFile) != "" || strings.TrimSpace(c.TLSKeyFile) != ""
	if hasTLS && (strings.TrimSpace(c.TLSCertFile) == "" || strings.TrimSpace(c.TLSKeyFile) == "") {
		return fmt.Errorf("diagnostics TLS requires both tls_cert_file and tls_key_file")
	}
	if !loopback {
		if !hasTLS || !hasToken {
			return fmt.Errorf("non-loopback diagnostics listener requires BOTH TLS and a >= %d-byte auth token", MinDiagnosticAuthTokenBytes)
		}
		if c.AllowUnauthenticatedLoopback {
			return fmt.Errorf("diagnostics.allow_unauthenticated_loopback is forbidden on non-loopback addresses")
		}
	} else if !hasToken && !c.AllowUnauthenticatedLoopback {
		return fmt.Errorf("loopback diagnostics listener requires auth token or explicit allow_unauthenticated_loopback=true")
	}
	if c.EnablePprof && !hasToken {
		return fmt.Errorf("diagnostics.enable_pprof requires a >= %d-byte auth token even on loopback", MinDiagnosticAuthTokenBytes)
	}
	return nil
}

func isLoopbackDiagnosticHost(host string) bool {
	h := strings.TrimSpace(strings.ToLower(host))
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func parseOperationsSection(raw []byte, dst *OperationsConfig, lookup func(string) (string, bool)) error {
	m, err := decodeStrictObjectMap(raw, "operations", keySet(
		"cursor_hmac_secret_env", "backlog_probe_interval_ms", "kafka_probe_interval_ms",
	))
	if err != nil {
		return err
	}
	if v, ok, err := decodeStringField(m, "cursor_hmac_secret_env"); err != nil {
		return err
	} else if ok {
		dst.CursorHMACSecretEnv = v
		if lookup != nil && strings.TrimSpace(v) != "" {
			if secretVal, found := lookup(v); found {
				if strings.TrimSpace(secretVal) == "" {
					return fmt.Errorf("operations cursor HMAC secret env var %q must not be empty", v)
				}
				dst.CursorHMACSecret = secretVal
			}
		}
	}
	if v, ok, err := decodeDurationMillis(m, "backlog_probe_interval_ms", 250, 300000); err != nil {
		return err
	} else if ok {
		dst.BacklogProbeInterval = v
	}
	if v, ok, err := decodeDurationMillis(m, "kafka_probe_interval_ms", 250, 300000); err != nil {
		return err
	} else if ok {
		dst.KafkaProbeInterval = v
	}
	return nil
}

func parseTelemetrySection(raw []byte, dst *TelemetryConfig) error {
	m, err := decodeStrictObjectMap(raw, "telemetry", keySet(
		"build_version", "otlp_endpoint", "require_tls", "allow_insecure_test_mode",
		"sample_ratio", "max_queue_size", "max_export_batch_size", "export_timeout_ms",
	))
	if err != nil {
		return err
	}
	if v, ok, err := decodeStringField(m, "build_version"); err != nil {
		return err
	} else if ok {
		dst.BuildVersion = v
	}
	if v, ok, err := decodeStringField(m, "otlp_endpoint"); err != nil {
		return err
	} else if ok {
		dst.OTLPEndpoint = v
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
	if rawRatio, ok := m["sample_ratio"]; ok {
		ratio, err := decodeStrictFloat64(rawRatio, "telemetry.sample_ratio")
		if err != nil {
			return err
		}
		dst.SampleRatio = ratio
	}
	if v, ok, err := decodeIntField(m, "max_queue_size", 1, 65536); err != nil {
		return err
	} else if ok {
		dst.MaxQueueSize = v
	}
	if v, ok, err := decodeIntField(m, "max_export_batch_size", 1, 65536); err != nil {
		return err
	} else if ok {
		dst.MaxExportBatchSize = v
	}
	if v, ok, err := decodeDurationMillis(m, "export_timeout_ms", 100, 30000); err != nil {
		return err
	} else if ok {
		dst.ExportTimeout = v
	}
	return nil
}

func parseDiagnosticsSection(raw []byte, dst *DiagnosticsConfig, lookup func(string) (string, bool)) error {
	m, err := decodeStrictObjectMap(raw, "diagnostics", keySet(
		"addr", "allow_unauthenticated_loopback", "auth_token_env",
		"tls_cert_file", "tls_key_file", "enable_pprof",
	))
	if err != nil {
		return err
	}
	if v, ok, err := decodeStringField(m, "addr"); err != nil {
		return err
	} else if ok {
		dst.Addr = v
	}
	if v, ok, err := decodeBoolField(m, "allow_unauthenticated_loopback"); err != nil {
		return err
	} else if ok {
		dst.AllowUnauthenticatedLoopback = v
	}
	if v, ok, err := decodeStringField(m, "auth_token_env"); err != nil {
		return err
	} else if ok {
		dst.AuthTokenEnv = v
		if lookup != nil && strings.TrimSpace(v) != "" {
			if tok, found := lookup(v); found {
				if strings.TrimSpace(tok) == "" {
					return fmt.Errorf("diagnostics auth token env var %q must not be empty", v)
				}
				dst.AuthToken = tok
			}
		}
	}
	if v, ok, err := decodeStringField(m, "tls_cert_file"); err != nil {
		return err
	} else if ok {
		dst.TLSCertFile = v
	}
	if v, ok, err := decodeStringField(m, "tls_key_file"); err != nil {
		return err
	} else if ok {
		dst.TLSKeyFile = v
	}
	if v, ok, err := decodeBoolField(m, "enable_pprof"); err != nil {
		return err
	} else if ok {
		dst.EnablePprof = v
	}
	return nil
}

func decodeStrictFloat64(raw []byte, field string) (float64, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" || trimmed[0] == '"' || trimmed[0] == '{' || trimmed[0] == '[' || trimmed == "true" || trimmed == "false" {
		return 0, fmt.Errorf("%s must be a JSON number", field)
	}
	var f float64
	if _, err := fmt.Sscanf(trimmed, "%f", &f); err != nil {
		return 0, fmt.Errorf("%s invalid float: %w", field, err)
	}
	return f, nil
}
