package config

import (
	"fmt"
	"net/url"
	"strings"
	"time"
)

const (
	DefaultMigrateConnectTimeout   = 5 * time.Second
	DefaultMigrateLockTimeout      = 5 * time.Second
	DefaultMigrateStatementTimeout = 30 * time.Second
	DefaultMigrateOverallTimeout   = 60 * time.Second
)

// MigrateConfig holds validated configuration for the one-shot `eventworks migrate`
// CLI subcommand (Decision X). It intentionally uses dedicated migrator credentials
// and never falls back to runtime EVENTWORKS_DATABASE_DSN.
type MigrateConfig struct {
	DSN                   string
	RuntimeRole           string
	RequireTLS            bool
	AllowInsecureTestMode bool
	ConnectTimeout        time.Duration
	LockTimeout           time.Duration
	StatementTimeout      time.Duration
	OverallTimeout        time.Duration
}

// String redacts secret-bearing DSN credentials while retaining safe timeout and TLS posture.
func (c MigrateConfig) String() string {
	return fmt.Sprintf(
		"MigrateConfig{DSN:<redacted>, RuntimeRole:%q, RequireTLS:%t, AllowInsecureTestMode:%t, ConnectTimeout:%s, LockTimeout:%s, StatementTimeout:%s, OverallTimeout:%s}",
		c.RuntimeRole,
		c.RequireTLS,
		c.AllowInsecureTestMode,
		c.ConnectTimeout,
		c.LockTimeout,
		c.StatementTimeout,
		c.OverallTimeout,
	)
}

// DefaultMigrateConfig returns the approved candidate timeout defaults and
// fail-closed verified TLS posture for `eventworks migrate`.
func DefaultMigrateConfig() MigrateConfig {
	return MigrateConfig{
		RequireTLS:       true,
		ConnectTimeout:   DefaultMigrateConnectTimeout,
		LockTimeout:      DefaultMigrateLockTimeout,
		StatementTimeout: DefaultMigrateStatementTimeout,
		OverallTimeout:   DefaultMigrateOverallTimeout,
	}
}

// LoadMigrate parses and strictly validates dedicated `eventworks migrate`
// environment variables. Explicit empty/whitespace overrides fail closed.
// It never reads EVENTWORKS_DATABASE_DSN or runtime/Kafka/OIDC credentials.
func LoadMigrate(lookup func(string) (string, bool)) (MigrateConfig, error) {
	cfg := DefaultMigrateConfig()

	dsn, ok := lookup("EVENTWORKS_MIGRATOR_DSN")
	if !ok || strings.TrimSpace(dsn) == "" {
		return MigrateConfig{}, fmt.Errorf("EVENTWORKS_MIGRATOR_DSN is required for migrate (no fallback to runtime DSN)")
	}
	if dsn != strings.TrimSpace(dsn) {
		return MigrateConfig{}, fmt.Errorf("EVENTWORKS_MIGRATOR_DSN must not have leading or trailing whitespace")
	}
	cfg.DSN = dsn

	if role, exists := lookup("EVENTWORKS_RUNTIME_ROLE"); exists {
		if strings.TrimSpace(role) == "" || role != strings.TrimSpace(role) {
			return MigrateConfig{}, fmt.Errorf("EVENTWORKS_RUNTIME_ROLE must be a non-empty PostgreSQL identifier without surrounding whitespace")
		}
		cfg.RuntimeRole = role
	}

	if v, exists := lookup("EVENTWORKS_MIGRATE_REQUIRE_TLS"); exists {
		parsed, err := parseStrictBoolEnv("EVENTWORKS_MIGRATE_REQUIRE_TLS", v)
		if err != nil {
			return MigrateConfig{}, err
		}
		cfg.RequireTLS = parsed
	}

	if v, exists := lookup("EVENTWORKS_MIGRATE_ALLOW_INSECURE_TEST_MODE"); exists {
		parsed, err := parseStrictBoolEnv("EVENTWORKS_MIGRATE_ALLOW_INSECURE_TEST_MODE", v)
		if err != nil {
			return MigrateConfig{}, err
		}
		cfg.AllowInsecureTestMode = parsed
	}

	if v, exists := lookup("EVENTWORKS_MIGRATE_CONNECT_TIMEOUT"); exists {
		d, err := parseStrictDurationEnv("EVENTWORKS_MIGRATE_CONNECT_TIMEOUT", v)
		if err != nil {
			return MigrateConfig{}, err
		}
		cfg.ConnectTimeout = d
	}
	if v, exists := lookup("EVENTWORKS_MIGRATE_LOCK_TIMEOUT"); exists {
		d, err := parseStrictDurationEnv("EVENTWORKS_MIGRATE_LOCK_TIMEOUT", v)
		if err != nil {
			return MigrateConfig{}, err
		}
		cfg.LockTimeout = d
	}
	if v, exists := lookup("EVENTWORKS_MIGRATE_STATEMENT_TIMEOUT"); exists {
		d, err := parseStrictDurationEnv("EVENTWORKS_MIGRATE_STATEMENT_TIMEOUT", v)
		if err != nil {
			return MigrateConfig{}, err
		}
		cfg.StatementTimeout = d
	}
	if v, exists := lookup("EVENTWORKS_MIGRATE_TIMEOUT"); exists {
		d, err := parseStrictDurationEnv("EVENTWORKS_MIGRATE_TIMEOUT", v)
		if err != nil {
			return MigrateConfig{}, err
		}
		cfg.OverallTimeout = d
	}

	if err := cfg.Validate(); err != nil {
		return MigrateConfig{}, err
	}
	return cfg, nil
}

// Validate checks DSN syntax, TLS posture, runtime role syntax, and bounded
// timeout relationships.
func (c MigrateConfig) Validate() error {
	if strings.TrimSpace(c.DSN) == "" {
		return fmt.Errorf("EVENTWORKS_MIGRATOR_DSN is required")
	}
	if c.RequireTLS && c.AllowInsecureTestMode {
		return fmt.Errorf("migrate config cannot require TLS and allow insecure test mode simultaneously")
	}
	u, err := url.Parse(c.DSN)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || strings.TrimSpace(u.Host) == "" {
		return fmt.Errorf("EVENTWORKS_MIGRATOR_DSN must be a valid postgres:// URI with host")
	}
	sslVals := u.Query()["sslmode"]
	if len(sslVals) > 1 {
		return fmt.Errorf("EVENTWORKS_MIGRATOR_DSN contains ambiguous duplicate sslmode parameters")
	}
	sslMode := ""
	if len(sslVals) == 1 {
		sslMode = strings.ToLower(strings.TrimSpace(sslVals[0]))
	}
	if c.RequireTLS {
		if sslMode != "verify-full" {
			return fmt.Errorf("EVENTWORKS_MIGRATE_REQUIRE_TLS=true demands sslmode=verify-full in EVENTWORKS_MIGRATOR_DSN")
		}
	} else if !c.AllowInsecureTestMode {
		return fmt.Errorf("disabling EVENTWORKS_MIGRATE_REQUIRE_TLS requires explicit EVENTWORKS_MIGRATE_ALLOW_INSECURE_TEST_MODE=true for isolated tests")
	}

	if c.RuntimeRole != "" {
		if !isSafeRuntimeRoleIdentifier(c.RuntimeRole) {
			return fmt.Errorf("EVENTWORKS_RUNTIME_ROLE %q is not a valid lowercase PostgreSQL identifier", c.RuntimeRole)
		}
		if isForbiddenRuntimeRoleName(c.RuntimeRole) {
			return fmt.Errorf("EVENTWORKS_RUNTIME_ROLE %q is a forbidden privileged or public role", c.RuntimeRole)
		}
	}

	if c.ConnectTimeout < 100*time.Millisecond || c.ConnectTimeout > 60*time.Second {
		return fmt.Errorf("EVENTWORKS_MIGRATE_CONNECT_TIMEOUT must be between 100ms and 60s")
	}
	if c.LockTimeout < 100*time.Millisecond || c.LockTimeout > 60*time.Second {
		return fmt.Errorf("EVENTWORKS_MIGRATE_LOCK_TIMEOUT must be between 100ms and 60s")
	}
	if c.StatementTimeout < 100*time.Millisecond || c.StatementTimeout > 5*time.Minute {
		return fmt.Errorf("EVENTWORKS_MIGRATE_STATEMENT_TIMEOUT must be between 100ms and 5m")
	}
	if c.OverallTimeout < 1*time.Second || c.OverallTimeout > 10*time.Minute {
		return fmt.Errorf("EVENTWORKS_MIGRATE_TIMEOUT must be between 1s and 10m")
	}
	if c.ConnectTimeout >= c.OverallTimeout {
		return fmt.Errorf("EVENTWORKS_MIGRATE_CONNECT_TIMEOUT (%s) must be strictly less than EVENTWORKS_MIGRATE_TIMEOUT (%s)", c.ConnectTimeout, c.OverallTimeout)
	}
	if c.LockTimeout > c.StatementTimeout {
		return fmt.Errorf("EVENTWORKS_MIGRATE_LOCK_TIMEOUT (%s) must be <= EVENTWORKS_MIGRATE_STATEMENT_TIMEOUT (%s)", c.LockTimeout, c.StatementTimeout)
	}
	if c.StatementTimeout > c.OverallTimeout {
		return fmt.Errorf("EVENTWORKS_MIGRATE_STATEMENT_TIMEOUT (%s) must be <= EVENTWORKS_MIGRATE_TIMEOUT (%s)", c.StatementTimeout, c.OverallTimeout)
	}
	if c.ConnectTimeout+c.LockTimeout > c.OverallTimeout {
		return fmt.Errorf("EVENTWORKS_MIGRATE_CONNECT_TIMEOUT + EVENTWORKS_MIGRATE_LOCK_TIMEOUT (%s) must be <= EVENTWORKS_MIGRATE_TIMEOUT (%s)", c.ConnectTimeout+c.LockTimeout, c.OverallTimeout)
	}
	return nil
}

func parseStrictBoolEnv(name, raw string) (bool, error) {
	if raw == "" || raw != strings.TrimSpace(raw) {
		return false, fmt.Errorf("%s must be \"true\" or \"false\" without surrounding whitespace", name)
	}
	switch strings.ToLower(raw) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("%s must be \"true\" or \"false\"", name)
	}
}

func parseStrictDurationEnv(name, raw string) (time.Duration, error) {
	if raw == "" || raw != strings.TrimSpace(raw) {
		return 0, fmt.Errorf("%s must be an explicit Go duration (e.g. 5s) without surrounding whitespace", name)
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive explicit duration (e.g. 5s, 30s)", name)
	}
	return d, nil
}

func isSafeRuntimeRoleIdentifier(id string) bool {
	if len(id) == 0 || len(id) > 63 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isLetter := (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func isForbiddenRuntimeRoleName(id string) bool {
	lower := strings.ToLower(id)
	if lower == "public" || lower == "postgres" || lower == "current_user" || lower == "session_user" {
		return true
	}
	return strings.HasPrefix(lower, "pg_")
}
