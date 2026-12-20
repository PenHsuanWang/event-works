package config

import (
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"
)

const (
	// PR04/PR05 Decision L & Q development profile defaults (non-production candidates).
	DefaultDBMaxConns         int32 = 12
	DefaultDBMinConns         int32 = 0
	DefaultDBConnectTimeout         = 5 * time.Second
	DefaultDBOperationTimeout       = 2 * time.Second
	DefaultDBLockTimeout            = 1 * time.Second
	DefaultDBStatementTimeout       = 2 * time.Second
	DefaultDBMaxConnLifetime        = 30 * time.Minute
	DefaultDBMaxConnIdleTime        = 5 * time.Minute

	DefaultWorkerSlots                int   = 4
	DefaultClaimBatchSize             int   = 4
	DefaultPollInterval                     = 250 * time.Millisecond
	DefaultAttemptTimeout                   = 10 * time.Second
	DefaultLeaseDuration                    = 30 * time.Second
	DefaultRenewalInterval                  = 5 * time.Second
	DefaultReapInterval                     = 5 * time.Second
	DefaultReapBatchSize              int   = 32
	DefaultMaxProcessingAttempts      int   = 3
	DefaultProcessingDeadline               = 120 * time.Second
	DefaultRelaySlots                 int   = 2
	DefaultRelayClaimBatchSize        int   = 2
	DefaultPublishDeliveryTimeout           = 10 * time.Second
	DefaultPublicationLeaseDuration         = 30 * time.Second
	DefaultPublicationRenewalInterval       = 5 * time.Second
	DefaultMaxPublicationAttempts     int   = 5
	DefaultPublicationDeadline              = 600 * time.Second
	DefaultShutdownTimeout                  = 25 * time.Second
	DefaultRetryBaseDelay                   = 1 * time.Second
	DefaultRetryMaxDelay                    = 30 * time.Second
	DefaultMaxActiveJobs              int64 = 1000
	DefaultMaxLogicalBytes            int64 = 512 << 20 // 512 MiB
	DefaultMaxResultBytes             int64 = 131072    // 128 KiB
	DefaultMaxEventValueBytes         int64 = 262144    // 256 KiB

	// Safe configuration ceilings.
	MaxAllowedDBConns            int32 = 100
	MaxAllowedWorkerSlots        int   = 64
	MaxAllowedRelaySlots         int   = 64
	MaxAllowedReapBatchSize      int   = 500
	MaxAllowedProcessingAttempt  int   = 20
	MaxAllowedPublicationAttempt int   = 20
	MaxAllowedActiveJobs         int64 = 1_000_000
	MaxAllowedLogicalBytes       int64 = 1 << 40 // 1 TiB logical cap ceiling
	MaxAllowedResultBytes        int64 = 10 << 20
	MaxAllowedEventValueBytes    int64 = 10 << 20
)

// PostgresConfig holds bounded PostgreSQL pool and timeout configuration.
// Foundation HTTP startup does not require PostgresConfig when business runtime is disabled.
type PostgresConfig struct {
	DSN                   string
	MaxConns              int32
	MinConns              int32
	ConnectTimeout        time.Duration
	OperationTimeout      time.Duration
	LockTimeout           time.Duration
	StatementTimeout      time.Duration
	MaxConnLifetime       time.Duration
	MaxConnIdleTime       time.Duration
	RequireTLS            bool
	AllowInsecureTestMode bool
}

// DefaultPostgresConfig returns safe Decision L development defaults with TLS required.
func DefaultPostgresConfig() PostgresConfig {
	return PostgresConfig{
		MaxConns:         DefaultDBMaxConns,
		MinConns:         DefaultDBMinConns,
		ConnectTimeout:   DefaultDBConnectTimeout,
		OperationTimeout: DefaultDBOperationTimeout,
		LockTimeout:      DefaultDBLockTimeout,
		StatementTimeout: DefaultDBStatementTimeout,
		MaxConnLifetime:  DefaultDBMaxConnLifetime,
		MaxConnIdleTime:  DefaultDBMaxConnIdleTime,
		RequireTLS:       true,
	}
}

// String redacts DSN credentials so config formatting never leaks passwords.
func (c PostgresConfig) String() string {
	return fmt.Sprintf("PostgresConfig{DSN:[REDACTED], MaxConns:%d, MinConns:%d, OperationTimeout:%s, RequireTLS:%t}",
		c.MaxConns, c.MinConns, c.OperationTimeout, c.RequireTLS)
}

// Validate enforces explicit DSN, TLS policy, bounded pool sizing, and positive timeouts.
func (c PostgresConfig) Validate() error {
	if strings.TrimSpace(c.DSN) == "" {
		return fmt.Errorf("PostgresConfig.DSN must be non-empty")
	}
	if err := validatePostgresDSNPolicy(c.DSN, c.RequireTLS, c.AllowInsecureTestMode); err != nil {
		return err
	}
	if c.MaxConns < 1 || c.MaxConns > MaxAllowedDBConns {
		return fmt.Errorf("PostgresConfig.MaxConns must be between 1 and %d", MaxAllowedDBConns)
	}
	if c.MinConns < 0 || c.MinConns > c.MaxConns {
		return fmt.Errorf("PostgresConfig.MinConns must be between 0 and MaxConns (%d)", c.MaxConns)
	}
	if c.ConnectTimeout < 100*time.Millisecond || c.ConnectTimeout > 60*time.Second {
		return fmt.Errorf("PostgresConfig.ConnectTimeout must be between 100ms and 60s")
	}
	if c.OperationTimeout < 100*time.Millisecond || c.OperationTimeout > 60*time.Second {
		return fmt.Errorf("PostgresConfig.OperationTimeout must be between 100ms and 60s")
	}
	if c.LockTimeout < 50*time.Millisecond || c.LockTimeout > c.OperationTimeout {
		return fmt.Errorf("PostgresConfig.LockTimeout must be between 50ms and OperationTimeout")
	}
	if c.StatementTimeout < 100*time.Millisecond || c.StatementTimeout > c.OperationTimeout {
		return fmt.Errorf("PostgresConfig.StatementTimeout must be between 100ms and OperationTimeout")
	}
	if c.MaxConnLifetime < time.Minute || c.MaxConnLifetime > 24*time.Hour {
		return fmt.Errorf("PostgresConfig.MaxConnLifetime must be between 1m and 24h")
	}
	if c.MaxConnIdleTime < 10*time.Second || c.MaxConnIdleTime > c.MaxConnLifetime {
		return fmt.Errorf("PostgresConfig.MaxConnIdleTime must be between 10s and MaxConnLifetime")
	}
	return nil
}

func validatePostgresDSNPolicy(dsn string, requireTLS, allowInsecureTest bool) error {
	if requireTLS && allowInsecureTest {
		return fmt.Errorf("PostgresConfig cannot simultaneously require TLS and allow insecure test mode")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" {
		return fmt.Errorf("PostgresConfig.DSN must be a valid postgres:// or postgresql:// URI")
	}
	q := u.Query()
	sslVals := q["sslmode"]
	if len(sslVals) > 1 {
		return fmt.Errorf("PostgresConfig.DSN contains ambiguous duplicate sslmode parameters")
	}
	sslMode := ""
	if len(sslVals) == 1 {
		sslMode = strings.ToLower(strings.TrimSpace(sslVals[0]))
	}
	if requireTLS {
		// F04: Governed remote PostgreSQL connections require full certificate and hostname verification.
		if sslMode != "verify-full" {
			return fmt.Errorf("PostgresConfig requires sslmode=verify-full when RequireTLS is true")
		}
		return nil
	}
	if !allowInsecureTest {
		return fmt.Errorf("PostgresConfig insecure mode requires explicit AllowInsecureTestMode=true")
	}
	return nil
}

// DurableRuntimeConfig holds Decision L & Q worker, relay, lease, retry, shutdown,
// and logical capacity settings for durable processing and outbox publication.
type DurableRuntimeConfig struct {
	Postgres                   PostgresConfig
	WorkerSlots                int
	ClaimBatchSize             int
	PollInterval               time.Duration
	AttemptTimeout             time.Duration
	LeaseDuration              time.Duration
	RenewalInterval            time.Duration
	ReapInterval               time.Duration
	ReapBatchSize              int
	MaxProcessingAttempts      int
	ProcessingDeadline         time.Duration
	RelaySlots                 int
	RelayClaimBatchSize        int
	PublishDeliveryTimeout     time.Duration
	PublicationLeaseDuration   time.Duration
	PublicationRenewalInterval time.Duration
	MaxPublicationAttempts     int
	PublicationDeadline        time.Duration
	ShutdownTimeout            time.Duration
	RetryBaseDelay             time.Duration
	RetryMaxDelay              time.Duration
	MaxActiveJobs              int64
	MaxLogicalBytes            int64
	MaxResultBytes             int64
	MaxEventValueBytes         int64
}

// DefaultDurableRuntimeConfig returns the approved Decision L & Q development defaults.
func DefaultDurableRuntimeConfig() DurableRuntimeConfig {
	return DurableRuntimeConfig{
		Postgres:                   DefaultPostgresConfig(),
		WorkerSlots:                DefaultWorkerSlots,
		ClaimBatchSize:             DefaultClaimBatchSize,
		PollInterval:               DefaultPollInterval,
		AttemptTimeout:             DefaultAttemptTimeout,
		LeaseDuration:              DefaultLeaseDuration,
		RenewalInterval:            DefaultRenewalInterval,
		ReapInterval:               DefaultReapInterval,
		ReapBatchSize:              DefaultReapBatchSize,
		MaxProcessingAttempts:      DefaultMaxProcessingAttempts,
		ProcessingDeadline:         DefaultProcessingDeadline,
		RelaySlots:                 DefaultRelaySlots,
		RelayClaimBatchSize:        DefaultRelayClaimBatchSize,
		PublishDeliveryTimeout:     DefaultPublishDeliveryTimeout,
		PublicationLeaseDuration:   DefaultPublicationLeaseDuration,
		PublicationRenewalInterval: DefaultPublicationRenewalInterval,
		MaxPublicationAttempts:     DefaultMaxPublicationAttempts,
		PublicationDeadline:        DefaultPublicationDeadline,
		ShutdownTimeout:            DefaultShutdownTimeout,
		RetryBaseDelay:             DefaultRetryBaseDelay,
		RetryMaxDelay:              DefaultRetryMaxDelay,
		MaxActiveJobs:              DefaultMaxActiveJobs,
		MaxLogicalBytes:            DefaultMaxLogicalBytes,
		MaxResultBytes:             DefaultMaxResultBytes,
		MaxEventValueBytes:         DefaultMaxEventValueBytes,
	}
}

// Validate checks individual bounds and all cross-field safety invariants
// (lease/renewal/operation timeout ratios, batch<=slots, retry ordering, overflow-safe byte ceilings).
func (c DurableRuntimeConfig) Validate() error {
	if err := c.Postgres.Validate(); err != nil {
		return err
	}
	if c.WorkerSlots < 1 || c.WorkerSlots > MaxAllowedWorkerSlots {
		return fmt.Errorf("WorkerSlots must be between 1 and %d", MaxAllowedWorkerSlots)
	}
	if c.ClaimBatchSize < 1 || c.ClaimBatchSize > c.WorkerSlots {
		return fmt.Errorf("ClaimBatchSize must be between 1 and WorkerSlots (%d)", c.WorkerSlots)
	}
	if c.PollInterval < 10*time.Millisecond || c.PollInterval > 30*time.Second {
		return fmt.Errorf("PollInterval must be between 10ms and 30s")
	}
	if c.AttemptTimeout < 100*time.Millisecond || c.AttemptTimeout > 10*time.Minute {
		return fmt.Errorf("AttemptTimeout must be between 100ms and 10m")
	}
	if c.RenewalInterval <= c.Postgres.OperationTimeout || c.RenewalInterval > 10*time.Minute {
		return fmt.Errorf("RenewalInterval (%s) must exceed Postgres.OperationTimeout (%s) and be <= 10m", c.RenewalInterval, c.Postgres.OperationTimeout)
	}
	if c.LeaseDuration < 3*c.RenewalInterval || c.LeaseDuration > 30*time.Minute {
		return fmt.Errorf("LeaseDuration (%s) must be at least 3x RenewalInterval (%s) and <= 30m", c.LeaseDuration, c.RenewalInterval)
	}
	if c.ReapInterval < 100*time.Millisecond || c.ReapInterval > 10*time.Minute {
		return fmt.Errorf("ReapInterval must be between 100ms and 10m")
	}
	if c.ReapBatchSize < 1 || c.ReapBatchSize > MaxAllowedReapBatchSize {
		return fmt.Errorf("ReapBatchSize must be between 1 and %d", MaxAllowedReapBatchSize)
	}
	if c.MaxProcessingAttempts < 1 || c.MaxProcessingAttempts > MaxAllowedProcessingAttempt {
		return fmt.Errorf("MaxProcessingAttempts must be between 1 and %d", MaxAllowedProcessingAttempt)
	}
	if c.ProcessingDeadline < c.AttemptTimeout || c.ProcessingDeadline > 24*time.Hour {
		return fmt.Errorf("ProcessingDeadline (%s) must be >= AttemptTimeout (%s) and <= 24h", c.ProcessingDeadline, c.AttemptTimeout)
	}
	if c.RelaySlots < 1 || c.RelaySlots > MaxAllowedRelaySlots {
		return fmt.Errorf("RelaySlots must be between 1 and %d", MaxAllowedRelaySlots)
	}
	if c.RelayClaimBatchSize < 1 || c.RelayClaimBatchSize > c.RelaySlots {
		return fmt.Errorf("RelayClaimBatchSize must be between 1 and RelaySlots (%d)", c.RelaySlots)
	}
	if c.PublishDeliveryTimeout < 100*time.Millisecond || c.PublishDeliveryTimeout > 10*time.Minute {
		return fmt.Errorf("PublishDeliveryTimeout must be between 100ms and 10m")
	}
	if c.PublicationRenewalInterval <= c.Postgres.OperationTimeout || c.PublicationRenewalInterval > 10*time.Minute {
		return fmt.Errorf("PublicationRenewalInterval (%s) must exceed Postgres.OperationTimeout (%s) and be <= 10m", c.PublicationRenewalInterval, c.Postgres.OperationTimeout)
	}
	if c.PublicationLeaseDuration < 3*c.PublicationRenewalInterval || c.PublicationLeaseDuration > 30*time.Minute {
		return fmt.Errorf("PublicationLeaseDuration (%s) must be at least 3x PublicationRenewalInterval (%s) and <= 30m", c.PublicationLeaseDuration, c.PublicationRenewalInterval)
	}
	if c.MaxPublicationAttempts < 1 || c.MaxPublicationAttempts > MaxAllowedPublicationAttempt {
		return fmt.Errorf("MaxPublicationAttempts must be between 1 and %d", MaxAllowedPublicationAttempt)
	}
	if c.PublicationDeadline < c.PublishDeliveryTimeout || c.PublicationDeadline > 24*time.Hour {
		return fmt.Errorf("PublicationDeadline (%s) must be >= PublishDeliveryTimeout (%s) and <= 24h", c.PublicationDeadline, c.PublishDeliveryTimeout)
	}
	if c.ShutdownTimeout < 5*time.Second || c.ShutdownTimeout > 120*time.Second || c.ShutdownTimeout <= c.Postgres.OperationTimeout {
		return fmt.Errorf("ShutdownTimeout must be between 5s and 120s and exceed Postgres.OperationTimeout")
	}
	// Combined concurrency DB pool headroom check (Decision Q):
	// active workers + active relays + HTTP/reaper baseline headroom must fit in MaxConns.
	minRequiredConns := c.WorkerSlots + c.RelaySlots + 2
	if int(c.Postgres.MaxConns) < minRequiredConns {
		return fmt.Errorf("Postgres.MaxConns (%d) must be >= WorkerSlots (%d) + RelaySlots (%d) + 2 headroom (%d)",
			c.Postgres.MaxConns, c.WorkerSlots, c.RelaySlots, minRequiredConns)
	}
	if c.RetryBaseDelay < 10*time.Millisecond || c.RetryBaseDelay > 5*time.Minute {
		return fmt.Errorf("RetryBaseDelay must be between 10ms and 5m")
	}
	if c.RetryMaxDelay < c.RetryBaseDelay || c.RetryMaxDelay > 1*time.Hour {
		return fmt.Errorf("RetryMaxDelay (%s) must be >= RetryBaseDelay (%s) and <= 1h", c.RetryMaxDelay, c.RetryBaseDelay)
	}
	if c.MaxActiveJobs < 1 || c.MaxActiveJobs > MaxAllowedActiveJobs {
		return fmt.Errorf("MaxActiveJobs must be between 1 and %d", MaxAllowedActiveJobs)
	}
	if c.MaxResultBytes < 1 || c.MaxResultBytes > MaxAllowedResultBytes {
		return fmt.Errorf("MaxResultBytes must be between 1 and %d", MaxAllowedResultBytes)
	}
	if c.MaxEventValueBytes < c.MaxResultBytes || c.MaxEventValueBytes > MaxAllowedEventValueBytes {
		return fmt.Errorf("MaxEventValueBytes must be between MaxResultBytes (%d) and %d", c.MaxResultBytes, MaxAllowedEventValueBytes)
	}
	if c.MaxResultBytes > math.MaxInt64-c.MaxEventValueBytes {
		return fmt.Errorf("reserved bytes calculation overflows int64")
	}
	minLogical := c.MaxResultBytes + c.MaxEventValueBytes
	if c.MaxLogicalBytes < minLogical || c.MaxLogicalBytes > MaxAllowedLogicalBytes {
		return fmt.Errorf("MaxLogicalBytes must be between %d and %d", minLogical, MaxAllowedLogicalBytes)
	}
	return nil
}
