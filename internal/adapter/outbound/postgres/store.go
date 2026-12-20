// Package postgres implements the PostgreSQL 16+ outbound persistence adapter
// for EventWorks durable job admission, immutable pipeline snapshots, fenced
// processing leases, atomic result/outbox storage, and logical capacity tracking.
//
// It is the sole production owner of github.com/jackc/pgx/v5.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/PenHsuanWang/event-works/internal/application"
)

const (
	// CurrentSchemaVersion is the expected eventworks.schema_migrations version for EW-PR06 (Migration 0005).
	CurrentSchemaVersion = 5

	maxTxRetries = 3
)

// Config holds adapter-local validated PostgreSQL pool settings.
// Adapters never import internal/config; bootstrap maps configuration into this struct.
type Config struct {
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
	ExpectedSchemaVersion int
}

// Validate checks pool bounds, timeouts, and explicit TLS policy.
func (c Config) Validate() error {
	if strings.TrimSpace(c.DSN) == "" {
		return fmt.Errorf("postgres DSN is empty: %w", application.ErrInvalidConfig)
	}
	if c.RequireTLS && c.AllowInsecureTestMode {
		return fmt.Errorf("postgres config cannot require TLS and allow insecure test mode simultaneously: %w", application.ErrInvalidConfig)
	}
	u, err := url.Parse(c.DSN)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" {
		return fmt.Errorf("postgres DSN must be a valid postgres:// URI: %w", application.ErrInvalidConfig)
	}
	sslVals := u.Query()["sslmode"]
	if len(sslVals) > 1 {
		return fmt.Errorf("postgres DSN contains ambiguous duplicate sslmode parameters: %w", application.ErrInvalidConfig)
	}
	sslMode := ""
	if len(sslVals) == 1 {
		sslMode = strings.ToLower(strings.TrimSpace(sslVals[0]))
	}
	if c.RequireTLS {
		// F04: Governed connections require full certificate and hostname verification.
		if sslMode != "verify-full" {
			return fmt.Errorf("postgres RequireTLS demands sslmode=verify-full: %w", application.ErrInvalidConfig)
		}
	} else if !c.AllowInsecureTestMode {
		return fmt.Errorf("postgres insecure mode requires explicit AllowInsecureTestMode: %w", application.ErrInvalidConfig)
	}
	// F04: Validate the actual parsed pgx connection & fallback TLS configuration.
	poolCfg, err := pgxpool.ParseConfig(c.DSN)
	if err != nil {
		return fmt.Errorf("parse postgres connection configuration: %w", application.ErrInvalidConfig)
	}
	if err := validateParsedPgxTLS(poolCfg, c.RequireTLS); err != nil {
		return err
	}
	if c.MaxConns < 1 || c.MaxConns > 100 {
		return fmt.Errorf("postgres MaxConns out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.MinConns < 0 || c.MinConns > c.MaxConns {
		return fmt.Errorf("postgres MinConns out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.ConnectTimeout < 100*time.Millisecond || c.ConnectTimeout > 60*time.Second {
		return fmt.Errorf("postgres ConnectTimeout out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.OperationTimeout < 100*time.Millisecond || c.OperationTimeout > 60*time.Second {
		return fmt.Errorf("postgres OperationTimeout out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.LockTimeout < 50*time.Millisecond || c.LockTimeout > c.OperationTimeout {
		return fmt.Errorf("postgres LockTimeout out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.StatementTimeout < 100*time.Millisecond || c.StatementTimeout > c.OperationTimeout {
		return fmt.Errorf("postgres StatementTimeout out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.MaxConnLifetime < time.Minute || c.MaxConnLifetime > 24*time.Hour {
		return fmt.Errorf("postgres MaxConnLifetime out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.MaxConnIdleTime < 10*time.Second || c.MaxConnIdleTime > c.MaxConnLifetime {
		return fmt.Errorf("postgres MaxConnIdleTime out of bounds: %w", application.ErrInvalidConfig)
	}
	return nil
}

// FaultHooks provides optional deterministic test-only fault injection boundaries
// inside T1 and T4 transactions to prove atomicity and commit-ambiguity handling.
// Leave nil in normal operation.
type FaultHooks struct {
	BeforeT4ResultInsert                   func(ctx context.Context) error
	AfterT4ResultInsert                    func(ctx context.Context) error
	AfterT4OutboxInsert                    func(ctx context.Context) error
	AfterT4JobUpdate                       func(ctx context.Context) error
	AfterT4HistoryAndCapacityBeforeCommit  func(ctx context.Context) error
	AfterT4CommitAmbiguous                 func(ctx context.Context) error
	AfterT1BeforeCommit                    func(ctx context.Context) error
	AfterT1CommitAmbiguous                 func(ctx context.Context) error
	BeforeT7ReceiptUpdate                  func(ctx context.Context) error
	AfterT7ReceiptUpdate                   func(ctx context.Context) error
	AfterT7JobComplete                     func(ctx context.Context) error
	AfterT7HistoryInsert                   func(ctx context.Context) error
	AfterT7CapacityUpdateBeforeCommit      func(ctx context.Context) error
	AfterT7CommitAmbiguous                 func(ctx context.Context) error
	BeforeCorruptIsolation                 func(ctx context.Context) error
	AfterCorruptGateUpdateBeforeCommit     func(ctx context.Context) error
	AfterCorruptIsolationCommitAmbiguous   func(ctx context.Context) error
	BeforeCorruptIsolationReconcile        func(ctx context.Context) error
	AfterRequeueProcessingCommitAmbiguous  func(ctx context.Context) error
	AfterRequeuePublicationCommitAmbiguous func(ctx context.Context) error
}

// Store implements EventWorks PostgreSQL persistence ports with bounded pools,
// UTC DB-authoritative timestamps, and strict global lock ordering.
type Store struct {
	pool                  *pgxpool.Pool
	opTimeout             time.Duration
	expectedSchemaVersion int
	hooks                 *FaultHooks
}

// OpenPool validates cfg and opens a bounded pgxpool.Pool without asserting
// schema version (intended for dedicated migrator flows).
func OpenPool(ctx context.Context, cfg Config) (*pgxpool.Pool, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		// Never echo raw DSN containing credentials in error messages.
		return nil, fmt.Errorf("parse postgres connection configuration: %w", application.ErrInvalidConfig)
	}
	if err := validateParsedPgxTLS(poolCfg, cfg.RequireTLS); err != nil {
		return nil, err
	}
	poolCfg.MaxConns = cfg.MaxConns
	poolCfg.MinConns = cfg.MinConns
	poolCfg.MaxConnLifetime = cfg.MaxConnLifetime
	poolCfg.MaxConnIdleTime = cfg.MaxConnIdleTime
	poolCfg.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	if poolCfg.ConnConfig.RuntimeParams == nil {
		poolCfg.ConnConfig.RuntimeParams = make(map[string]string)
	}
	poolCfg.ConnConfig.RuntimeParams["TimeZone"] = "UTC"
	poolCfg.ConnConfig.RuntimeParams["lock_timeout"] = strconv.FormatInt(cfg.LockTimeout.Milliseconds(), 10) + "ms"
	poolCfg.ConnConfig.RuntimeParams["statement_timeout"] = strconv.FormatInt(cfg.StatementTimeout.Milliseconds(), 10) + "ms"

	connectCtx, cancel := context.WithTimeout(ctx, cfg.ConnectTimeout)
	defer cancel()

	pool, err := pgxpool.NewWithConfig(connectCtx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("open postgres pool: %w", application.ErrDependencyUnavailable)
	}
	if err := pool.Ping(connectCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", application.ErrDependencyUnavailable)
	}
	return pool, nil
}

// NewStore opens a bounded PostgreSQL pool and validates that eventworks.schema_migrations
// matches ExpectedSchemaVersion (defaulting to CurrentSchemaVersion).
func NewStore(ctx context.Context, cfg Config) (*Store, error) {
	expected := cfg.ExpectedSchemaVersion
	if expected == 0 {
		expected = CurrentSchemaVersion
	}
	pool, err := OpenPool(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s := &Store{
		pool:                  pool,
		opTimeout:             cfg.OperationTimeout,
		expectedSchemaVersion: expected,
	}
	if err := s.VerifySchemaVersion(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	// F03/F09: Bounded startup reconciliation gate — fail closed if persisted capacity
	// accounting does not match authoritative stored BYTEA/revision/artifact state.
	// Any detected drift is durably persisted to eventworks.capacity.integrity_blocked.
	if _, err := s.ReconcileCapacity(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

// SetFaultHooks installs optional test-only fault injection hooks.
func (s *Store) SetFaultHooks(hooks *FaultHooks) {
	s.hooks = hooks
}

// PoolStats exposes bounded connection pool counters for Prometheus scraping
// without leaking concrete pgxpool types outside the postgres adapter.
type PoolStats struct {
	AcquiredConns int32
	IdleConns     int32
	TotalConns    int32
	MaxConns      int32
}

// Stats returns a snapshot of bounded pgxpool connection metrics.
func (s *Store) Stats() PoolStats {
	if s == nil || s.pool == nil {
		return PoolStats{}
	}
	st := s.pool.Stat()
	return PoolStats{
		AcquiredConns: st.AcquiredConns(),
		IdleConns:     st.IdleConns(),
		TotalConns:    st.TotalConns(),
		MaxConns:      st.MaxConns(),
	}
}

// Close releases all underlying PostgreSQL pool connections cleanly.
func (s *Store) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

func (s *Store) withOpTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s.opTimeout <= 0 {
		return context.WithCancel(ctx)
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= s.opTimeout {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, s.opTimeout)
}

func (s *Store) runInTx(ctx context.Context, fn func(ctx context.Context, tx pgx.Tx) error) error {
	var lastErr error
	for attempt := 0; attempt < maxTxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		opCtx, cancel := s.withOpTimeout(ctx)
		tx, err := s.pool.BeginTx(opCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			cancel()
			return mapPgError(err)
		}
		err = fn(opCtx, tx)
		if err != nil {
			rbCtx, rbCancel := context.WithTimeout(context.Background(), time.Second)
			_ = tx.Rollback(rbCtx)
			rbCancel()
			cancel()
			if isRetryablePgError(err) && attempt+1 < maxTxRetries {
				lastErr = err
				continue
			}
			return mapPgError(err)
		}
		if err := tx.Commit(opCtx); err != nil {
			cancel()
			if isRetryablePgError(err) && attempt+1 < maxTxRetries {
				lastErr = err
				continue
			}
			// Section 11: Distinguish confirmed server rollback (*pgconn.PgError) from
			// genuinely uncertain transport/timeout commit outcomes.
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				return mapPgError(err)
			}
			return fmt.Errorf("commit transaction (%s): %w", sanitizePgError(err), application.ErrAmbiguousCommit)
		}
		cancel()
		return nil
	}
	return mapPgError(lastErr)
}

func validateParsedPgxTLS(poolCfg *pgxpool.Config, requireTLS bool) error {
	if poolCfg == nil || poolCfg.ConnConfig == nil {
		return fmt.Errorf("parsed pgx config is nil: %w", application.ErrInvalidConfig)
	}
	if !requireTLS {
		return nil
	}
	if poolCfg.ConnConfig.TLSConfig == nil ||
		poolCfg.ConnConfig.TLSConfig.InsecureSkipVerify ||
		strings.TrimSpace(poolCfg.ConnConfig.TLSConfig.ServerName) == "" {
		return fmt.Errorf("parsed pgx primary TLS config does not enforce verify-full certificate and hostname checks: %w", application.ErrInvalidConfig)
	}
	for i, fb := range poolCfg.ConnConfig.Fallbacks {
		if fb == nil || fb.TLSConfig == nil ||
			fb.TLSConfig.InsecureSkipVerify ||
			strings.TrimSpace(fb.TLSConfig.ServerName) == "" {
			return fmt.Errorf("parsed pgx fallback[%d] TLS config weakens verify-full trust policy: %w", i, application.ErrInvalidConfig)
		}
	}
	return nil
}

func isRetryablePgError(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "40001" || pgErr.Code == "40P01"
	}
	return false
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func sanitizePgError(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return "sqlstate=" + pgErr.Code
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline_exceeded"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "db_io_error"
}

func mapPgError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, application.ErrInvalidInput) ||
		errors.Is(err, application.ErrInvalidEnvelope) ||
		errors.Is(err, application.ErrInvalidConfig) ||
		errors.Is(err, application.ErrNotFound) ||
		errors.Is(err, application.ErrForbidden) ||
		errors.Is(err, application.ErrUnauthenticated) ||
		errors.Is(err, application.ErrIdempotencyConflict) ||
		errors.Is(err, application.ErrInvalidState) ||
		errors.Is(err, application.ErrPayloadTooLarge) ||
		errors.Is(err, application.ErrCapacityExceeded) ||
		errors.Is(err, application.ErrPipelineDisabled) ||
		errors.Is(err, application.ErrRevisionConflict) ||
		errors.Is(err, application.ErrStaleLease) ||
		errors.Is(err, application.ErrAmbiguousCommit) ||
		errors.Is(err, application.ErrCapacityDrift) ||
		errors.Is(err, application.ErrDependencyUnavailable) ||
		errors.Is(err, application.ErrStaleGeneration) ||
		errors.Is(err, application.ErrPayloadPurged) ||
		errors.Is(err, application.ErrResultNotReady) ||
		errors.Is(err, application.ErrArtifactCorrupt) ||
		errors.Is(err, application.ErrInvalidCursor) ||
		errors.Is(err, application.ErrInvalidQuery) {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("postgres timeout: %w", application.ErrDependencyUnavailable)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return application.ErrNotFound
	}
	return fmt.Errorf("postgres unavailable (%s): %w", sanitizePgError(err), application.ErrDependencyUnavailable)
}

func checkedAddInt64(a, b int64) (int64, error) {
	if a < 0 || b < 0 {
		return 0, fmt.Errorf("negative capacity operand: %w", application.ErrCapacityDrift)
	}
	if a > math.MaxInt64-b {
		return 0, fmt.Errorf("capacity integer overflow: %w", application.ErrCapacityExceeded)
	}
	return a + b, nil
}

func checkedSubInt64(a, b int64) (int64, error) {
	if a < 0 || b < 0 || b > a {
		return 0, fmt.Errorf("capacity underflow (%d - %d): %w", a, b, application.ErrCapacityDrift)
	}
	return a - b, nil
}
