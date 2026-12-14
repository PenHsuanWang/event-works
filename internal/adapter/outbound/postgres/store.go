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
	// CurrentSchemaVersion is the expected eventworks.schema_migrations version for EW-PR04.
	CurrentSchemaVersion = 1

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
	sslMode := strings.ToLower(strings.TrimSpace(u.Query().Get("sslmode")))
	if c.RequireTLS {
		switch sslMode {
		case "require", "verify-ca", "verify-full":
		default:
			return fmt.Errorf("postgres RequireTLS demands sslmode=require|verify-ca|verify-full: %w", application.ErrInvalidConfig)
		}
	} else if !c.AllowInsecureTestMode {
		return fmt.Errorf("postgres insecure mode requires explicit AllowInsecureTestMode: %w", application.ErrInvalidConfig)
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
	BeforeT4ResultInsert                  func(ctx context.Context) error
	AfterT4ResultInsert                   func(ctx context.Context) error
	AfterT4OutboxInsert                   func(ctx context.Context) error
	AfterT4JobUpdate                      func(ctx context.Context) error
	AfterT4HistoryAndCapacityBeforeCommit func(ctx context.Context) error
	AfterT4CommitAmbiguous                func(ctx context.Context) error
	AfterT1BeforeCommit                   func(ctx context.Context) error
	AfterT1CommitAmbiguous                func(ctx context.Context) error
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
	return s, nil
}

// SetFaultHooks installs optional test-only fault injection hooks.
func (s *Store) SetFaultHooks(hooks *FaultHooks) {
	s.hooks = hooks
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
			_ = tx.Rollback(context.Background())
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
			// Commit error may have ambiguous outcome on the server; classify explicitly.
			return fmt.Errorf("commit transaction (%s): %w", sanitizePgError(err), application.ErrAmbiguousCommit)
		}
		cancel()
		return nil
	}
	return mapPgError(lastErr)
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
		errors.Is(err, application.ErrCapacityExceeded) ||
		errors.Is(err, application.ErrPipelineDisabled) ||
		errors.Is(err, application.ErrRevisionConflict) ||
		errors.Is(err, application.ErrStaleLease) ||
		errors.Is(err, application.ErrAmbiguousCommit) ||
		errors.Is(err, application.ErrCapacityDrift) ||
		errors.Is(err, application.ErrDependencyUnavailable) {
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
