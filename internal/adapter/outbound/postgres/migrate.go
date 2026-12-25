package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/PenHsuanWang/event-works/internal/application"
)

// Fixed 64-bit PostgreSQL advisory lock key dedicated to EventWorks migrations.
const migrationAdvisoryLockKey int64 = 737749201

type migrationFile struct {
	version  int
	name     string
	sql      string
	checksum string
}

// MigratorConfig holds adapter-local validated PostgreSQL settings for the
// dedicated `eventworks migrate` execution path (Decision X).
type MigratorConfig struct {
	DSN                   string
	ConnectTimeout        time.Duration
	LockTimeout           time.Duration
	StatementTimeout      time.Duration
	OverallTimeout        time.Duration
	RequireTLS            bool
	AllowInsecureTestMode bool
}

// Validate checks migrator DSN syntax, parsed pgx TLS enforcement, and bounded
// timeout relationships.
func (c MigratorConfig) Validate() error {
	if strings.TrimSpace(c.DSN) == "" {
		return fmt.Errorf("migrator postgres DSN is empty: %w", application.ErrInvalidConfig)
	}
	if c.RequireTLS && c.AllowInsecureTestMode {
		return fmt.Errorf("migrator postgres config cannot require TLS and allow insecure test mode simultaneously: %w", application.ErrInvalidConfig)
	}
	u, err := url.Parse(c.DSN)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || strings.TrimSpace(u.Host) == "" {
		return fmt.Errorf("migrator postgres DSN must be a valid postgres:// URI: %w", application.ErrInvalidConfig)
	}
	sslVals := u.Query()["sslmode"]
	if len(sslVals) > 1 {
		return fmt.Errorf("migrator postgres DSN contains ambiguous duplicate sslmode parameters: %w", application.ErrInvalidConfig)
	}
	sslMode := ""
	if len(sslVals) == 1 {
		sslMode = strings.ToLower(strings.TrimSpace(sslVals[0]))
	}
	if c.RequireTLS {
		if sslMode != "verify-full" {
			return fmt.Errorf("migrator RequireTLS demands sslmode=verify-full: %w", application.ErrInvalidConfig)
		}
	} else if !c.AllowInsecureTestMode {
		return fmt.Errorf("migrator insecure mode requires explicit AllowInsecureTestMode: %w", application.ErrInvalidConfig)
	}
	poolCfg, err := pgxpool.ParseConfig(c.DSN)
	if err != nil {
		return fmt.Errorf("parse migrator postgres connection configuration: %w", application.ErrInvalidConfig)
	}
	if err := validateParsedPgxTLS(poolCfg, c.RequireTLS); err != nil {
		return err
	}
	if c.ConnectTimeout < 100*time.Millisecond || c.ConnectTimeout > 60*time.Second {
		return fmt.Errorf("migrator ConnectTimeout out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.LockTimeout < 100*time.Millisecond || c.LockTimeout > 60*time.Second {
		return fmt.Errorf("migrator LockTimeout out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.StatementTimeout < 100*time.Millisecond || c.StatementTimeout > 5*time.Minute {
		return fmt.Errorf("migrator StatementTimeout out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.OverallTimeout < 1*time.Second || c.OverallTimeout > 10*time.Minute {
		return fmt.Errorf("migrator OverallTimeout out of bounds: %w", application.ErrInvalidConfig)
	}
	if c.ConnectTimeout >= c.OverallTimeout {
		return fmt.Errorf("migrator ConnectTimeout must be less than OverallTimeout: %w", application.ErrInvalidConfig)
	}
	if c.LockTimeout > c.StatementTimeout {
		return fmt.Errorf("migrator LockTimeout must be <= StatementTimeout: %w", application.ErrInvalidConfig)
	}
	if c.StatementTimeout > c.OverallTimeout {
		return fmt.Errorf("migrator StatementTimeout must be <= OverallTimeout: %w", application.ErrInvalidConfig)
	}
	if c.ConnectTimeout+c.LockTimeout > c.OverallTimeout {
		return fmt.Errorf("migrator ConnectTimeout + LockTimeout must be <= OverallTimeout: %w", application.ErrInvalidConfig)
	}
	return nil
}

// OpenMigratorPool validates cfg and opens a single-connection bounded pgxpool
// configured with UTC timezone, lock_timeout, statement_timeout, and verified TLS.
func OpenMigratorPool(ctx context.Context, cfg MigratorConfig) (*pgxpool.Pool, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse migrator postgres connection configuration: %w", application.ErrInvalidConfig)
	}
	if err := validateParsedPgxTLS(poolCfg, cfg.RequireTLS); err != nil {
		return nil, err
	}
	poolCfg.MaxConns = 1
	poolCfg.MinConns = 0
	poolCfg.MaxConnLifetime = 10 * time.Minute
	poolCfg.MaxConnIdleTime = 1 * time.Minute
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
		return nil, fmt.Errorf("open migrator postgres pool: %w", application.ErrDependencyUnavailable)
	}
	if err := pool.Ping(connectCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping migrator postgres: %w", application.ErrDependencyUnavailable)
	}
	return pool, nil
}

// MigrateAndGrantOptions configures the full advisory-locked migration, ledger
// verification, and optional transactional runtime-role grant workflow.
type MigrateAndGrantOptions struct {
	MigrationsFS     fs.FS
	ExpectedVersion  int
	RuntimeRole      string
	LockTimeout      time.Duration
	StatementTimeout time.Duration
}

// MigrateResult reports the verified schema version and grant state after a
// fully committed migration invocation.
type MigrateResult struct {
	CurrentVersion     int
	AppliedVersions    []int
	RuntimeRoleGranted string
}

// Migrate applies all unapplied versioned *.sql migrations from migrationsFS in
// strict ascending version order under a PostgreSQL advisory lock.
//
// Each migration executes inside its own transaction so a failing migration rolls
// back cleanly. Repeated invocation is idempotent. Incompatible newer schema
// versions or altered checksums fail loudly with ErrInvalidConfig.
//
// Must be executed by the dedicated migration role, never concurrently by
// unprivileged runtime workers.
func Migrate(ctx context.Context, pool *pgxpool.Pool, migrationsFS fs.FS) (int, error) {
	if pool == nil || migrationsFS == nil {
		return 0, fmt.Errorf("migrate requires non-nil pool and fs: %w", application.ErrInvalidConfig)
	}
	files, err := loadMigrations(migrationsFS)
	if err != nil {
		return 0, err
	}
	if len(files) == 0 {
		return 0, fmt.Errorf("no SQL migrations found: %w", application.ErrInvalidConfig)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return 0, mapPgError(err)
	}
	defer conn.Release()

	// Session-level advisory lock serializes migrations across callers/processes.
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationAdvisoryLockKey); err != nil {
		return 0, mapPgError(err)
	}
	defer releaseMigrationAdvisoryLock(conn)

	ver, _, err := migrateOnLockedConn(ctx, conn, files)
	return ver, err
}

// ApplyMigrationsAndGrants executes the complete `eventworks migrate` lifecycle
// under one continuous session advisory lock:
//  1. Bounded advisory lock acquisition.
//  2. Versioned migration execution & checksum verification (reusing the single
//     migration engine without automatic downgrade).
//  3. Full expected migration ledger verification (every embedded migration
//     1..ExpectedVersion present with exact SHA-256 checksum).
//  4. Optional transactional runtime-role privilege safety inspection (including
//     inherited pg_auth_members memberships) and atomic least-privilege grants.
func ApplyMigrationsAndGrants(ctx context.Context, pool *pgxpool.Pool, opts MigrateAndGrantOptions) (MigrateResult, error) {
	if pool == nil || opts.MigrationsFS == nil {
		return MigrateResult{}, fmt.Errorf("migrate requires non-nil pool and fs: %w", application.ErrInvalidConfig)
	}
	expectedVer := opts.ExpectedVersion
	if expectedVer == 0 {
		expectedVer = CurrentSchemaVersion
	}
	if expectedVer < 1 {
		return MigrateResult{}, fmt.Errorf("invalid expected schema version %d: %w", expectedVer, application.ErrInvalidConfig)
	}
	if opts.RuntimeRole != "" {
		if !isSafePGIdentifier(opts.RuntimeRole) || isForbiddenRuntimeRole(opts.RuntimeRole) {
			return MigrateResult{}, fmt.Errorf("invalid or forbidden PostgreSQL runtime role %q: %w", opts.RuntimeRole, application.ErrInvalidConfig)
		}
	}

	files, err := loadMigrations(opts.MigrationsFS)
	if err != nil {
		return MigrateResult{}, err
	}
	if len(files) == 0 {
		return MigrateResult{}, fmt.Errorf("no SQL migrations found: %w", application.ErrInvalidConfig)
	}
	if files[len(files)-1].version != expectedVer {
		return MigrateResult{}, fmt.Errorf("embedded migrations max version %d does not match expected version %d: %w",
			files[len(files)-1].version, expectedVer, application.ErrInvalidConfig)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return MigrateResult{}, mapPgError(err)
	}
	defer conn.Release()

	lockCtx := ctx
	var lockCancel context.CancelFunc
	if opts.LockTimeout > 0 {
		lockCtx, lockCancel = context.WithTimeout(ctx, opts.LockTimeout)
	}
	if _, err := conn.Exec(lockCtx, `SELECT pg_advisory_lock($1)`, migrationAdvisoryLockKey); err != nil {
		if lockCancel != nil {
			lockCancel()
		}
		return MigrateResult{}, mapPgError(err)
	}
	if lockCancel != nil {
		lockCancel()
	}
	defer releaseMigrationAdvisoryLock(conn)

	currentVersion, appliedVersions, err := migrateOnLockedConn(ctx, conn, files)
	if err != nil {
		return MigrateResult{}, err
	}
	if err := verifyMigrationLedgerOnConn(ctx, conn, files, expectedVer); err != nil {
		return MigrateResult{}, err
	}

	res := MigrateResult{
		CurrentVersion:  currentVersion,
		AppliedVersions: appliedVersions,
	}

	if opts.RuntimeRole != "" {
		if err := applyRuntimeGrantsOnLockedConn(ctx, conn, opts.RuntimeRole); err != nil {
			return MigrateResult{}, err
		}
		res.RuntimeRoleGranted = opts.RuntimeRole
	}

	return res, nil
}

func releaseMigrationAdvisoryLock(conn *pgxpool.Conn) {
	unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer unlockCancel()
	_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, migrationAdvisoryLockKey)
}

func migrateOnLockedConn(ctx context.Context, conn *pgxpool.Conn, files []migrationFile) (int, []int, error) {
	// Bootstrap schema_migrations ledger cleanly before reading applied versions.
	bootstrapSQL := `
		CREATE SCHEMA IF NOT EXISTS eventworks;
		CREATE TABLE IF NOT EXISTS eventworks.schema_migrations (
			version INTEGER PRIMARY KEY CHECK (version > 0),
			name TEXT NOT NULL CHECK (char_length(name) BETWEEN 1 AND 128),
			checksum CHAR(64) NOT NULL CHECK (checksum ~ '^[0-9a-f]{64}$'),
			applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
		);
	`
	if _, err := conn.Exec(ctx, bootstrapSQL); err != nil {
		return 0, nil, mapPgError(err)
	}

	applied, maxApplied, err := readAppliedMigrations(ctx, conn)
	if err != nil {
		return 0, nil, err
	}

	maxAvailable := files[len(files)-1].version
	if maxApplied > maxAvailable {
		return maxApplied, nil, fmt.Errorf("database schema version %d exceeds supported version %d (no automatic downgrade): %w",
			maxApplied, maxAvailable, application.ErrInvalidConfig)
	}

	// Verify checksums of already-applied migrations.
	for _, mf := range files {
		if existingSum, ok := applied[mf.version]; ok {
			if existingSum != mf.checksum {
				return maxApplied, nil, fmt.Errorf("migration %d checksum mismatch (database=%s, file=%s): %w",
					mf.version, existingSum, mf.checksum, application.ErrInvalidConfig)
			}
		}
	}

	// Apply missing migrations strictly in version order, each inside a transaction.
	currentVersion := maxApplied
	var newlyApplied []int
	for _, mf := range files {
		if _, ok := applied[mf.version]; ok {
			continue
		}
		if mf.version < maxApplied {
			return currentVersion, newlyApplied, fmt.Errorf("unapplied migration %d predates applied version %d: %w",
				mf.version, maxApplied, application.ErrInvalidConfig)
		}
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return currentVersion, newlyApplied, mapPgError(err)
		}
		if _, err := tx.Exec(ctx, mf.sql); err != nil {
			rbCtx, rbCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = tx.Rollback(rbCtx)
			rbCancel()
			return currentVersion, newlyApplied, fmt.Errorf("apply migration %d (%s): %w", mf.version, mf.name, mapPgError(err))
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO eventworks.schema_migrations (version, name, checksum) VALUES ($1, $2, $3)`,
			mf.version, mf.name, mf.checksum,
		); err != nil {
			rbCtx, rbCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = tx.Rollback(rbCtx)
			rbCancel()
			return currentVersion, newlyApplied, fmt.Errorf("record migration %d: %w", mf.version, mapPgError(err))
		}
		if err := tx.Commit(ctx); err != nil {
			return currentVersion, newlyApplied, classifyMigrationCommitError(fmt.Sprintf("commit migration %d", mf.version), err)
		}
		currentVersion = mf.version
		newlyApplied = append(newlyApplied, mf.version)
	}

	return currentVersion, newlyApplied, nil
}

func readAppliedMigrations(ctx context.Context, conn *pgxpool.Conn) (map[int]string, int, error) {
	applied := make(map[int]string)
	maxApplied := 0
	rows, err := conn.Query(ctx, `SELECT version, checksum FROM eventworks.schema_migrations ORDER BY version ASC`)
	if err != nil {
		return nil, 0, mapPgError(err)
	}
	defer rows.Close()

	for rows.Next() {
		var ver int
		var sum string
		if err := rows.Scan(&ver, &sum); err != nil {
			return nil, 0, mapPgError(err)
		}
		applied[ver] = sum
		if ver > maxApplied {
			maxApplied = ver
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, mapPgError(err)
	}
	return applied, maxApplied, nil
}

func verifyMigrationLedgerOnConn(ctx context.Context, conn *pgxpool.Conn, files []migrationFile, expectedVer int) error {
	applied, maxApplied, err := readAppliedMigrations(ctx, conn)
	if err != nil {
		return err
	}
	if maxApplied != expectedVer {
		return fmt.Errorf("verified migration ledger max version %d does not equal expected %d: %w",
			maxApplied, expectedVer, application.ErrInvalidConfig)
	}
	if len(applied) != len(files) {
		return fmt.Errorf("verified migration ledger entry count %d does not match expected %d: %w",
			len(applied), len(files), application.ErrInvalidConfig)
	}
	for _, mf := range files {
		sum, ok := applied[mf.version]
		if !ok {
			return fmt.Errorf("verified migration ledger missing version %d: %w", mf.version, application.ErrInvalidConfig)
		}
		if sum != mf.checksum {
			return fmt.Errorf("verified migration ledger checksum mismatch at version %d: %w", mf.version, application.ErrInvalidConfig)
		}
	}
	return nil
}

func applyRuntimeGrantsOnLockedConn(ctx context.Context, conn *pgxpool.Conn, runtimeRole string) error {
	grantSQL, err := GrantRuntimeRoleSQL(runtimeRole)
	if err != nil {
		return err
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return mapPgError(err)
	}
	if err := verifyRuntimeRoleSafeTx(ctx, tx, runtimeRole); err != nil {
		rbCtx, rbCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = tx.Rollback(rbCtx)
		rbCancel()
		return err
	}
	if _, err := tx.Exec(ctx, grantSQL); err != nil {
		rbCtx, rbCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = tx.Rollback(rbCtx)
		rbCancel()
		return fmt.Errorf("apply runtime role grants: %w", mapPgError(err))
	}
	if err := tx.Commit(ctx); err != nil {
		return classifyMigrationCommitError("commit runtime role grants", err)
	}
	return nil
}

// verifyRuntimeRoleSafeTx confirms that runtimeRole exists, is distinct from the
// active migrator identity and eventworks schema owner, and holds no privileged
// role attributes directly or via inherited pg_auth_members role chains.
func verifyRuntimeRoleSafeTx(ctx context.Context, tx pgx.Tx, runtimeRole string) error {
	var currentUser, sessionUser, schemaOwner string
	if err := tx.QueryRow(ctx, `
		SELECT current_user::text,
		       session_user::text,
		       COALESCE((SELECT pg_get_userbyid(nspowner)::text FROM pg_namespace WHERE nspname = 'eventworks'), '')
	`).Scan(&currentUser, &sessionUser, &schemaOwner); err != nil {
		return mapPgError(err)
	}
	if runtimeRole == currentUser || runtimeRole == sessionUser || (schemaOwner != "" && runtimeRole == schemaOwner) {
		return fmt.Errorf("runtime role %q must not equal migration user or eventworks schema owner: %w",
			runtimeRole, application.ErrInvalidConfig)
	}

	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, runtimeRole).Scan(&exists); err != nil {
		return mapPgError(err)
	}
	if !exists {
		return fmt.Errorf("runtime role %q does not exist: %w", runtimeRole, application.ErrInvalidConfig)
	}

	// Recursive CTE inspects the target role and every inherited role membership
	// for administrative, superuser, DDL, RLS-bypass, replication, or built-in
	// server/data-bypass privileges, as well as ownership of the eventworks schema.
	var privilegedRoleCount int
	err := tx.QueryRow(ctx, `
		WITH RECURSIVE role_tree AS (
			SELECT oid, rolname, rolsuper, rolcreaterole, rolcreatedb, rolbypassrls, rolreplication
			FROM pg_roles
			WHERE rolname = $1
			UNION
			SELECT r.oid, r.rolname, r.rolsuper, r.rolcreaterole, r.rolcreatedb, r.rolbypassrls, r.rolreplication
			FROM pg_auth_members m
			JOIN role_tree rt ON m.member = rt.oid
			JOIN pg_roles r ON m.roleid = r.oid
		)
		SELECT COUNT(*)
		FROM role_tree
		WHERE rolsuper
		   OR rolcreaterole
		   OR rolcreatedb
		   OR rolbypassrls
		   OR rolreplication
		   OR rolname = $2
		   OR rolname = $3
		   OR ($4 <> '' AND rolname = $4)
		   OR rolname IN (
			   'pg_execute_server_program',
			   'pg_read_server_files',
			   'pg_write_server_files',
			   'pg_read_all_data',
			   'pg_write_all_data',
			   'pg_read_all_settings',
			   'pg_read_all_stats',
			   'pg_stat_scan_tables',
			   'pg_monitor',
			   'pg_checkpoint',
			   'pg_maintain'
		   )
	`, runtimeRole, currentUser, sessionUser, schemaOwner).Scan(&privilegedRoleCount)
	if err != nil {
		return mapPgError(err)
	}
	if privilegedRoleCount > 0 {
		return fmt.Errorf("runtime role %q holds or inherits forbidden administrative/owner privileges: %w",
			runtimeRole, application.ErrInvalidConfig)
	}
	return nil
}

func classifyMigrationCommitError(op string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return fmt.Errorf("%s: %w", op, mapPgError(err))
	}
	return fmt.Errorf("%s (%s): %w", op, sanitizePgError(err), application.ErrAmbiguousCommit)
}

// VerifySchemaVersion confirms eventworks.schema_migrations is present and
// matches the store's expected schema version using read-only privileges.
func (s *Store) VerifySchemaVersion(ctx context.Context) error {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var maxVer int
	err := s.pool.QueryRow(opCtx, `SELECT COALESCE(MAX(version), 0) FROM eventworks.schema_migrations`).Scan(&maxVer)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		return fmt.Errorf("incompatible or unmigrated eventworks schema (%s): %w", sanitizePgError(err), application.ErrInvalidConfig)
	}
	if maxVer != s.expectedSchemaVersion {
		return fmt.Errorf("schema version %d does not match required version %d: %w",
			maxVer, s.expectedSchemaVersion, application.ErrInvalidConfig)
	}
	return nil
}

// GrantRuntimeRoleSQL returns least-privilege SQL GRANT statements for a
// dedicated non-owner runtime role (Decisions O, R, T, X):
//   - No DDL, no DELETE, no TRUNCATE, no PUBLIC/admin/pg_* role grants.
//   - Column-scoped INSERT/UPDATE on eventworks.jobs limited strictly to mutable
//     T2-T9 lifecycle/lease/capacity/failure columns so immutable identity, owner,
//     input, pinned revision, traceparent, and privileged purge tombstones remain
//     protected by PostgreSQL privileges (SQLSTATE 42501).
//   - Column-scoped UPDATE on eventworks.publications limited strictly to mutable
//     T6-T9 lifecycle/lease/receipt/failure columns so immutable event_id, job_id,
//     topic, partition_key, value_bytes, headers, and created_at remain protected.
//   - Column-scoped UPDATE on eventworks.config_activation_state limited strictly
//     to (generation, config_digest, updated_at).
//   - SELECT/INSERT only on immutable results, idempotency_keys, pipeline_revisions,
//     and append-only job_history.
func GrantRuntimeRoleSQL(runtimeRole string) (string, error) {
	if !isSafePGIdentifier(runtimeRole) || isForbiddenRuntimeRole(runtimeRole) {
		return "", fmt.Errorf("unsafe or forbidden PostgreSQL role identifier %q: %w", runtimeRole, application.ErrInvalidConfig)
	}
	return fmt.Sprintf(`
REVOKE ALL ON SCHEMA eventworks FROM %[1]s;
REVOKE ALL ON ALL TABLES IN SCHEMA eventworks FROM %[1]s;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA eventworks FROM %[1]s;
GRANT USAGE ON SCHEMA eventworks TO %[1]s;
GRANT SELECT ON eventworks.schema_migrations TO %[1]s;
GRANT SELECT, INSERT ON eventworks.pipeline_revisions TO %[1]s;
GRANT SELECT, INSERT, UPDATE ON eventworks.pipeline_activations TO %[1]s;
GRANT SELECT ON eventworks.config_activation_state TO %[1]s;
GRANT UPDATE (
    generation,
    config_digest,
    updated_at
) ON eventworks.config_activation_state TO %[1]s;
GRANT SELECT ON eventworks.jobs TO %[1]s;
GRANT INSERT (
    id,
    principal_issuer,
    principal_subject,
    pipeline_id,
    pipeline_revision,
    input_bytes,
    metadata,
    correlation_id,
    traceparent,
    status,
    process_attempt_total,
    process_generation,
    process_generation_attempt,
    max_attempts,
    processing_deadline,
    next_at,
    lease_owner,
    lease_fence,
    lease_until,
    input_bytes_len,
    reserved_bytes,
    committed_bytes,
    failure_code,
    failure_retryable,
    created_at,
    updated_at
) ON eventworks.jobs TO %[1]s;
GRANT UPDATE (
    status,
    process_attempt_total,
    process_generation,
    process_generation_attempt,
    processing_deadline,
    next_at,
    lease_owner,
    lease_fence,
    lease_until,
    reserved_bytes,
    committed_bytes,
    failure_code,
    failure_retryable,
    updated_at
) ON eventworks.jobs TO %[1]s;
GRANT SELECT, INSERT ON eventworks.idempotency_keys TO %[1]s;
GRANT SELECT, INSERT ON eventworks.results TO %[1]s;
GRANT SELECT, INSERT ON eventworks.publications TO %[1]s;
GRANT UPDATE (
    state,
    attempt_total,
    generation,
    generation_attempt,
    deadline,
    next_at,
    lease_owner,
    lease_fence,
    lease_until,
    ack_topic,
    ack_partition,
    ack_offset,
    ack_at,
    failure_code,
    failure_retryable,
    updated_at
) ON eventworks.publications TO %[1]s;
GRANT SELECT, INSERT ON eventworks.job_history TO %[1]s;
GRANT USAGE, SELECT ON SEQUENCE eventworks.job_history_id_seq TO %[1]s;
GRANT SELECT, UPDATE ON eventworks.capacity TO %[1]s;
`, runtimeRole), nil
}

func isSafePGIdentifier(id string) bool {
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

func isForbiddenRuntimeRole(id string) bool {
	lower := strings.ToLower(id)
	if lower == "public" || lower == "postgres" || lower == "current_user" || lower == "session_user" {
		return true
	}
	return strings.HasPrefix(lower, "pg_")
}

func loadMigrations(migrationsFS fs.FS) ([]migrationFile, error) {
	entries, err := fs.ReadDir(migrationsFS, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations directory: %w", application.ErrInvalidConfig)
	}
	var out []migrationFile
	seen := make(map[int]bool)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		base := strings.TrimSuffix(e.Name(), ".sql")
		verStr, name, ok := strings.Cut(base, "_")
		if !ok || name == "" {
			return nil, fmt.Errorf("migration filename %q must follow <version>_<name>.sql: %w", e.Name(), application.ErrInvalidConfig)
		}
		ver, err := strconv.Atoi(verStr)
		if err != nil || ver <= 0 {
			return nil, fmt.Errorf("migration filename %q has invalid positive integer version: %w", e.Name(), application.ErrInvalidConfig)
		}
		if seen[ver] {
			return nil, fmt.Errorf("duplicate migration version %d: %w", ver, application.ErrInvalidConfig)
		}
		seen[ver] = true

		raw, err := fs.ReadFile(migrationsFS, e.Name())
		if err != nil {
			return nil, fmt.Errorf("read migration %q: %w", e.Name(), application.ErrInvalidConfig)
		}
		sum := sha256.Sum256(raw)
		out = append(out, migrationFile{
			version:  ver,
			name:     name,
			sql:      string(raw),
			checksum: hex.EncodeToString(sum[:]),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	return out, nil
}
