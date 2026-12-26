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

// MigrationFaultHooks provides optional test-only deterministic fault injection
// hooks for real PostgreSQL migration and transactional grant testing (F08).
// Leave nil in production.
type MigrationFaultHooks struct {
	// AfterMigrationCommitAmbiguous fires after a migration version commits,
	// simulating an uncertain client-side commit acknowledgement.
	AfterMigrationCommitAmbiguous func(version int) error
	// BeforeGrantCommit fires inside the runtime grant transaction after
	// effective privilege verification and before COMMIT.
	BeforeGrantCommit func(ctx context.Context) error
}

// MigrateAndGrantOptions configures the full advisory-locked migration, ledger
// verification, and optional transactional runtime-role grant workflow.
type MigrateAndGrantOptions struct {
	MigrationsFS     fs.FS
	ExpectedVersion  int
	RuntimeRole      string
	LockTimeout      time.Duration
	StatementTimeout time.Duration
	Hooks            *MigrationFaultHooks
}

// MigrateResult reports the verified schema version and grant state after a
// fully committed migration invocation.
type MigrateResult struct {
	CurrentVersion     int
	AppliedVersions    []int
	RuntimeRoleGranted string
}

// RuntimePrivilegeSpec defines the exact approved effective PostgreSQL object
// permission matrix for the least-privilege runtime role on schema v5 (F02).
type RuntimePrivilegeSpec struct {
	Table             string
	AllowSelect       bool
	AllowTableInsert  bool
	AllowTableUpdate  bool
	AllowedInsertCols []string
	DeniedInsertCols  []string
	AllowedUpdateCols []string
	DeniedUpdateCols  []string
}

// ApprovedRuntimePrivilegeMatrix returns the canonical schema-v5 effective
// table and column privilege matrix enforced before committing runtime grants (F02).
func ApprovedRuntimePrivilegeMatrix() []RuntimePrivilegeSpec {
	return []RuntimePrivilegeSpec{
		{
			Table:            "schema_migrations",
			AllowSelect:      true,
			AllowTableInsert: false,
			AllowTableUpdate: false,
		},
		{
			Table:            "pipeline_revisions",
			AllowSelect:      true,
			AllowTableInsert: true,
			AllowTableUpdate: false,
		},
		{
			Table:            "pipeline_activations",
			AllowSelect:      true,
			AllowTableInsert: true,
			AllowTableUpdate: true,
		},
		{
			Table:            "config_activation_state",
			AllowSelect:      true,
			AllowTableInsert: false,
			AllowTableUpdate: false,
			AllowedUpdateCols: []string{
				"generation",
				"config_digest",
				"updated_at",
			},
			DeniedUpdateCols: []string{
				"id",
			},
		},
		{
			Table:            "jobs",
			AllowSelect:      true,
			AllowTableInsert: false,
			AllowTableUpdate: false,
			AllowedInsertCols: []string{
				"id",
				"principal_issuer",
				"principal_subject",
				"pipeline_id",
				"pipeline_revision",
				"input_bytes",
				"metadata",
				"correlation_id",
				"traceparent",
				"status",
				"process_attempt_total",
				"process_generation",
				"process_generation_attempt",
				"max_attempts",
				"processing_deadline",
				"next_at",
				"lease_owner",
				"lease_fence",
				"lease_until",
				"input_bytes_len",
				"reserved_bytes",
				"committed_bytes",
				"failure_code",
				"failure_retryable",
				"created_at",
				"updated_at",
			},
			DeniedInsertCols: []string{
				"input_purged_at",
				"result_purged_at",
			},
			AllowedUpdateCols: []string{
				"status",
				"process_attempt_total",
				"process_generation",
				"process_generation_attempt",
				"processing_deadline",
				"next_at",
				"lease_owner",
				"lease_fence",
				"lease_until",
				"reserved_bytes",
				"committed_bytes",
				"failure_code",
				"failure_retryable",
				"updated_at",
			},
			DeniedUpdateCols: []string{
				"id",
				"principal_issuer",
				"principal_subject",
				"pipeline_id",
				"pipeline_revision",
				"input_bytes",
				"metadata",
				"correlation_id",
				"traceparent",
				"max_attempts",
				"input_bytes_len",
				"created_at",
				"input_purged_at",
				"result_purged_at",
			},
		},
		{
			Table:            "idempotency_keys",
			AllowSelect:      true,
			AllowTableInsert: true,
			AllowTableUpdate: false,
		},
		{
			Table:            "results",
			AllowSelect:      true,
			AllowTableInsert: true,
			AllowTableUpdate: false,
		},
		{
			Table:            "publications",
			AllowSelect:      true,
			AllowTableInsert: true,
			AllowTableUpdate: false,
			AllowedUpdateCols: []string{
				"state",
				"attempt_total",
				"generation",
				"generation_attempt",
				"deadline",
				"next_at",
				"lease_owner",
				"lease_fence",
				"lease_until",
				"ack_topic",
				"ack_partition",
				"ack_offset",
				"ack_at",
				"failure_code",
				"failure_retryable",
				"updated_at",
			},
			DeniedUpdateCols: []string{
				"event_id",
				"job_id",
				"topic",
				"partition_key",
				"value_bytes",
				"headers",
				"max_attempts",
				"created_at",
			},
		},
		{
			Table:            "job_history",
			AllowSelect:      true,
			AllowTableInsert: true,
			AllowTableUpdate: false,
		},
		{
			Table:            "capacity",
			AllowSelect:      true,
			AllowTableInsert: false,
			AllowTableUpdate: true,
		},
	}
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

	ver, _, err := migrateOnLockedConn(ctx, conn, files, nil)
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
//     direct/inherited/SET ROLE memberships, schema & object ownership, PUBLIC
//     exposure, and PostgreSQL effective-privilege matrix verification BEFORE
//     COMMIT) and atomic least-privilege grants.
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

	currentVersion, appliedVersions, err := migrateOnLockedConn(ctx, conn, files, opts.Hooks)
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
		if err := applyRuntimeGrantsOnLockedConn(ctx, conn, opts.RuntimeRole, opts.Hooks); err != nil {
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

func migrateOnLockedConn(ctx context.Context, conn *pgxpool.Conn, files []migrationFile, hooks *MigrationFaultHooks) (int, []int, error) {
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
		if hooks != nil && hooks.AfterMigrationCommitAmbiguous != nil {
			if hErr := hooks.AfterMigrationCommitAmbiguous(mf.version); hErr != nil {
				return currentVersion, newlyApplied, classifyMigrationCommitError(fmt.Sprintf("commit migration %d", mf.version), hErr)
			}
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

func applyRuntimeGrantsOnLockedConn(ctx context.Context, conn *pgxpool.Conn, runtimeRole string, hooks *MigrationFaultHooks) error {
	grantSQL, err := GrantRuntimeRoleSQL(runtimeRole)
	if err != nil {
		return err
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return mapPgError(err)
	}
	rollback := func() {
		rbCtx, rbCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = tx.Rollback(rbCtx)
		rbCancel()
	}

	roleTree, err := verifyRuntimeRoleSafeTx(ctx, tx, runtimeRole)
	if err != nil {
		rollback()
		return err
	}
	if _, err := tx.Exec(ctx, grantSQL); err != nil {
		rollback()
		return fmt.Errorf("apply runtime role grants: %w", mapPgError(err))
	}
	// F02: Verify actual effective PostgreSQL privileges across runtimeRole,
	// every inherited or SET ROLE-capable member role, and PUBLIC BEFORE commit.
	// Never silently revoke PUBLIC or unrelated roles; fail closed on mismatch.
	if err := verifyEffectiveRuntimePrivilegesTx(ctx, tx, runtimeRole, roleTree); err != nil {
		rollback()
		return err
	}
	if hooks != nil && hooks.BeforeGrantCommit != nil {
		if err := hooks.BeforeGrantCommit(ctx); err != nil {
			rollback()
			return mapPgError(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return classifyMigrationCommitError("commit runtime role grants", err)
	}
	return nil
}

// verifyRuntimeRoleSafeTx confirms that runtimeRole exists, is distinct from the
// active migrator identity and eventworks schema/object owners, and holds no
// privileged role attributes directly or via inherited or SET ROLE-capable
// pg_auth_members chains. Returns all reachable role names (including runtimeRole).
func verifyRuntimeRoleSafeTx(ctx context.Context, tx pgx.Tx, runtimeRole string) ([]string, error) {
	var currentUser, sessionUser, schemaOwner string
	if err := tx.QueryRow(ctx, `
		SELECT current_user::text,
		       session_user::text,
		       COALESCE((SELECT pg_get_userbyid(nspowner)::text FROM pg_namespace WHERE nspname = 'eventworks'), '')
	`).Scan(&currentUser, &sessionUser, &schemaOwner); err != nil {
		return nil, mapPgError(err)
	}
	if runtimeRole == currentUser || runtimeRole == sessionUser || (schemaOwner != "" && runtimeRole == schemaOwner) {
		return nil, fmt.Errorf("runtime role %q must not equal migration user or eventworks schema owner: %w",
			runtimeRole, application.ErrInvalidConfig)
	}

	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, runtimeRole).Scan(&exists); err != nil {
		return nil, mapPgError(err)
	}
	if !exists {
		return nil, fmt.Errorf("runtime role %q does not exist: %w", runtimeRole, application.ErrInvalidConfig)
	}

	// Recursive CTE traverses ALL pg_auth_members edges (both INHERIT and SET ROLE-capable).
	rows, err := tx.Query(ctx, `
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
		SELECT rt.rolname,
		       (
			       rt.rolsuper
			    OR rt.rolcreaterole
			    OR rt.rolcreatedb
			    OR rt.rolbypassrls
			    OR rt.rolreplication
			    OR rt.rolname = $2
			    OR rt.rolname = $3
			    OR ($4 <> '' AND rt.rolname = $4)
			    OR rt.rolname IN (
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
			    OR EXISTS (
				    SELECT 1
				    FROM pg_class c
				    JOIN pg_namespace n ON n.oid = c.relnamespace
				    WHERE n.nspname = 'eventworks'
				      AND c.relowner = rt.oid
			    )
		       ) AS is_forbidden
		FROM role_tree rt
		ORDER BY rt.rolname ASC
	`, runtimeRole, currentUser, sessionUser, schemaOwner)
	if err != nil {
		return nil, mapPgError(err)
	}
	defer rows.Close()

	var roles []string
	for rows.Next() {
		var rname string
		var forbidden bool
		if err := rows.Scan(&rname, &forbidden); err != nil {
			return nil, mapPgError(err)
		}
		if forbidden {
			return nil, fmt.Errorf("runtime role %q holds or can assume forbidden administrative/owner role %q: %w",
				runtimeRole, rname, application.ErrInvalidConfig)
		}
		roles = append(roles, rname)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPgError(err)
	}
	if len(roles) == 0 {
		return nil, fmt.Errorf("runtime role %q resolved empty role tree: %w", runtimeRole, application.ErrInvalidConfig)
	}
	return roles, nil
}

// verifyEffectiveRuntimePrivilegesTx inspects actual effective PostgreSQL
// privileges inside the grant transaction BEFORE COMMIT (F02):
//   - PUBLIC must hold zero schema, table, or sequence privileges in eventworks.
//   - runtimeRole and every reachable role (inherited or SET ROLE-capable) must
//     never hold schema CREATE, or DELETE/TRUNCATE/REFERENCES/TRIGGER on any
//     eventworks table, or UPDATE on immutable/privileged columns, or INSERT on
//     privileged purge tombstones.
//   - runtimeRole must hold every required SELECT/INSERT/UPDATE/USAGE grant in
//     ApprovedRuntimePrivilegeMatrix().
func verifyEffectiveRuntimePrivilegesTx(ctx context.Context, tx pgx.Tx, runtimeRole string, roleTree []string) error {
	// 1. PUBLIC must hold zero schema privileges on eventworks (fail closed; never silently revoke PUBLIC).
	var pubSchemaPriv bool
	if err := tx.QueryRow(ctx, `
		SELECT has_schema_privilege('public', 'eventworks', 'USAGE')
		    OR has_schema_privilege('public', 'eventworks', 'CREATE')
	`).Scan(&pubSchemaPriv); err != nil {
		return mapPgError(err)
	}
	if pubSchemaPriv {
		return fmt.Errorf("PUBLIC holds unsafe privileges on schema eventworks: %w", application.ErrInvalidConfig)
	}

	// 2. Verify schema privileges for runtimeRole and all reachable roles.
	for _, r := range roleTree {
		var hasUsage, hasCreate bool
		if err := tx.QueryRow(ctx, `
			SELECT has_schema_privilege($1, 'eventworks', 'USAGE'),
			       has_schema_privilege($1, 'eventworks', 'CREATE')
		`, r).Scan(&hasUsage, &hasCreate); err != nil {
			return mapPgError(err)
		}
		if hasCreate {
			return fmt.Errorf("role %q (reachable from %q) holds forbidden CREATE privilege on schema eventworks: %w",
				r, runtimeRole, application.ErrInvalidConfig)
		}
		if r == runtimeRole && !hasUsage {
			return fmt.Errorf("runtime role %q lacks required USAGE privilege on schema eventworks: %w",
				runtimeRole, application.ErrInvalidConfig)
		}
	}

	// 3. Verify every non-index relation in eventworks (tables, partitioned tables,
	//    views, materialized views, foreign tables, sequences) matches ONLY the
	//    approved schema-v5 tables and sequence, and check for unexpected functions
	//    or SECURITY DEFINER routines executable by PUBLIC or roleTree (F02-A).
	matrix := ApprovedRuntimePrivilegeMatrix()
	knownTables := make(map[string]RuntimePrivilegeSpec, len(matrix))
	for _, spec := range matrix {
		knownTables[spec.Table] = spec
	}
	relRows, err := tx.Query(ctx, `
		SELECT c.relname, c.relkind::text
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'eventworks'
		  AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
		ORDER BY c.relname ASC
	`)
	if err != nil {
		return mapPgError(err)
	}
	var actualTables []string
	var sawHistorySeq bool
	for relRows.Next() {
		var rname, rkind string
		if err := relRows.Scan(&rname, &rkind); err != nil {
			relRows.Close()
			return mapPgError(err)
		}
		switch rkind {
		case "r", "p":
			actualTables = append(actualTables, rname)
		case "S":
			if rname != "job_history_id_seq" {
				relRows.Close()
				return fmt.Errorf("unexpected sequence eventworks.%s in schema eventworks: %w", rname, application.ErrInvalidConfig)
			}
			sawHistorySeq = true
		default:
			relRows.Close()
			return fmt.Errorf("unexpected relation eventworks.%s (relkind=%s) in schema eventworks: %w", rname, rkind, application.ErrInvalidConfig)
		}
	}
	if err := relRows.Err(); err != nil {
		relRows.Close()
		return mapPgError(err)
	}
	relRows.Close()

	if !sawHistorySeq {
		return fmt.Errorf("required sequence eventworks.job_history_id_seq missing: %w", application.ErrInvalidConfig)
	}
	if len(actualTables) != len(knownTables) {
		return fmt.Errorf("eventworks table count %d does not match approved privilege matrix (%d): %w",
			len(actualTables), len(knownTables), application.ErrInvalidConfig)
	}
	for _, tname := range actualTables {
		if _, ok := knownTables[tname]; !ok {
			return fmt.Errorf("unclassified table eventworks.%s absent from approved runtime privilege matrix: %w",
				tname, application.ErrInvalidConfig)
		}
	}

	// Guard against unexpected functions/procedures in schema eventworks executable
	// by PUBLIC or any role in roleTree (including SECURITY DEFINER routines; F02-A).
	var unsafeFuncCount int
	if err := tx.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM pg_proc p
		JOIN pg_namespace n ON n.oid = p.pronamespace
		WHERE n.nspname = 'eventworks'
		  AND (
			  p.prosecdef
			  OR has_function_privilege('public', p.oid, 'EXECUTE')
			  OR EXISTS (
				  SELECT 1
				  FROM unnest($1::text[]) AS r(rolname)
				  WHERE has_function_privilege(r.rolname, p.oid, 'EXECUTE')
			  )
		  )
	`, roleTree).Scan(&unsafeFuncCount); err != nil {
		return mapPgError(err)
	}
	if unsafeFuncCount > 0 {
		return fmt.Errorf("schema eventworks contains %d unexpected privileged/executable function(s) accessible to PUBLIC or runtime role tree: %w",
			unsafeFuncCount, application.ErrInvalidConfig)
	}

	// 4. Verify PUBLIC and every reachable role against the approved table & column matrix.
	for _, spec := range matrix {
		fqTable := "eventworks." + spec.Table

		// PUBLIC must hold zero table-level OR column-level privileges on every eventworks table (F02-A).
		var pubTablePriv bool
		if err := tx.QueryRow(ctx, `
			SELECT has_table_privilege('public', $1, 'SELECT')
			    OR has_table_privilege('public', $1, 'INSERT')
			    OR has_table_privilege('public', $1, 'UPDATE')
			    OR has_table_privilege('public', $1, 'DELETE')
			    OR has_table_privilege('public', $1, 'TRUNCATE')
			    OR has_table_privilege('public', $1, 'REFERENCES')
			    OR has_table_privilege('public', $1, 'TRIGGER')
			    OR EXISTS (
				    SELECT 1
				    FROM information_schema.columns
				    WHERE table_schema = 'eventworks'
				      AND table_name = $2
				      AND (
					      has_column_privilege('public', $1, column_name, 'SELECT')
					   OR has_column_privilege('public', $1, column_name, 'INSERT')
					   OR has_column_privilege('public', $1, column_name, 'UPDATE')
					   OR has_column_privilege('public', $1, column_name, 'REFERENCES')
				      )
			    )
		`, fqTable, spec.Table).Scan(&pubTablePriv); err != nil {
			return mapPgError(err)
		}
		if pubTablePriv {
			return fmt.Errorf("PUBLIC holds unsafe table or column privileges on %s: %w", fqTable, application.ErrInvalidConfig)
		}

		for _, r := range roleTree {
			var canSel, canIns, canUpd, canForbidden bool
			if err := tx.QueryRow(ctx, `
				SELECT has_table_privilege($1, $2, 'SELECT'),
				       has_table_privilege($1, $2, 'INSERT'),
				       has_table_privilege($1, $2, 'UPDATE'),
				       (
					       has_table_privilege($1, $2, 'DELETE')
					    OR has_table_privilege($1, $2, 'TRUNCATE')
					    OR has_table_privilege($1, $2, 'REFERENCES')
					    OR has_table_privilege($1, $2, 'TRIGGER')
					    OR EXISTS (
						    SELECT 1
						    FROM information_schema.columns
						    WHERE table_schema = 'eventworks'
						      AND table_name = $3
						      AND has_column_privilege($1, $2, column_name, 'REFERENCES')
					    )
				       )
			`, r, fqTable, spec.Table).Scan(&canSel, &canIns, &canUpd, &canForbidden); err != nil {
				return mapPgError(err)
			}
			if canForbidden {
				return fmt.Errorf("role %q (reachable from %q) holds forbidden DELETE/TRUNCATE/REFERENCES/TRIGGER privilege on %s: %w",
					r, runtimeRole, fqTable, application.ErrInvalidConfig)
			}
			// Check table-level INSERT/UPDATE never exceed approved matrix.
			if !spec.AllowTableInsert && canIns {
				return fmt.Errorf("role %q (reachable from %q) holds forbidden table-level INSERT privilege on %s: %w",
					r, runtimeRole, fqTable, application.ErrInvalidConfig)
			}
			if !spec.AllowTableUpdate && canUpd {
				return fmt.Errorf("role %q (reachable from %q) holds forbidden table-level UPDATE privilege on %s: %w",
					r, runtimeRole, fqTable, application.ErrInvalidConfig)
			}
			// Check runtimeRole holds required table-level privileges.
			if r == runtimeRole {
				if spec.AllowSelect && !canSel {
					return fmt.Errorf("runtime role %q lacks required SELECT privilege on %s: %w", runtimeRole, fqTable, application.ErrInvalidConfig)
				}
				if spec.AllowTableInsert && !canIns {
					return fmt.Errorf("runtime role %q lacks required INSERT privilege on %s: %w", runtimeRole, fqTable, application.ErrInvalidConfig)
				}
				if spec.AllowTableUpdate && !canUpd {
					return fmt.Errorf("runtime role %q lacks required UPDATE privilege on %s: %w", runtimeRole, fqTable, application.ErrInvalidConfig)
				}
			}

			// Column-level INSERT checks.
			for _, col := range spec.DeniedInsertCols {
				var colIns bool
				if err := tx.QueryRow(ctx, `SELECT has_column_privilege($1, $2, $3, 'INSERT')`, r, fqTable, col).Scan(&colIns); err != nil {
					return mapPgError(err)
				}
				if colIns {
					return fmt.Errorf("role %q (reachable from %q) holds forbidden INSERT privilege on %s.%s: %w",
						r, runtimeRole, fqTable, col, application.ErrInvalidConfig)
				}
			}
			if r == runtimeRole {
				for _, col := range spec.AllowedInsertCols {
					var colIns bool
					if err := tx.QueryRow(ctx, `SELECT has_column_privilege($1, $2, $3, 'INSERT')`, r, fqTable, col).Scan(&colIns); err != nil {
						return mapPgError(err)
					}
					if !colIns {
						return fmt.Errorf("runtime role %q lacks required INSERT privilege on %s.%s: %w",
							runtimeRole, fqTable, col, application.ErrInvalidConfig)
					}
				}
			}

			// Column-level UPDATE checks (also inspect every table without AllowTableUpdate).
			for _, col := range spec.DeniedUpdateCols {
				var colUpd bool
				if err := tx.QueryRow(ctx, `SELECT has_column_privilege($1, $2, $3, 'UPDATE')`, r, fqTable, col).Scan(&colUpd); err != nil {
					return mapPgError(err)
				}
				if colUpd {
					return fmt.Errorf("role %q (reachable from %q) holds forbidden UPDATE privilege on immutable column %s.%s: %w",
						r, runtimeRole, fqTable, col, application.ErrInvalidConfig)
				}
			}
			if r == runtimeRole {
				for _, col := range spec.AllowedUpdateCols {
					var colUpd bool
					if err := tx.QueryRow(ctx, `SELECT has_column_privilege($1, $2, $3, 'UPDATE')`, r, fqTable, col).Scan(&colUpd); err != nil {
						return mapPgError(err)
					}
					if !colUpd {
						return fmt.Errorf("runtime role %q lacks required UPDATE privilege on %s.%s: %w",
							runtimeRole, fqTable, col, application.ErrInvalidConfig)
					}
				}
			}

			// Guard against stray column-level UPDATE/INSERT grants on read-only or append-only tables.
			if !spec.AllowTableUpdate && len(spec.AllowedUpdateCols) == 0 {
				var anyColUpd bool
				if err := tx.QueryRow(ctx, `
					SELECT EXISTS (
						SELECT 1
						FROM information_schema.columns
						WHERE table_schema = 'eventworks'
						  AND table_name = $2
						  AND has_column_privilege($1, $3, column_name, 'UPDATE')
					)
				`, r, spec.Table, fqTable).Scan(&anyColUpd); err != nil {
					return mapPgError(err)
				}
				if anyColUpd {
					return fmt.Errorf("role %q (reachable from %q) holds forbidden column-level UPDATE privilege on append-only/read-only table %s: %w",
						r, runtimeRole, fqTable, application.ErrInvalidConfig)
				}
			}
			if !spec.AllowTableInsert && len(spec.AllowedInsertCols) == 0 {
				var anyColIns bool
				if err := tx.QueryRow(ctx, `
					SELECT EXISTS (
						SELECT 1
						FROM information_schema.columns
						WHERE table_schema = 'eventworks'
						  AND table_name = $2
						  AND has_column_privilege($1, $3, column_name, 'INSERT')
					)
				`, r, spec.Table, fqTable).Scan(&anyColIns); err != nil {
					return mapPgError(err)
				}
				if anyColIns {
					return fmt.Errorf("role %q (reachable from %q) holds forbidden column-level INSERT privilege on %s: %w",
						r, runtimeRole, fqTable, application.ErrInvalidConfig)
				}
			}
		}
	}

	// 5. Verify sequence privileges (PUBLIC none; runtimeRole USAGE+SELECT only; no UPDATE/setval).
	var pubSeqPriv bool
	if err := tx.QueryRow(ctx, `
		SELECT has_sequence_privilege('public', 'eventworks.job_history_id_seq', 'USAGE')
		    OR has_sequence_privilege('public', 'eventworks.job_history_id_seq', 'SELECT')
		    OR has_sequence_privilege('public', 'eventworks.job_history_id_seq', 'UPDATE')
	`).Scan(&pubSeqPriv); err != nil {
		return mapPgError(err)
	}
	if pubSeqPriv {
		return fmt.Errorf("PUBLIC holds unsafe privileges on eventworks.job_history_id_seq: %w", application.ErrInvalidConfig)
	}
	for _, r := range roleTree {
		var hasUsage, hasSel, hasUpd bool
		if err := tx.QueryRow(ctx, `
			SELECT has_sequence_privilege($1, 'eventworks.job_history_id_seq', 'USAGE'),
			       has_sequence_privilege($1, 'eventworks.job_history_id_seq', 'SELECT'),
			       has_sequence_privilege($1, 'eventworks.job_history_id_seq', 'UPDATE')
		`, r).Scan(&hasUsage, &hasSel, &hasUpd); err != nil {
			return mapPgError(err)
		}
		if hasUpd {
			return fmt.Errorf("role %q (reachable from %q) holds forbidden UPDATE privilege on eventworks.job_history_id_seq: %w",
				r, runtimeRole, application.ErrInvalidConfig)
		}
		if r == runtimeRole && (!hasUsage || !hasSel) {
			return fmt.Errorf("runtime role %q lacks required USAGE/SELECT privilege on eventworks.job_history_id_seq: %w",
				runtimeRole, application.ErrInvalidConfig)
		}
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
