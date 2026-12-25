package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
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
	defer func() {
		unlockCtx, unlockCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, migrationAdvisoryLockKey)
		unlockCancel()
	}()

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
		return 0, mapPgError(err)
	}

	applied := make(map[int]string)
	maxApplied := 0
	rows, err := conn.Query(ctx, `SELECT version, checksum FROM eventworks.schema_migrations ORDER BY version ASC`)
	if err != nil {
		return 0, mapPgError(err)
	}
	for rows.Next() {
		var ver int
		var sum string
		if err := rows.Scan(&ver, &sum); err != nil {
			rows.Close()
			return 0, mapPgError(err)
		}
		applied[ver] = sum
		if ver > maxApplied {
			maxApplied = ver
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, mapPgError(err)
	}
	rows.Close()

	maxAvailable := files[len(files)-1].version
	if maxApplied > maxAvailable {
		return maxApplied, fmt.Errorf("database schema version %d exceeds supported version %d (no automatic downgrade): %w",
			maxApplied, maxAvailable, application.ErrInvalidConfig)
	}

	// Verify checksums of already-applied migrations.
	for _, mf := range files {
		if existingSum, ok := applied[mf.version]; ok {
			if existingSum != mf.checksum {
				return maxApplied, fmt.Errorf("migration %d checksum mismatch (database=%s, file=%s): %w",
					mf.version, existingSum, mf.checksum, application.ErrInvalidConfig)
			}
		}
	}

	// Apply missing migrations strictly in version order, each inside a transaction.
	currentVersion := maxApplied
	for _, mf := range files {
		if _, ok := applied[mf.version]; ok {
			continue
		}
		if mf.version < maxApplied {
			return currentVersion, fmt.Errorf("unapplied migration %d predates applied version %d: %w",
				mf.version, maxApplied, application.ErrInvalidConfig)
		}
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return currentVersion, mapPgError(err)
		}
		if _, err := tx.Exec(ctx, mf.sql); err != nil {
			rbCtx, rbCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = tx.Rollback(rbCtx)
			rbCancel()
			return currentVersion, fmt.Errorf("apply migration %d (%s): %w", mf.version, mf.name, mapPgError(err))
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO eventworks.schema_migrations (version, name, checksum) VALUES ($1, $2, $3)`,
			mf.version, mf.name, mf.checksum,
		); err != nil {
			rbCtx, rbCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = tx.Rollback(rbCtx)
			rbCancel()
			return currentVersion, fmt.Errorf("record migration %d: %w", mf.version, mapPgError(err))
		}
		if err := tx.Commit(ctx); err != nil {
			return currentVersion, fmt.Errorf("commit migration %d: %w", mf.version, mapPgError(err))
		}
		currentVersion = mf.version
	}

	return currentVersion, nil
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

// GrantRuntimeRoleSQL returns least-privilege PR05 SQL GRANT statements for a
// dedicated non-owner runtime role (Decision O):
//   - No DDL, no DELETE, no TRUNCATE.
//   - Column-scoped UPDATE on eventworks.jobs limited strictly to mutable T2-T9
//     lifecycle/lease/capacity/failure columns so immutable identity, owner, input,
//     and pinned revision columns remain protected by PostgreSQL privileges.
//   - Column-scoped UPDATE on eventworks.publications limited strictly to mutable
//     T6-T9 lifecycle/lease/receipt/failure columns so immutable event_id, job_id,
//     topic, partition_key, value_bytes, headers, and created_at remain protected
//     by PostgreSQL privileges (SQLSTATE 42501).
//   - SELECT/INSERT only on immutable results, idempotency_keys, pipeline_revisions,
//     and append-only job_history.
func GrantRuntimeRoleSQL(runtimeRole string) (string, error) {
	if !isSafePGIdentifier(runtimeRole) {
		return "", fmt.Errorf("unsafe PostgreSQL role identifier %q: %w", runtimeRole, application.ErrInvalidConfig)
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
