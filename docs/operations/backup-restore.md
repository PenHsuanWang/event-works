# EventWorks PostgreSQL Backup, Restore, and Z-1 Retention Runbook

Status: **Approved Z-1 development/staging retention & backup/restore runbook** (EW-PR07, Decision Z-1). Live isolated PostgreSQL `pg_dump`/`pg_restore` execution remains **UNEXECUTED** on this local host (`pg_dump`/`pg_restore` and running Docker daemon unavailable locally; see [verification](../verification.md)).

> [!IMPORTANT]
> **Decision Z-1 Production Limitation:** Option Z-1 (schema version 5, `migrations/0001–0005` preserved byte-for-byte, `retention = UNSET`, zero automatic purge, no `eventworks purge` CLI) is approved for bounded development and staging qualification only. It is **not** blanket approval for indefinite production retention. Physical payload retention durations, legal data-class policies, idempotency replay expiry, and destructive maintenance require a separate approved owner decision before production release.

## 1. Z-1 Retention Policy & Fail-Closed Capacity Behavior
- **Retained data classes (no automatic deletion):**
  - `eventworks.jobs` (`input_bytes`, metadata, lifecycle state, failure/retry metadata)
  - `eventworks.results` (`data_bytes`, processor/schema digests)
  - `eventworks.publications` (immutable event envelope `value_bytes`, `partition_key`, `headers`, Kafka ACK receipts)
  - `eventworks.job_history` (append-only lifecycle & retry audit trail)
  - `eventworks.idempotency_keys` (exact SHA-256 request body digests)
  - `eventworks.pipeline_revisions` (immutable historical pipeline snapshots)
  - `eventworks.pipeline_activations`, `eventworks.config_activation_state`, `eventworks.capacity`, `eventworks.schema_migrations`
- **Read-side tombstone preservation:** `jobs.input_purged_at` and `jobs.result_purged_at` (Migration `0005`) remain read-only for `ew_runtime` (PostgreSQL `SQLSTATE 42501` denies runtime mutation) and must never be populated without a future approved maintenance operation.
- **Fail-closed storage ceiling:** When logical stored bytes or active job slots reach the configured ceiling (`runtime.max_logical_bytes`, `runtime.max_active_jobs`), EventWorks rejects new T1 admissions cleanly without silently deleting active jobs, non-ACKed publications, unexpired idempotency keys, or audit history. Operators monitor physical DB disk, index bloat, and WAL independently of logical byte caps.

## 2. Backup Scope & Execution Procedure (`pg_dump`)
Execute backups exclusively against authorized databases using dedicated read/backup credentials (never commit credentials or target production from unapproved hosts).

### Required Metadata to Record for Every Backup
Record alongside the backup artifact:
1. Timestamp (UTC RFC3339) and environment identity.
2. PostgreSQL server version (`SELECT version();`) and `pg_dump --version`.
3. Applied schema version (`SELECT MAX(version) FROM eventworks.schema_migrations;` — must equal `5`).
4. Current `eventworks.config_activation_state` (`generation`, `config_digest`).
5. Logical capacity snapshot (`SELECT active_jobs, reserved_bytes, committed_bytes, integrity_blocked FROM eventworks.capacity WHERE id = 1;`).
6. SHA-256 checksum of the dump archive (`shasum -a 256` / `sha256sum`).

### Snapshot-Consistent Custom-Format Dump
`pg_dump --format=custom` executes inside a single `REPEATABLE READ` snapshot transaction so all tables in schema `eventworks` (`jobs`, `results`, `publications`, `idempotency_keys`, `job_history`, `capacity`, `pipeline_revisions`, `pipeline_activations`, `config_activation_state`, `schema_migrations`) are point-in-time consistent relative to each other.

```bash
export PGSSLMODE=verify-full
BACKUP_FILE="eventworks_schema5_$(date -u +%Y%m%dT%H%M%SZ).dump"

pg_dump \
  --format=custom \
  --compress=6 \
  --schema=eventworks \
  --no-owner \
  --no-privileges \
  --file="${BACKUP_FILE}" \
  "${EVENTWORKS_BACKUP_DSN}"

sha256sum "${BACKUP_FILE}" > "${BACKUP_FILE}.sha256"
```

## 3. Isolated Restore Procedure (`pg_restore`)

> [!CAUTION]
> **Never overwrite a live or production database.** Restore strictly into a clean, isolated destination database after stopping or isolating all EventWorks writers targeting that destination.

### Step 3.1 — Verify Archive Checksum & Isolate Writers
1. Verify archive integrity:
   ```bash
   sha256sum -c "${BACKUP_FILE}.sha256"
   ```
2. Confirm zero active EventWorks runtime instances (HTTP admission, workers, publication relays) are connected to the restore target database.

### Step 3.2 — Restore Schema & Re-Apply Least-Privilege Runtime Grants
1. Restore into a clean target database using the dedicated migrator role (`EVENTWORKS_MIGRATOR_DSN`):
   ```bash
   pg_restore \
     --format=custom \
     --exit-on-error \
     --single-transaction \
     --no-owner \
     --no-privileges \
     --dbname="${EVENTWORKS_RESTORE_MIGRATOR_DSN}" \
     "${BACKUP_FILE}"
   ```
2. Run `eventworks migrate` against the restored database to verify the full migration ledger (`0001–0005` checksums) and atomically re-apply least-privilege column-scoped grants for `EVENTWORKS_RUNTIME_ROLE` (`ew_runtime`):
   ```bash
   EVENTWORKS_MIGRATOR_DSN="${EVENTWORKS_RESTORE_MIGRATOR_DSN}" \
   EVENTWORKS_RUNTIME_ROLE="ew_runtime" \
   EVENTWORKS_MIGRATE_REQUIRE_TLS="true" \
   eventworks migrate
   ```

### Step 3.3 — Authoritative Post-Restore Integrity Verification
Verify all ten persistent surfaces before enabling any runtime instance:
1. **Migration ledger:** `SELECT version, name, checksum FROM eventworks.schema_migrations ORDER BY version;` (exact versions `1..5`, matching embedded checksums).
2. **Immutable revisions:** `SELECT COUNT(*) FROM eventworks.pipeline_revisions;` matches source snapshot.
3. **Configuration-generation fence:** `SELECT generation, config_digest FROM eventworks.config_activation_state WHERE id = 1;` matches approved runtime `config_generation` (preventing stale startup publication).
4. **Jobs, results, publications, receipts, history, idempotency:** row counts and `COMPLETED`/`PUBLISH_PENDING`/`ACKED` totals match the backup snapshot; every `ACKED` publication has non-null `ack_topic`, `ack_partition`, `ack_offset`, `ack_at`.
5. **Authoritative capacity & artifact reconciliation:** Start EventWorks runtime (or run `NewStore` startup gate), which executes `ReconcileCapacity` automatically before admitting traffic.
   - If `ReconcileCapacity` succeeds with `integrity_blocked = false`, accounting, BYTEA lengths, reservations, and paired job/publication invariants are verified.
   - **Never silently repair counters or clear `integrity_blocked` manually** if drift is detected; investigate root cause before proceeding.

## 4. Kafka Redelivery & Distributed Recovery Semantics
EventWorks does **not** claim distributed exactly-once backup or recovery across PostgreSQL and external Kafka (Decisions N & Z-1):
- If a restored PostgreSQL snapshot predates a Kafka broker ACK commit (T7), a publication that already reached Kafka may appear as `PENDING`, `SENDING`, or `RETRYING` in the restored database.
- Upon relay activation (after lease expiry where applicable), EventWorks will republish the **byte-identical immutable event** (`event_id`, `topic`, `partition_key`, `value_bytes`, `headers`) without re-executing the processor.
- Downstream Kafka consumers **must deduplicate by stable `event_id`**.
- Do not activate restored writers while an older instance is still publishing from a diverged database state.
