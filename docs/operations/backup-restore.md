# EventWorks PostgreSQL Backup, Restore, and Z-1 Retention Runbook

Status: **Approved Z-1 development/staging retention & backup/restore runbook** (EW-PR07, Decision Z-1, hardened for F07). Live isolated PostgreSQL `pg_dump`/`pg_restore` execution remains **UNEXECUTED** on this local host (`pg_dump`/`pg_restore` and running Docker daemon unavailable locally; see [verification](../verification.md)).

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
- **Fail-closed storage ceiling:** When logical stored bytes or active job slots reach the configured ceiling (`runtime.max_logical_bytes`, `runtime.max_active_jobs`), EventWorks rejects new T1 admissions (`429 CAPACITY_EXCEEDED`) without silently deleting active jobs, non-ACKed publications, unexpired idempotency keys, or audit history. Operators monitor physical DB disk, index bloat, and WAL independently of logical byte caps.

## 2. Backup Scope & Snapshot-Consistent Execution (`pg_dump`)
Execute backups exclusively against authorized databases using dedicated read/backup credentials (never commit credentials or target production from unapproved hosts).

### Snapshot Consistency Relationship Between Metadata and `pg_dump` (F07)
`pg_dump --format=custom` executes inside a single `REPEATABLE READ` snapshot transaction, so every table dumped inside the archive is mutually point-in-time consistent. **Important:** Ad-hoc `psql` metadata queries executed before or after `pg_dump` observe a *different* point-in-time snapshot on an active database.

To record exact snapshot-consistent metadata alongside the dump, either:
1. **Synchronized snapshot export (preferred on active DBs):** Open a `REPEATABLE READ READ ONLY` transaction, call `SELECT pg_export_snapshot();`, query metadata inside that exact transaction (`schema_migrations`, `config_activation_state`, `capacity`, table row counts), and pass `--snapshot=<snapshot_id>` to `pg_dump` while keeping the metadata transaction open until `pg_dump` attaches; **OR**
2. **Post-restore snapshot inspection:** Record non-transactional environment coordinates (`UTC timestamp`, `pg_dump --version`, `SELECT version()`, SHA-256 checksum) at dump time, and capture exact transactional row/capacity/fence counts directly from the isolated restored database before activating any writer.

### Custom-Format Dump Command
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

## 3. Isolated Restore & Non-Active Verification Sequence (`pg_restore`, F07)

> [!CAUTION]
> **Never overwrite a live or production database.** Never start `EVENTWORKS_BUSINESS_ENABLED=true` against a restored database before completing all integrity verification steps below and obtaining explicit operator approval—activating the business runtime immediately starts processing workers and Kafka publication relays.

### Step 3.1 — Verify Archive Integrity & Isolate All Writers
1. Verify archive checksum:
   ```bash
   sha256sum -c "${BACKUP_FILE}.sha256"
   ```
2. Confirm zero active EventWorks runtime instances (HTTP admission, workers, publication relays) target the restore destination database.

### Step 3.2 — Restore Into Clean Isolated Destination & Re-Apply Verified Grants
1. Restore inside a single transaction using dedicated migrator credentials (`EVENTWORKS_RESTORE_MIGRATOR_DSN`):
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
2. Run `eventworks migrate` (which starts **zero** HTTP listeners, workers, or Kafka relays) against the restored database to verify the complete `0001–0005` migration ledger checksums, validate the `ew_runtime` role privilege matrix (including `PUBLIC` and inherited/SET ROLE checks), and atomically re-apply least-privilege grants:
   ```bash
   EVENTWORKS_MIGRATOR_DSN="${EVENTWORKS_RESTORE_MIGRATOR_DSN}" \
   EVENTWORKS_RUNTIME_ROLE="ew_runtime" \
   EVENTWORKS_MIGRATE_REQUIRE_TLS="true" \
   eventworks migrate
   ```

### Step 3.3 — Pre-Activation Authoritative Integrity Verification (Zero Workers/Relays Running)
While **no** business workers or Kafka publication relays are running, verify all ten persistent surfaces on the isolated restored database:
1. **Migration ledger:** `SELECT version, name, checksum FROM eventworks.schema_migrations ORDER BY version;` confirms exact versions `1..5` matching embedded checksums.
2. **Immutable revisions:** `SELECT COUNT(*) FROM eventworks.pipeline_revisions;` matches expected snapshot.
3. **Configuration-generation fence:** `SELECT generation, config_digest FROM eventworks.config_activation_state WHERE id = 1;` matches the approved configuration generation intended for activation (preventing stale startup publication).
4. **Jobs, results, publications, receipts, audit history, idempotency:** verify row counts across `jobs`, `results`, `publications`, `job_history`, and `idempotency_keys`; confirm every `ACKED` publication has non-null `ack_topic`, `ack_partition`, `ack_offset`, `ack_at` and its owning job is `COMPLETED`; confirm every `PUBLISH_PENDING`/`PUBLISH_RETRYING` job has its paired `results` and `publications` row.
5. **Authoritative `ReconcileCapacity` gate (without starting relays):** Run an isolated read/reconcile verification (e.g., `postgres.NewStore` in an isolated verification test harness or read-only capacity audit SQL matching `ReconcileCapacity`) to confirm `eventworks.capacity.integrity_blocked = FALSE`, exact active slot count, exact `BYTEA` lengths, and exact revision-derived reservations.
   - **Never silently repair counters or manually clear `integrity_blocked`.** If drift is detected, keep business runtime disabled and escalate for root-cause investigation.

### Step 3.4 — Explicit Operator Approval Before Activating Restored Runtime
Only after Steps 3.1–3.3 pass and the operator explicitly confirms that no competing runtime is connected to a diverged database/Kafka state may `EVENTWORKS_BUSINESS_ENABLED=true` be enabled against the restored database.

## 4. Pre-T4 vs Post-T4 Restore Points & Kafka Redelivery Semantics (F07)
EventWorks does **not** claim distributed exactly-once backup or recovery across PostgreSQL and external Kafka (Decisions N & Z-1). Recovery behavior depends strictly on where each job stood at the restored snapshot point:

| Restored Job State | Outbox Present? | Recovery Behavior Upon Authorized Activation | Redelivery Identity Guarantee |
|---|---|---|---|
| **Pre-T4** (`ACCEPTED`, `PROCESSING`, `PROCESS_RETRYING`) | **No** (no `results` or `publications` row yet) | Processing worker claims (after expired lease recovery where applicable), re-executes the pinned immutable processor revision, and commits T4 with a **newly generated `event_id`** | **No pre-existing `event_id`:** if the original pre-backup runtime had already committed T4 and published after the backup timestamp, a second logical event with a **new `event_id`** can be produced by the restored runtime |
| **Post-T4 / Pre-T7** (`PUBLISH_PENDING`, `PUBLISH_RETRYING` with `PENDING`/`RETRYING`/`SENDING` publication) | **Yes** (immutable `publications` row present) | Relay claims (after lease expiry where applicable) and publishes the **byte-identical immutable outbox record** (`event_id`, `topic`, `partition_key`, `value_bytes`, `headers`) without re-executing the processor | **Stable immutable `event_id`:** if the broker had already ACKed the event after the backup timestamp, Kafka receives a duplicate with the **exact same `event_id`**; downstream consumers **must deduplicate by `event_id`** |
| **Post-T7** (`COMPLETED` with `ACKED` receipt) | **Yes** (`ACKED`) | Terminal; never re-processed or re-published | Already durably receipted in snapshot |

Therefore:
- Claim stable immutable redelivery identity **only** for post-T4 restored rows whose `publications` record is present in the restored snapshot.
- Always stop or isolate competing writers before activating a restored runtime so pre-T4 jobs cannot be processed twice by two diverged databases.
- Downstream Kafka consumers must remain idempotent and deduplicate by `event_id` (and business entity keys where pre-T4 snapshot rollback is possible).
