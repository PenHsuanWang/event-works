package postgres_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/authjwt"
	"github.com/PenHsuanWang/event-works/internal/adapter/inbound/httpapi"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/schema"
	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/passthrough"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
	"github.com/PenHsuanWang/event-works/migrations"
)

type pgEnv struct {
	migratorDSN string
	runtimeDSN  string
	runtimeRole string
	target      validatedDestructiveTarget
}

func requireRealPostgres(t *testing.T) pgEnv {
	t.Helper()
	mig := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_PG_MIGRATOR_DSN"))
	run := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_PG_RUNTIME_DSN"))
	role := strings.TrimSpace(os.Getenv("EVENTWORKS_TEST_PG_RUNTIME_ROLE"))
	if role == "" {
		role = "ew_runtime"
	}
	if mig == "" || run == "" {
		t.Skip("real PostgreSQL integration test requires EVENTWORKS_TEST_PG_MIGRATOR_DSN and EVENTWORKS_TEST_PG_RUNTIME_DSN")
	}
	// F05-B & F11: Validate effective parsed pgx connection identities, roles, and opt-in token.
	target, err := validateDestructiveTestEnv(os.Getenv(destructiveOptInEnv), mig, run, role)
	if err != nil {
		t.Fatalf("F05-B/F11 destructive test safety gate blocked execution: %v", err)
	}
	return pgEnv{migratorDSN: mig, runtimeDSN: run, runtimeRole: role, target: target}
}

func testPGConfig(dsn string) postgres.Config {
	return postgres.Config{
		DSN:                   dsn,
		MaxConns:              10,
		MinConns:              0,
		ConnectTimeout:        5 * time.Second,
		OperationTimeout:      2 * time.Second,
		LockTimeout:           1 * time.Second,
		StatementTimeout:      2 * time.Second,
		MaxConnLifetime:       10 * time.Minute,
		MaxConnIdleTime:       2 * time.Minute,
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		ExpectedSchemaVersion: postgres.CurrentSchemaVersion,
	}
}

// resetAndMigrate drops eventworks schema via migrator, applies canonical
// migrations.FS, and grants least-privilege runtime permissions to ew_runtime.
func resetAndMigrate(t *testing.T, env pgEnv) (*pgxpool.Pool, *postgres.Store) {
	t.Helper()
	ctx := context.Background()
	migPool, err := postgres.OpenPool(ctx, testPGConfig(env.migratorDSN))
	if err != nil {
		t.Fatalf("open migrator pool: %v", err)
	}
	t.Cleanup(migPool.Close)

	// F05-B & F11: Verify live database identity, effective port, distinct roles, AND
	// PostgreSQL isolation marker on BOTH migrator and runtime connections BEFORE DROP SCHEMA.
	verifyLiveConn := func(label string, pool *pgxpool.Pool, wantUser string) int {
		var actualDB, actualUser string
		var srvPort int
		var dbComment *string
		if err := pool.QueryRow(ctx, `
			SELECT current_database(), current_user, COALESCE(inet_server_port(), 0), shobj_description(oid, 'pg_database')
			FROM pg_database
			WHERE datname = current_database()`,
		).Scan(&actualDB, &actualUser, &srvPort, &dbComment); err != nil {
			t.Fatalf("F11 verify live %s connection identity: %v", label, err)
		}
		if actualDB != env.target.Database || actualUser != wantUser || dbComment == nil || *dbComment != disposableDBCommentTag {
			gotComment := "<nil>"
			if dbComment != nil {
				gotComment = *dbComment
			}
			t.Fatalf("F11 refused destructive reset (%s): db=%q (want %q), user=%q (want %q), comment=%q (want %q)",
				label, actualDB, env.target.Database, actualUser, wantUser, gotComment, disposableDBCommentTag)
		}
		return srvPort
	}
	migPort := verifyLiveConn("migrator", migPool, env.target.MigratorUser)
	rtCheckPool, err := postgres.OpenPool(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("F11 open runtime check pool: %v", err)
	}
	rtPort := verifyLiveConn("runtime", rtCheckPool, env.target.RuntimeUser)
	rtCheckPool.Close()
	if migPort != rtPort {
		t.Fatalf("F11 refused destructive reset: live migrator port (%d) != runtime port (%d)", migPort, rtPort)
	}

	if _, err := migPool.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`); err != nil {
		t.Fatalf("drop eventworks schema: %v", err)
	}
	ver, err := postgres.Migrate(ctx, migPool, migrations.FS)
	if err != nil {
		t.Fatalf("Migrate fresh schema: %v", err)
	}
	if ver != postgres.CurrentSchemaVersion {
		t.Fatalf("migrated version = %d, want %d", ver, postgres.CurrentSchemaVersion)
	}
	grantSQL, err := postgres.GrantRuntimeRoleSQL(env.runtimeRole)
	if err != nil {
		t.Fatalf("GrantRuntimeRoleSQL: %v", err)
	}
	if _, err := migPool.Exec(ctx, grantSQL); err != nil {
		t.Fatalf("apply runtime grants: %v", err)
	}

	runtimeStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open runtime store: %v", err)
	}
	t.Cleanup(runtimeStore.Close)
	return migPool, runtimeStore
}

func loadDraftFile(t *testing.T, rel string) []byte {
	t.Helper()
	p := filepath.Join("..", "..", "..", "..", "docs", "design", "draft", rel)
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read draft file %s: %v", rel, err)
	}
	return b
}

func makeTransformSnapshot(t *testing.T, pipeName, revStr string, maxAttempts int, deadline time.Duration) application.PipelineRevisionSnapshot {
	t.Helper()
	pipe, err := domain.ParsePipelineID(pipeName)
	if err != nil {
		t.Fatalf("ParsePipelineID: %v", err)
	}
	rev, err := domain.ParsePipelineRevision(revStr)
	if err != nil {
		t.Fatalf("ParsePipelineRevision: %v", err)
	}
	procID, _ := domain.ParseProcessorID("transform")
	procVer, _ := domain.ParseProcessorVersion("1.0.0")
	procKey, _ := domain.NewProcessorKey(procID, procVer)

	snap, err := (application.PipelineRevisionSnapshot{
		Pipeline:               pipe,
		Revision:               rev,
		Processor:              procKey,
		InputSchemaID:          "input-v1",
		InputSchemaBytes:       loadDraftFile(t, "input-v1.schema.json"),
		OutputSchemaID:         "output-v1",
		OutputSchemaBytes:      loadDraftFile(t, "output-v1.schema.json"),
		EventType:              "data.processed",
		EventSchemaVersion:     application.CanonicalEventSchemaVersion,
		EventSource:            application.CanonicalEventSource,
		Topic:                  "eventworks.data.processed",
		KeyField:               "entity_id",
		MaxProcessingAttempts:  maxAttempts,
		ProcessingDeadline:     deadline,
		MaxPublicationAttempts: 3,
		PublicationDeadline:    120 * time.Second,
		MaxResultBytes:         131072,
		MaxEventValueBytes:     262144,
	}).Finalize()
	if err != nil {
		t.Fatalf("Finalize snapshot: %v", err)
	}
	return snap
}

func makeTestAuthorizer(t *testing.T) *application.PolicyAuthorizer {
	t.Helper()
	pipe, _ := domain.ParsePipelineID("default-transform")
	pipe2, _ := domain.ParsePipelineID("other-pipeline")
	authz, err := application.NewPolicyAuthorizer(
		map[string]application.RoleGrant{
			"submitter": {
				Capabilities:     []application.Capability{application.CapSubmitPipeline, application.CapReadOwnJob},
				AllowedPipelines: []domain.PipelineID{pipe, pipe2},
			},
			"reader_only": {
				Capabilities:     []application.Capability{application.CapReadOwnJob},
				AllowedPipelines: []domain.PipelineID{pipe},
			},
			"operator": {
				Capabilities:      []application.Capability{application.CapReadAllJobs, application.CapRetryProcessing, application.CapRetryPublication},
				AllowAllPipelines: true,
			},
		},
		nil,
	)
	if err != nil {
		t.Fatalf("NewPolicyAuthorizer: %v", err)
	}
	return authz
}

func makePrincipal(t *testing.T, sub string, roles ...string) application.Principal {
	t.Helper()
	p, err := application.NewPrincipal("https://idp.eventworks.test", sub, roles, nil)
	if err != nil {
		t.Fatalf("NewPrincipal: %v", err)
	}
	return p
}

// =============================================================================
// Q-04E: Migrations, Mutual Exclusion, Rollback, Incompatible Version, Least-Privilege Roles, Timeouts
// =============================================================================
func TestPostgresQ04EMigrationsAndLeastPrivilegeRoles(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	// 1. Repeat invocation safety (idempotent at CurrentSchemaVersion=2).
	ver, err := postgres.Migrate(ctx, migPool, migrations.FS)
	if err != nil || ver != postgres.CurrentSchemaVersion {
		t.Fatalf("repeat Migrate = (%d, %v), want (%d, nil)", ver, err, postgres.CurrentSchemaVersion)
	}

	// 2. Concurrent migration mutual exclusion via PostgreSQL advisory lock.
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, mErr := postgres.Migrate(ctx, migPool, migrations.FS)
			if mErr != nil {
				errs <- mErr
				return
			}
			if v != postgres.CurrentSchemaVersion {
				errs <- fmt.Errorf("unexpected version %d", v)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent Migrate failed: %v", e)
	}

	// 3. Test-only failed migration rollback (0005_bad.sql creates a table then fails).
	m1Raw, err := migrations.FS.ReadFile("0001_initial.sql")
	if err != nil {
		t.Fatalf("read 0001_initial.sql: %v", err)
	}
	m2Raw, err := migrations.FS.ReadFile("0002_capacity_integrity_gate.sql")
	if err != nil {
		t.Fatalf("read 0002_capacity_integrity_gate.sql: %v", err)
	}
	m3Raw, err := migrations.FS.ReadFile("0003_publication_runtime.sql")
	if err != nil {
		t.Fatalf("read 0003_publication_runtime.sql: %v", err)
	}
	m4Raw, err := migrations.FS.ReadFile("0004_config_set_fencing.sql")
	if err != nil {
		t.Fatalf("read 0004_config_set_fencing.sql: %v", err)
	}
	m5Raw, err := migrations.FS.ReadFile("0005_operations_query_support.sql")
	if err != nil {
		t.Fatalf("read 0005_operations_query_support.sql: %v", err)
	}
	badFS := fstest.MapFS{
		"0001_initial.sql":                  &fstest.MapFile{Data: m1Raw},
		"0002_capacity_integrity_gate.sql":  &fstest.MapFile{Data: m2Raw},
		"0003_publication_runtime.sql":      &fstest.MapFile{Data: m3Raw},
		"0004_config_set_fencing.sql":       &fstest.MapFile{Data: m4Raw},
		"0005_operations_query_support.sql": &fstest.MapFile{Data: m5Raw},
		"0006_bad.sql": &fstest.MapFile{Data: []byte(`
			CREATE TABLE eventworks.should_rollback (id INT PRIMARY KEY);
			SELECT 1 / 0;
		`)},
	}
	if _, err := postgres.Migrate(ctx, migPool, badFS); err == nil {
		t.Fatal("expected failing migration 0006_bad.sql to fail")
	}
	var rolledBackTableExists bool
	if err := migPool.QueryRow(ctx, `SELECT to_regclass('eventworks.should_rollback') IS NOT NULL`).Scan(&rolledBackTableExists); err != nil {
		t.Fatalf("check rolled back table: %v", err)
	}
	if rolledBackTableExists {
		t.Fatal("failed migration did NOT roll back CREATE TABLE")
	}
	var maxVer int
	if err := migPool.QueryRow(ctx, `SELECT MAX(version) FROM eventworks.schema_migrations`).Scan(&maxVer); err != nil || maxVer != postgres.CurrentSchemaVersion {
		t.Fatalf("schema_migrations version after rollback = (%d, %v), want (%d, nil)", maxVer, err, postgres.CurrentSchemaVersion)
	}

	// 3b. Real populated upgrade evidence: v2 -> v3 -> v4 preserving all rows,
	// preserving 0001/0002/0003 checksums verbatim, initializing config_activation_state
	// at generation=0 without altering existing activations/jobs/capacity, and verifying
	// column-scoped least-privilege grants on config_activation_state (Decision R / F09).
	t.Run("upgrade_populated_v2_to_v3_to_v4_preserves_rows_checksums_and_privileges", func(t *testing.T) {
		if _, err := migPool.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`); err != nil {
			t.Fatalf("drop for upgrade test: %v", err)
		}
		v2OnlyFS := fstest.MapFS{
			"0001_initial.sql":                 &fstest.MapFile{Data: m1Raw},
			"0002_capacity_integrity_gate.sql": &fstest.MapFile{Data: m2Raw},
		}
		v2, err := postgres.Migrate(ctx, migPool, v2OnlyFS)
		if err != nil || v2 != 2 {
			t.Fatalf("v2-only Migrate = (%d, %v), want (2, nil)", v2, err)
		}
		var sum1Before, sum2Before string
		_ = migPool.QueryRow(ctx, `SELECT checksum FROM eventworks.schema_migrations WHERE version=1`).Scan(&sum1Before)
		_ = migPool.QueryRow(ctx, `SELECT checksum FROM eventworks.schema_migrations WHERE version=2`).Scan(&sum2Before)

		// Populate synthetic PR04 v2 dataset before upgrading to v3.
		if _, err := migPool.Exec(ctx, `
			INSERT INTO eventworks.pipeline_revisions (
				pipeline_id, revision, digest, processor_id, processor_version,
				input_schema_id, input_schema_digest, input_schema_bytes,
				output_schema_id, output_schema_digest, output_schema_bytes,
				additional_schemas, event_type, event_schema_version, event_source,
				topic, key_field, max_processing_attempts, processing_deadline_seconds,
				max_publication_attempts, publication_deadline_seconds, max_result_bytes, max_event_value_bytes
			) VALUES (
				'upg-pipe', '1', repeat('a', 64), 'transform', '1.0.0',
				'in-v1', repeat('b', 64), '{"type":"object"}'::bytea,
				'out-v1', repeat('c', 64), '{"type":"object"}'::bytea,
				'{}'::jsonb, 'eventworks.job.processed', '1.0', 'event-works',
				'eventworks.test.processed.v1', 'entity_id', 3, 120, 5, 600, 131072, 262144
			);
			INSERT INTO eventworks.pipeline_activations (pipeline_id, active_revision, enabled)
			VALUES ('upg-pipe', '1', TRUE);
			INSERT INTO eventworks.jobs (
				id, principal_issuer, principal_subject, pipeline_id, pipeline_revision,
				input_bytes, metadata, correlation_id, status,
				process_attempt_total, process_generation, process_generation_attempt, max_attempts,
				processing_deadline, next_at, input_bytes_len, reserved_bytes, committed_bytes
			) VALUES (
				'job_upgrade_0001', 'https://idp.test', 'alice', 'upg-pipe', '1',
				'{"entity_id":"u1","value":42}'::bytea, '{}'::jsonb, 'corr-upg-1', 'PUBLISH_PENDING',
				1, 1, 1, 3,
				now() + interval '120 seconds', now(),
				octet_length('{"entity_id":"u1","value":42}'::bytea), 0,
				octet_length('{"entity_id":"u1","processed_value":42}'::bytea) + octet_length('{"event_id":"evt_upgrade_0001","job_id":"job_upgrade_0001"}'::bytea)
			);
			INSERT INTO eventworks.idempotency_keys (
				principal_issuer, principal_subject, pipeline_id, idempotency_key, body_sha256, job_id
			) VALUES (
				'https://idp.test', 'alice', 'upg-pipe', 'upg-key-1', decode(repeat('d', 64), 'hex'), 'job_upgrade_0001'
			);
			INSERT INTO eventworks.results (job_id, data_bytes, output_schema_digest, processor_id, processor_version)
			VALUES ('job_upgrade_0001', '{"entity_id":"u1","processed_value":42}'::bytea, repeat('c', 64), 'transform', '1.0.0');
			INSERT INTO eventworks.publications (
				event_id, job_id, topic, partition_key, value_bytes, headers,
				state, attempt_total, generation, generation_attempt, max_attempts, deadline, next_at
			) VALUES (
				'evt_upgrade_0001', 'job_upgrade_0001', 'eventworks.test.processed.v1', 'u1'::bytea,
				'{"event_id":"evt_upgrade_0001","job_id":"job_upgrade_0001"}'::bytea, '{"event_id":"evt_upgrade_0001"}'::jsonb,
				'PENDING', 0, 1, 0, 5, now() + interval '600 seconds', now()
			);
			UPDATE eventworks.capacity SET
				active_jobs = 1,
				actual_logical_bytes = octet_length('{"entity_id":"u1","value":42}'::bytea) + octet_length('{"entity_id":"u1","processed_value":42}'::bytea) + octet_length('{"event_id":"evt_upgrade_0001","job_id":"job_upgrade_0001"}'::bytea),
				reserved_logical_bytes = 0
			WHERE id = 1;
		`); err != nil {
			t.Fatalf("seed populated v2 rows: %v", err)
		}

		// Step A: Upgrade cleanly from v2 -> v3 first and capture v3 checksum!
		v3OnlyFS := fstest.MapFS{
			"0001_initial.sql":                 &fstest.MapFile{Data: m1Raw},
			"0002_capacity_integrity_gate.sql": &fstest.MapFile{Data: m2Raw},
			"0003_publication_runtime.sql":     &fstest.MapFile{Data: m3Raw},
		}
		v3, err := postgres.Migrate(ctx, migPool, v3OnlyFS)
		if err != nil || v3 != 3 {
			t.Fatalf("upgrade 2->3 Migrate = (%d, %v), want (3, nil)", v3, err)
		}
		var sum3Before string
		_ = migPool.QueryRow(ctx, `SELECT checksum FROM eventworks.schema_migrations WHERE version=3`).Scan(&sum3Before)

		// Step B: Upgrade cleanly from v3 -> v4 first and capture v4 checksum!
		v4OnlyFS := fstest.MapFS{
			"0001_initial.sql":                 &fstest.MapFile{Data: m1Raw},
			"0002_capacity_integrity_gate.sql": &fstest.MapFile{Data: m2Raw},
			"0003_publication_runtime.sql":     &fstest.MapFile{Data: m3Raw},
			"0004_config_set_fencing.sql":      &fstest.MapFile{Data: m4Raw},
		}
		v4, err := postgres.Migrate(ctx, migPool, v4OnlyFS)
		if err != nil || v4 != 4 {
			t.Fatalf("upgrade 3->4 Migrate = (%d, %v), want (4, nil)", v4, err)
		}
		var sum4Before string
		_ = migPool.QueryRow(ctx, `SELECT checksum FROM eventworks.schema_migrations WHERE version=4`).Scan(&sum4Before)

		// Step C: Upgrade populated v4 -> v5 with full canonical migrations.FS!
		v5, err := postgres.Migrate(ctx, migPool, migrations.FS)
		if err != nil || v5 != postgres.CurrentSchemaVersion {
			t.Fatalf("upgrade 4->5 Migrate = (%d, %v), want (%d, nil)", v5, err, postgres.CurrentSchemaVersion)
		}
		var sum1After, sum2After, sum3After, sum4After string
		_ = migPool.QueryRow(ctx, `SELECT checksum FROM eventworks.schema_migrations WHERE version=1`).Scan(&sum1After)
		_ = migPool.QueryRow(ctx, `SELECT checksum FROM eventworks.schema_migrations WHERE version=2`).Scan(&sum2After)
		_ = migPool.QueryRow(ctx, `SELECT checksum FROM eventworks.schema_migrations WHERE version=3`).Scan(&sum3After)
		_ = migPool.QueryRow(ctx, `SELECT checksum FROM eventworks.schema_migrations WHERE version=4`).Scan(&sum4After)
		if sum1Before != sum1After || sum2Before != sum2After || sum3Before != sum3After || sum4Before != sum4After {
			t.Fatalf("upgrade mutated historical migration checksums (0001-0004)")
		}

		// Verify existing populated rows untouched AND config_activation_state initialized at gen=0!
		var evtID string
		var failRetryable *bool
		if err := migPool.QueryRow(ctx, `SELECT event_id, failure_retryable FROM eventworks.publications WHERE job_id='job_upgrade_0001'`).Scan(&evtID, &failRetryable); err != nil {
			t.Fatalf("verify preserved publication row after v3->v4: %v", err)
		}
		if evtID != "evt_upgrade_0001" || failRetryable != nil {
			t.Fatalf("unexpected upgraded publication row: evtID=%q failRetryable=%v", evtID, failRetryable)
		}
		var actRev string
		var actEnabled bool
		if err := migPool.QueryRow(ctx, `SELECT active_revision, enabled FROM eventworks.pipeline_activations WHERE pipeline_id='upg-pipe'`).Scan(&actRev, &actEnabled); err != nil || actRev != "1" || !actEnabled {
			t.Fatalf("migration 0004 altered existing pipeline_activations: rev=%q enabled=%t err=%v", actRev, actEnabled, err)
		}
		var initGen int64
		var initDigest string
		if err := migPool.QueryRow(ctx, `SELECT generation, config_digest FROM eventworks.config_activation_state WHERE id=1`).Scan(&initGen, &initDigest); err != nil {
			t.Fatalf("read initial config_activation_state: %v", err)
		}
		if initGen != 0 || initDigest != strings.Repeat("0", 64) {
			t.Fatalf("initial config_activation_state = (gen=%d, digest=%q), want (0, 64 zeros)", initGen, initDigest)
		}
		var idxExists bool
		if err := migPool.QueryRow(ctx, `SELECT to_regclass('eventworks.idx_publications_sending_lease') IS NOT NULL`).Scan(&idxExists); err != nil || !idxExists {
			t.Fatalf("expected idx_publications_sending_lease index after upgrade")
		}

		// Re-grant runtime role, confirm ReconcileCapacity passes, AND prove least-privilege
		// SQLSTATE 42501 blocks INSERT, DELETE, and UPDATE id on config_activation_state!
		grantSQL, _ := postgres.GrantRuntimeRoleSQL(env.runtimeRole)
		if _, err := migPool.Exec(ctx, grantSQL); err != nil {
			t.Fatalf("reapply runtime grants after upgrade test: %v", err)
		}
		upgStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
		if err != nil {
			t.Fatalf("open runtime store on upgraded v4 db: %v", err)
		}
		defer upgStore.Close()
		if rep, err := upgStore.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
			t.Fatalf("ReconcileCapacity on upgraded v2->v3->v4 dataset = (%+v, %v)", rep, err)
		}
		rtPool, err := postgres.OpenPool(ctx, testPGConfig(env.runtimeDSN))
		if err != nil {
			t.Fatalf("open runtime pool for v4 privilege check: %v", err)
		}
		defer rtPool.Close()
		for _, forbiddenSQL := range []string{
			`INSERT INTO eventworks.config_activation_state (id, generation, config_digest) VALUES (2, 1, repeat('a', 64))`,
			`DELETE FROM eventworks.config_activation_state WHERE id = 1`,
			`UPDATE eventworks.config_activation_state SET id = 1 WHERE id = 1`,
		} {
			if _, pErr := rtPool.Exec(ctx, forbiddenSQL); pErr == nil {
				t.Fatalf("runtime role must NOT be permitted to run: %s", forbiddenSQL)
			} else {
				var pgErr *pgconn.PgError
				if !errors.As(pErr, &pgErr) || pgErr.Code != "42501" {
					t.Fatalf("expected SQLSTATE 42501 for %q, got: %v", forbiddenSQL, pErr)
				}
			}
		}

		// Clean back to empty v4 for remaining test steps.
		_, _ = migPool.Exec(ctx, `DROP SCHEMA IF EXISTS eventworks CASCADE`)
		if _, err := postgres.Migrate(ctx, migPool, migrations.FS); err != nil {
			t.Fatalf("re-migrate fresh v4: %v", err)
		}
		if _, err := migPool.Exec(ctx, grantSQL); err != nil {
			t.Fatalf("re-grant runtime role: %v", err)
		}
	})

	// 4. Incompatible newer schema version fails closed (no destructive downgrade).
	if _, err := migPool.Exec(ctx, `INSERT INTO eventworks.schema_migrations (version, name, checksum) VALUES (99, 'future', repeat('a', 64))`); err != nil {
		t.Fatalf("insert future version: %v", err)
	}
	if _, err := postgres.Migrate(ctx, migPool, migrations.FS); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("Migrate on newer schema err = %v, want ErrInvalidConfig", err)
	}
	if _, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN)); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("NewStore on incompatible schema version err = %v, want ErrInvalidConfig", err)
	}
	if _, err := migPool.Exec(ctx, `DELETE FROM eventworks.schema_migrations WHERE version = 99`); err != nil {
		t.Fatalf("cleanup future version: %v", err)
	}

	// 5. F05-A: Least-privilege ew_runtime checks against LIVE rows verifying PostgreSQL
	// specifically rejects with SQLSTATE 42501 (insufficient_privilege).
	rev1 := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	if err := store.PutRevision(ctx, rev1); err != nil {
		t.Fatalf("seed rev1 via runtime role: %v", err)
	}
	if err := store.SetActivation(ctx, application.PipelineActivation{
		Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true,
	}); err != nil {
		t.Fatalf("seed activation via runtime role: %v", err)
	}
	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	alice := makePrincipal(t, "alice", "submitter")
	seedBody := []byte(`{"entity_id":"priv-01","value":10}`)
	seedKey, _ := application.ParseIdempotencyKey("priv-seed-key")
	seedCmd, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, seedKey, application.ComputeBodyFingerprint(seedBody), seedBody, nil, "")
	seedOut, err := admitSvc.Admit(ctx, seedCmd)
	if err != nil {
		t.Fatalf("seed job for F05-A: %v", err)
	}
	regSeed, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{{Key: rev1.Processor, Processor: transform.New()}})
	wpSeed, _ := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "w-priv", WorkerSlots: 1, ClaimBatchSize: 1,
		PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		MaxLogicalBytes: 512 << 20,
	}, store, store, regSeed, compiler)
	if n, err := wpSeed.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("seed T4 for F05-A = (%d, %v)", n, err)
	}

	rtPool, err := postgres.OpenPool(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open runtime raw pool: %v", err)
	}
	defer rtPool.Close()

	forbiddenSQL := []struct {
		name string
		sql  string
	}{
		{"ddl_create_table", `CREATE TABLE eventworks.evil (x INT)`},
		{"ddl_drop_table", `DROP TABLE eventworks.jobs`},
		{"delete_jobs", `DELETE FROM eventworks.jobs`},
		{"delete_history", `DELETE FROM eventworks.job_history`},
		{"delete_publications", `DELETE FROM eventworks.publications`},
		{"update_publications_event_id", `UPDATE eventworks.publications SET event_id = 'evt_hijacked'`},
		{"update_publications_job_id", `UPDATE eventworks.publications SET job_id = 'job_hijacked'`},
		{"update_publications_topic", `UPDATE eventworks.publications SET topic = 'evil.topic'`},
		{"update_publications_value_bytes", `UPDATE eventworks.publications SET value_bytes = '{}'::bytea`},
		{"update_publications_partition_key", `UPDATE eventworks.publications SET partition_key = 'evil'::bytea`},
		{"update_publications_headers", `UPDATE eventworks.publications SET headers = '{}'::jsonb`},
		{"update_publications_created_at", `UPDATE eventworks.publications SET created_at = now()`},
		{"update_jobs_immutable_owner", `UPDATE eventworks.jobs SET principal_subject = 'attacker'`},
		{"update_jobs_immutable_input", `UPDATE eventworks.jobs SET input_bytes = '{}'::bytea`},
		{"update_jobs_immutable_revision", `UPDATE eventworks.jobs SET pipeline_revision = '999'`},
		{"update_jobs_immutable_id", `UPDATE eventworks.jobs SET id = 'hijacked'`},
		{"update_jobs_immutable_correlation", `UPDATE eventworks.jobs SET correlation_id = 'hijacked'`},
		{"update_immutable_results", `UPDATE eventworks.results SET data_bytes = '{}'::bytea`},
		{"update_append_only_history", `UPDATE eventworks.job_history SET reason = 'tampered'`},
		{"update_immutable_revisions", `UPDATE eventworks.pipeline_revisions SET topic = 'evil'`},
		{"update_immutable_idempotency", `UPDATE eventworks.idempotency_keys SET job_id = 'hijacked'`},
	}
	for _, tc := range forbiddenSQL {
		t.Run("runtime_forbidden_"+tc.name, func(t *testing.T) {
			_, execErr := rtPool.Exec(ctx, tc.sql)
			var pgErr *pgconn.PgError
			if !errors.As(execErr, &pgErr) || pgErr.Code != "42501" {
				t.Fatalf("least-privilege %s: err = %v, want PostgreSQL SQLSTATE 42501 (insufficient_privilege)", tc.name, execErr)
			}
		})
	}
	_ = seedOut

	// 6. Statement timeout enforcement & unreachable DB redaction.
	shortCfg := testPGConfig(env.runtimeDSN)
	shortCfg.OperationTimeout = 300 * time.Millisecond
	shortCfg.LockTimeout = 100 * time.Millisecond
	shortCfg.StatementTimeout = 150 * time.Millisecond
	shortPool, err := postgres.OpenPool(ctx, shortCfg)
	if err != nil {
		t.Fatalf("open short timeout pool: %v", err)
	}
	defer shortPool.Close()
	if _, err := shortPool.Exec(ctx, `SELECT pg_sleep(1.0)`); err == nil {
		t.Fatal("expected statement_timeout to abort pg_sleep(1.0)")
	}

	unreachCfg := testPGConfig("postgres://ew_runtime:TOP_SECRET_CRED@127.0.0.1:1/eventworks?sslmode=disable")
	unreachCfg.ConnectTimeout = 300 * time.Millisecond
	_, unreachErr := postgres.NewStore(ctx, unreachCfg)
	if !errors.Is(unreachErr, application.ErrDependencyUnavailable) {
		t.Fatalf("unreachable DB err = %v, want ErrDependencyUnavailable", unreachErr)
	}
	if strings.Contains(unreachErr.Error(), "TOP_SECRET_CRED") {
		t.Fatalf("DB error leaked secret credential: %v", unreachErr)
	}
	_ = store
}

// =============================================================================
// WP-02: Immutable Pipeline Revisions & Exact Historical Processor Resolution
// =============================================================================
func TestPostgresWP02ImmutablePipelineRevisions(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	_, store := resetAndMigrate(t, env)

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	if err := store.PutRevision(ctx, rev1); err != nil {
		t.Fatalf("PutRevision rev1: %v", err)
	}
	// Same revision + same digest is idempotent.
	if err := store.PutRevision(ctx, rev1); err != nil {
		t.Fatalf("idempotent PutRevision rev1: %v", err)
	}
	// Same revision + changed content rejected with ErrRevisionConflict.
	altered := rev1.Clone()
	altered.Topic = "eventworks.altered"
	alteredFin, err := altered.Finalize()
	if err != nil {
		t.Fatalf("Finalize altered: %v", err)
	}
	if err := store.PutRevision(ctx, alteredFin); !errors.Is(err, application.ErrRevisionConflict) {
		t.Fatalf("conflicting revision digest err = %v, want ErrRevisionConflict", err)
	}

	// Revision 2 coexists and pins a different processor version (passthrough 1.0.0).
	rev2Raw := rev1.Clone()
	rev2Raw.Revision, _ = domain.ParsePipelineRevision("2")
	ptID, _ := domain.ParseProcessorID("passthrough")
	ptVer, _ := domain.ParseProcessorVersion("1.0.0")
	rev2Raw.Processor, _ = domain.NewProcessorKey(ptID, ptVer)
	rev2Raw.OutputSchemaID = "passthrough-output-v1"
	rev2Raw.OutputSchemaBytes = []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["entity_id","value"]}`)
	rev2, err := rev2Raw.Finalize()
	if err != nil {
		t.Fatalf("Finalize rev2: %v", err)
	}
	if err := store.PutRevision(ctx, rev2); err != nil {
		t.Fatalf("PutRevision rev2: %v", err)
	}
	if err := store.SetActivation(ctx, application.PipelineActivation{
		Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true,
	}); err != nil {
		t.Fatalf("activate rev1: %v", err)
	}

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, err := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	if err != nil {
		t.Fatalf("NewAdmissionService: %v", err)
	}

	caller := makePrincipal(t, "alice", "submitter")
	body := []byte(`{"entity_id":"e1","value":42}`)
	key1, _ := application.ParseIdempotencyKey("rev1-job")
	cmd1, _ := application.NewAdmissionCommand(caller, rev1.Pipeline, key1, application.ComputeBodyFingerprint(body), body, nil, "")
	out1, err := admitSvc.Admit(ctx, cmd1)
	if err != nil || out1.Status != application.AdmissionStatusCreated || out1.Job.Revision != rev1.Revision {
		t.Fatalf("admit rev1 = (%+v, %v)", out1, err)
	}

	// Switch active revision to rev2 AFTER job 1 was admitted.
	if err := store.SetActivation(ctx, application.PipelineActivation{
		Pipeline: rev1.Pipeline, ActiveRevision: rev2.Revision, Enabled: true,
	}); err != nil {
		t.Fatalf("activate rev2: %v", err)
	}

	// Missing historical processor version (register ONLY passthrough 1.0.0, NOT transform 1.0.0):
	// job 1 pinned to transform 1.0.0 MUST fail visibly (UNSUPPORTED_PROCESSOR) and NEVER fall back to passthrough!
	ptKey := rev2.Processor
	regOnlyPT, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: ptKey, Processor: passthrough.New()},
	})
	poolMissing, err := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "w-missing", WorkerSlots: 1, ClaimBatchSize: 1,
		PollInterval: 50 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: time.Second, RetryMaxDelay: 5 * time.Second, MaxLogicalBytes: 512 << 20,
	}, store, store, regOnlyPT, compiler)
	if err != nil {
		t.Fatalf("NewWorkerPool: %v", err)
	}
	if n, err := poolMissing.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("ProcessOnce = (%d, %v), want (1, nil)", n, err)
	}
	qSvc, _ := execution.NewJobQueryService(authz, store)
	snapAfter, err := qSvc.GetJob(ctx, caller, out1.Job.JobID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if snapAfter.Status != domain.JobStateProcessingFailed || snapAfter.FailureCode == nil || *snapAfter.FailureCode != "UNSUPPORTED_PROCESSOR" {
		t.Fatalf("missing historical processor status = %s, code = %v; want PROCESSING_FAILED / UNSUPPORTED_PROCESSOR", snapAfter.Status, snapAfter.FailureCode)
	}
}

// =============================================================================
// Q-04A: Durable Admission, 50-Way Concurrency, Conflicts, Replay-Only, Schema Evolution, Ambiguity, Restart
// =============================================================================
func TestPostgresQ04ADurableAdmissionAndIdempotency(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	if err := store.PutRevision(ctx, rev1); err != nil {
		t.Fatalf("PutRevision: %v", err)
	}
	if err := store.SetActivation(ctx, application.PipelineActivation{
		Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true,
	}); err != nil {
		t.Fatalf("SetActivation: %v", err)
	}

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	limits := execution.AdmissionLimits{MaxActiveJobs: 1000, MaxLogicalBytes: 512 << 20, RetryAfterHint: 5 * time.Second}

	// Open a second independent runtime Store to exercise multi-instance concurrency.
	store2, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open second runtime store: %v", err)
	}
	defer store2.Close()

	svc1, _ := execution.NewAdmissionService(authz, store, store, compiler, limits)
	svc2, _ := execution.NewAdmissionService(authz, store2, store2, compiler, limits)

	alice := makePrincipal(t, "alice", "submitter")
	bob := makePrincipal(t, "bob", "submitter")
	body := []byte(`{"entity_id":"demo-01","value":92.5}`)
	fp := application.ComputeBodyFingerprint(body)
	key, _ := application.ParseIdempotencyKey("concurrent-50-key")

	// 1. 50 concurrent identical requests across two independent Store instances.
	const concurrency = 50
	start := make(chan struct{})
	var createdCount, replayedCount atomic.Int64
	jobIDs := make([]domain.JobID, concurrency)
	errs := make([]error, concurrency)

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		idx := i
		go func() {
			defer wg.Done()
			<-start
			cmd, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, key, fp, body, map[string]string{"correlation_id": "c-50"}, "c-50")
			svc := svc1
			if idx%2 == 1 {
				svc = svc2
			}
			out, err := svc.Admit(ctx, cmd)
			if err != nil {
				errs[idx] = err
				return
			}
			jobIDs[idx] = out.Job.JobID
			switch out.Status {
			case application.AdmissionStatusCreated:
				createdCount.Add(1)
			case application.AdmissionStatusReplayed:
				replayedCount.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	for i, e := range errs {
		if e != nil {
			t.Fatalf("worker %d admit error: %v", i, e)
		}
	}
	if createdCount.Load() != 1 || replayedCount.Load() != concurrency-1 {
		t.Fatalf("created=%d replayed=%d, want created=1 replayed=%d", createdCount.Load(), replayedCount.Load(), concurrency-1)
	}
	winJobID := jobIDs[0]
	for i, id := range jobIDs {
		if id != winJobID {
			t.Fatalf("caller %d got jobID %s, want %s", i, id, winJobID)
		}
	}

	// Verify exact DB counts: 1 job, 1 idempotency key, 1 ACCEPTED history, 1 active_jobs.
	var jCnt, ikCnt, hCnt int
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.jobs`).Scan(&jCnt)
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.idempotency_keys`).Scan(&ikCnt)
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.job_history WHERE transition='ACCEPTED'`).Scan(&hCnt)
	capSnap, err := store.GetCapacity(ctx)
	if err != nil {
		t.Fatalf("GetCapacity: %v", err)
	}
	if jCnt != 1 || ikCnt != 1 || hCnt != 1 || capSnap.ActiveJobs != 1 {
		t.Fatalf("DB counts jobs=%d idem=%d hist=%d active=%d, want all 1", jCnt, ikCnt, hCnt, capSnap.ActiveJobs)
	}

	// 2. Same key + different body -> ErrIdempotencyConflict (409).
	diffBody := []byte(`{"entity_id":"demo-01","value":99.5}`)
	cmdConflict, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, key, application.ComputeBodyFingerprint(diffBody), diffBody, nil, "")
	if _, err := svc1.Admit(ctx, cmdConflict); !errors.Is(err, application.ErrIdempotencyConflict) {
		t.Fatalf("conflict err = %v, want ErrIdempotencyConflict", err)
	}

	// 3. Same key under distinct principal (bob) creates a separate job.
	cmdBob, _ := application.NewAdmissionCommand(bob, rev1.Pipeline, key, fp, body, nil, "")
	outBob, err := svc1.Admit(ctx, cmdBob)
	if err != nil || outBob.Status != application.AdmissionStatusCreated || outBob.Job.JobID == winJobID {
		t.Fatalf("bob distinct scope admit = (%+v, %v)", outBob, err)
	}

	// 4. Replay-only principal: existing key -> 200 REPLAYED, new key -> 403 FORBIDDEN & zero new jobs.
	aliceReadOnly := makePrincipal(t, "alice", "reader_only")
	cmdROHit, _ := application.NewAdmissionCommandWithMode(aliceReadOnly, rev1.Pipeline, key, fp, body, nil, "", application.AdmissionModeReplayOnly)
	outROHit, err := svc1.Admit(ctx, cmdROHit)
	if err != nil || outROHit.Status != application.AdmissionStatusReplayed || outROHit.Job.JobID != winJobID {
		t.Fatalf("replay-only hit = (%+v, %v)", outROHit, err)
	}
	newKey, _ := application.ParseIdempotencyKey("ro-new-key")
	cmdROMiss, _ := application.NewAdmissionCommandWithMode(aliceReadOnly, rev1.Pipeline, newKey, fp, body, nil, "", application.AdmissionModeReplayOnly)
	if _, err := svc1.Admit(ctx, cmdROMiss); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("replay-only miss err = %v, want ErrForbidden", err)
	}

	// 5. Disabled pipeline: new submission rejected, historical replay still succeeds!
	if err := store.SetActivation(ctx, application.PipelineActivation{
		Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: false,
	}); err != nil {
		t.Fatalf("disable pipeline: %v", err)
	}
	cmdNewDisabled, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, newKey, fp, body, nil, "")
	if _, err := svc1.Admit(ctx, cmdNewDisabled); !errors.Is(err, application.ErrPipelineDisabled) {
		t.Fatalf("new on disabled pipeline err = %v, want ErrPipelineDisabled", err)
	}
	cmdReplayDisabled, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, key, fp, body, nil, "")
	outReplayDisabled, err := svc1.Admit(ctx, cmdReplayDisabled)
	if err != nil || outReplayDisabled.Status != application.AdmissionStatusReplayed {
		t.Fatalf("replay on disabled pipeline = (%+v, %v)", outReplayDisabled, err)
	}

	// 6. Schema evolution: switch to stricter rev2 requiring "extra_required"; replay of rev1 still succeeds!
	rev2Raw := rev1.Clone()
	rev2Raw.Revision, _ = domain.ParsePipelineRevision("2")
	rev2Raw.InputSchemaID = "strict-input-v2"
	rev2Raw.InputSchemaBytes = []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["entity_id","value","extra_required"]}`)
	rev2, err := rev2Raw.Finalize()
	if err != nil {
		t.Fatalf("Finalize rev2: %v", err)
	}
	if err := store.PutRevision(ctx, rev2); err != nil {
		t.Fatalf("PutRevision rev2: %v", err)
	}
	if err := store.SetActivation(ctx, application.PipelineActivation{
		Pipeline: rev1.Pipeline, ActiveRevision: rev2.Revision, Enabled: true,
	}); err != nil {
		t.Fatalf("activate rev2: %v", err)
	}
	outAfterEvo, err := svc1.Admit(ctx, cmdReplayDisabled)
	if err != nil || outAfterEvo.Status != application.AdmissionStatusReplayed || outAfterEvo.Job.Revision != rev1.Revision {
		t.Fatalf("replay after schema evolution = (%+v, %v)", outAfterEvo, err)
	}

	// 7. Ambiguous commit handling:
	// 7a: Uncommitted failure returning ErrAmbiguousCommit MUST NOT return 202!
	ambigKey1, _ := application.ParseIdempotencyKey("ambig-uncommitted")
	v2Body := []byte(`{"entity_id":"e2","value":10,"extra_required":true}`)
	v2FP := application.ComputeBodyFingerprint(v2Body)
	store.SetFaultHooks(&postgres.FaultHooks{
		AfterT1BeforeCommit: func(context.Context) error { return application.ErrAmbiguousCommit },
	})
	cmdAmbig1, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, ambigKey1, v2FP, v2Body, nil, "")
	if _, err := svc1.Admit(ctx, cmdAmbig1); !errors.Is(err, application.ErrAmbiguousCommit) {
		t.Fatalf("uncommitted ambiguity err = %v, want ErrAmbiguousCommit", err)
	}
	// 7b: Committed-but-ambiguous ACK reconciles cleanly via durable lookup!
	ambigKey2, _ := application.ParseIdempotencyKey("ambig-committed")
	store.SetFaultHooks(&postgres.FaultHooks{
		AfterT1CommitAmbiguous: func(context.Context) error { return errors.New("connection reset after commit") },
	})
	cmdAmbig2, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, ambigKey2, v2FP, v2Body, nil, "")
	outAmbig2, err := svc1.Admit(ctx, cmdAmbig2)
	store.SetFaultHooks(nil)
	if err != nil || outAmbig2.Status != application.AdmissionStatusCreated {
		t.Fatalf("reconciled ambiguous commit = (%+v, %v), want CREATED", outAmbig2, err)
	}

	// 8. Restart durability & JobQueryPort authorization (owner OK, cross-principal 404, operator OK).
	freshStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("reopen store after restart: %v", err)
	}
	defer freshStore.Close()
	qSvc, _ := execution.NewJobQueryService(authz, freshStore)
	if _, err := qSvc.GetJob(ctx, alice, winJobID); err != nil {
		t.Fatalf("owner GetJob after restart: %v", err)
	}
	if _, err := qSvc.GetJob(ctx, bob, winJobID); !errors.Is(err, application.ErrNotFound) {
		t.Fatalf("cross-principal GetJob err = %v, want ErrNotFound (non-disclosure)", err)
	}
	op := makePrincipal(t, "ops-1", "operator")
	if _, err := qSvc.GetJob(ctx, op, winJobID); err != nil {
		t.Fatalf("operator GetJob: %v", err)
	}

	if rep, err := freshStore.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity = (%+v, %v)", rep, err)
	}
}

// =============================================================================
// Q-04B: Transactional Capacity, Byte Ceilings, Reservation Conversion, Terminal Release, T9 Requeue, Drift Detection
// =============================================================================
func TestPostgresQ04BCapacityAccountingAndReconciliation(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	// Small reservation snapshot (1024 + 2048 = 3072 reserved bytes per job).
	rev1Raw := makeTransformSnapshot(t, "default-transform", "1", 2, 120*time.Second)
	rev1Raw.MaxResultBytes = 1024
	rev1Raw.MaxEventValueBytes = 2048
	rev1, err := rev1Raw.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	_ = store.PutRevision(ctx, rev1)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	alice := makePrincipal(t, "alice", "submitter")
	op := makePrincipal(t, "ops-1", "operator")

	// 1. Concurrent admission under MaxActiveJobs = 5 across 20 callers -> exactly 5 succeed.
	const maxActive = 5
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: maxActive, MaxLogicalBytes: 10 << 20, RetryAfterHint: 2 * time.Second,
	})
	body := []byte(`{"entity_id":"cap","value":1}`)
	fp := application.ComputeBodyFingerprint(body)

	var okCnt, capErrCnt atomic.Int64
	var firstJobID domain.JobID
	var mu sync.Mutex
	var firstKey application.IdempotencyKey
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 20; i++ {
		wg.Add(1)
		idx := i
		go func() {
			defer wg.Done()
			<-start
			k, _ := application.ParseIdempotencyKey(fmt.Sprintf("cap-job-%02d", idx))
			cmd, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k, fp, body, nil, "")
			out, err := admitSvc.Admit(ctx, cmd)
			if err == nil && out.Status == application.AdmissionStatusCreated {
				okCnt.Add(1)
				mu.Lock()
				if firstJobID == "" {
					firstJobID = out.Job.JobID
					firstKey = k
				}
				mu.Unlock()
			} else if errors.Is(err, application.ErrCapacityExceeded) {
				capErrCnt.Add(1)
			} else {
				t.Errorf("unexpected error on cap job %d: %v", idx, err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if okCnt.Load() != maxActive || capErrCnt.Load() != 15 {
		t.Fatalf("ok=%d capErr=%d, want 5 and 15", okCnt.Load(), capErrCnt.Load())
	}

	// 2. Duplicate replay at full capacity STILL succeeds; conflict still returns 409!
	cmdDup, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, firstKey, fp, body, nil, "")
	if out, err := admitSvc.Admit(ctx, cmdDup); err != nil || out.Status != application.AdmissionStatusReplayed {
		t.Fatalf("duplicate at full capacity = (%+v, %v), want REPLAYED", out, err)
	}
	otherBody := []byte(`{"entity_id":"cap","value":2}`)
	cmdConf, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, firstKey, application.ComputeBodyFingerprint(otherBody), otherBody, nil, "")
	if _, err := admitSvc.Admit(ctx, cmdConf); !errors.Is(err, application.ErrIdempotencyConflict) {
		t.Fatalf("conflict at full capacity err = %v, want ErrIdempotencyConflict", err)
	}

	// 3. Byte ceiling boundary test: allow active jobs up to 100, but set MaxLogicalBytes to current + len(body) + 3072.
	capNow, _ := store.GetCapacity(ctx)
	exactCeiling := capNow.ActualLogicalBytes + capNow.ReservedLogicalBytes + int64(len(body)) + 3072
	byteLimitedSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: exactCeiling,
	})
	kExact, _ := application.ParseIdempotencyKey("exact-byte-limit")
	cmdExact, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kExact, fp, body, nil, "")
	if out, err := byteLimitedSvc.Admit(ctx, cmdExact); err != nil || out.Status != application.AdmissionStatusCreated {
		t.Fatalf("exact byte limit admit = (%+v, %v)", out, err)
	}
	kOver, _ := application.ParseIdempotencyKey("over-byte-limit")
	cmdOver, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kOver, fp, body, nil, "")
	if _, err := byteLimitedSvc.Admit(ctx, cmdOver); !errors.Is(err, application.ErrCapacityExceeded) {
		t.Fatalf("byte limit + 1 err = %v, want ErrCapacityExceeded", err)
	}

	// 4. Terminal failure releases active slot & reserved bytes while retaining input bytes; T9 requeue reacquires!
	claims, err := store.ClaimJobs(ctx, "w-cap", 1, 30*time.Second)
	if err != nil || len(claims) != 1 {
		t.Fatalf("ClaimJobs = (%d, %v)", len(claims), err)
	}
	c := claims[0]
	// Exhaust both attempts so job enters PROCESSING_FAILED (retryable=true, exhausted budget).
	_, err = store.RecordProcessingFailure(ctx, application.ProcessingFailureCommit{
		JobID: c.JobID, LeaseOwner: c.LeaseOwner, LeaseFence: c.LeaseFence,
		Retryable: true, FailureCode: "PROCESSOR_TRANSIENT", Backoff: 0, Reason: "attempt 1 fail",
	})
	if err != nil {
		t.Fatalf("T5 attempt 1: %v", err)
	}
	claims2, err := store.ClaimJobs(ctx, "w-cap", 6, 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimJobs 2: %v", err)
	}
	var c2 application.JobClaim
	for _, cl := range claims2 {
		if cl.JobID == c.JobID {
			c2 = cl
			break
		}
	}
	if c2.JobID == "" {
		t.Fatalf("failed to reclaim %s for attempt 2", c.JobID)
	}
	resT5, err := store.RecordProcessingFailure(ctx, application.ProcessingFailureCommit{
		JobID: c2.JobID, LeaseOwner: c2.LeaseOwner, LeaseFence: c2.LeaseFence,
		Retryable: true, FailureCode: "PROCESSOR_TRANSIENT", Backoff: 0, Reason: "attempt 2 exhausted",
	})
	if err != nil || !resT5.Terminal || resT5.NewState != domain.JobStateProcessingFailed {
		t.Fatalf("T5 attempt 2 = (%+v, %v), want terminal PROCESSING_FAILED", resT5, err)
	}

	capAfterFail, _ := store.GetCapacity(ctx)
	if capAfterFail.ActiveJobs != 5 { // was 6 (5 + exact-byte), now 5
		t.Fatalf("active_jobs after terminal failure = %d, want 5", capAfterFail.ActiveJobs)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after terminal failure = (%+v, %v)", rep, err)
	}

	// T9 Requeue requires capacity (fails at MaxActiveJobs=5, succeeds at MaxActiveJobs=10).
	reqTight, _ := execution.NewRequeueService(authz, store, store, store, execution.AdmissionLimits{
		MaxActiveJobs: 5, MaxLogicalBytes: 10 << 20,
	})
	if _, err := reqTight.RequeueProcessing(ctx, op, c2.JobID, "ops retry"); !errors.Is(err, application.ErrCapacityExceeded) {
		t.Fatalf("T9 requeue at capacity err = %v, want ErrCapacityExceeded", err)
	}
	// Non-operator (alice) denied T9 requeue!
	reqOpen, _ := execution.NewRequeueService(authz, store, store, store, execution.AdmissionLimits{
		MaxActiveJobs: 10, MaxLogicalBytes: 10 << 20,
	})
	if _, err := reqOpen.RequeueProcessing(ctx, alice, c2.JobID, "unauthorized retry"); !errors.Is(err, application.ErrForbidden) {
		t.Fatalf("non-operator T9 requeue err = %v, want ErrForbidden", err)
	}
	// Authorized operator requeues cleanly: generation increments, attempt_total preserved!
	requeued, err := reqOpen.RequeueProcessing(ctx, op, c2.JobID, "incident_resolved")
	if err != nil || requeued.Status != domain.JobStateProcessRetrying || requeued.ProcessingAttempts != 2 {
		t.Fatalf("authorized T9 requeue = (%+v, %v), want PROCESS_RETRYING attempts=2", requeued, err)
	}
	var gen, genAtt int
	_ = migPool.QueryRow(ctx, `SELECT process_generation, process_generation_attempt FROM eventworks.jobs WHERE id=$1`, c2.JobID.String()).Scan(&gen, &genAtt)
	if gen != 2 || genAtt != 0 {
		t.Fatalf("after T9 generation=%d gen_attempt=%d, want 2 and 0", gen, genAtt)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after T9 = (%+v, %v)", rep, err)
	}

	// 5. Drift detection fails closed (never silently resets).
	if _, err := migPool.Exec(ctx, `UPDATE eventworks.capacity SET active_jobs = active_jobs + 7 WHERE id = 1`); err != nil {
		t.Fatalf("inject capacity drift: %v", err)
	}
	repDrift, err := store.ReconcileCapacity(ctx)
	if !errors.Is(err, application.ErrCapacityDrift) || repDrift.Consistent {
		t.Fatalf("ReconcileCapacity on injected drift = (%+v, %v), want ErrCapacityDrift", repDrift, err)
	}
}

// =============================================================================
// Q-04C: Competing Claims, Monotonic Fences, Renewals, Stale Owners, Reaper
// =============================================================================
func TestPostgresQ04CFencedClaimsRenewalsAndReaper(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 2, 120*time.Second)
	_ = store.PutRevision(ctx, rev1)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20,
	})
	alice := makePrincipal(t, "alice", "submitter")
	body := []byte(`{"entity_id":"lease","value":7}`)
	fp := application.ComputeBodyFingerprint(body)

	// Admit 10 jobs.
	for i := 0; i < 10; i++ {
		k, _ := application.ParseIdempotencyKey(fmt.Sprintf("lease-job-%02d", i))
		cmd, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, k, fp, body, nil, "")
		if _, err := admitSvc.Admit(ctx, cmd); err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
	}

	// 1. Two competing Store instances claim concurrently via FOR UPDATE SKIP LOCKED -> disjoint sets, zero dual owners!
	storeB, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open storeB: %v", err)
	}
	defer storeB.Close()

	var claimsA, claimsB []application.JobClaim
	var errA, errB error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		claimsA, errA = store.ClaimJobs(ctx, "worker-A", 5, 30*time.Second)
	}()
	go func() {
		defer wg.Done()
		claimsB, errB = storeB.ClaimJobs(ctx, "worker-B", 5, 30*time.Second)
	}()
	wg.Wait()
	if errA != nil || errB != nil {
		t.Fatalf("competing ClaimJobs errors: A=%v B=%v", errA, errB)
	}
	seen := make(map[domain.JobID]string)
	for _, c := range claimsA {
		seen[c.JobID] = "A"
	}
	for _, c := range claimsB {
		if prev, dup := seen[c.JobID]; dup {
			t.Fatalf("dual active owner for job %s (%s and B)", c.JobID, prev)
		}
		seen[c.JobID] = "B"
	}
	if len(seen) != 10 {
		t.Fatalf("total claimed = %d, want 10", len(seen))
	}

	// 2. Valid lease renewal extends lease_until.
	activeClaim := claimsA[0]
	newUntil, err := store.RenewLease(ctx, activeClaim.JobID, activeClaim.LeaseOwner, activeClaim.LeaseFence, 30*time.Second)
	if err != nil || !newUntil.After(activeClaim.LeaseUntil) {
		t.Fatalf("valid RenewLease = (%v, %v)", newUntil, err)
	}

	// 3. Expired UNRECLAIMED stale owner rejected on T3, T4, and T5!
	expiredClaim := claimsA[1]
	if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET lease_until = clock_timestamp() - interval '5 seconds' WHERE id = $1`, expiredClaim.JobID.String()); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	if _, err := store.RenewLease(ctx, expiredClaim.JobID, expiredClaim.LeaseOwner, expiredClaim.LeaseFence, 30*time.Second); !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("expired unreclaimed RenewLease err = %v, want ErrStaleLease", err)
	}
	evtID, _ := domain.ParseEventID("evt-stale-1")
	if err := store.CommitResultAndOutbox(ctx, application.ResultAndOutboxCommit{
		JobID: expiredClaim.JobID, LeaseOwner: expiredClaim.LeaseOwner, LeaseFence: expiredClaim.LeaseFence,
		Processor: rev1.Processor, ResultBytes: json.RawMessage(`{"entity_id":"lease","processed_value":7}`),
		OutputSchemaDigest: rev1.OutputSchemaDigest, EventID: evtID, Topic: rev1.Topic,
		PartitionKey: []byte("lease"), EventValueBytes: json.RawMessage(`{"ok":true}`),
		MaxPublicationAttempts: 3, PublicationDeadline: 120 * time.Second,
	}); !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("expired unreclaimed T4 err = %v, want ErrStaleLease", err)
	}
	if _, err := store.RecordProcessingFailure(ctx, application.ProcessingFailureCommit{
		JobID: expiredClaim.JobID, LeaseOwner: expiredClaim.LeaseOwner, LeaseFence: expiredClaim.LeaseFence,
		Retryable: true, FailureCode: "STALE_TEST", Reason: "stale",
	}); !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("expired unreclaimed T5 err = %v, want ErrStaleLease", err)
	}

	// 4. Worker B reclaims expiredClaim -> fence increments from 1 to 2, attempt 1 to 2; old owner (fence=1) rejected!
	reclaimed, err := storeB.ClaimJobs(ctx, "worker-B", 2, 30*time.Second)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].JobID != expiredClaim.JobID || reclaimed[0].LeaseFence != 2 || !reclaimed[0].RecoveredFromExpiredLease {
		t.Fatalf("reclaim expiredClaim = (%+v, %v)", reclaimed, err)
	}
	if _, err := store.RenewLease(ctx, expiredClaim.JobID, expiredClaim.LeaseOwner, expiredClaim.LeaseFence, 30*time.Second); !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("reclaimed stale owner RenewLease err = %v, want ErrStaleLease", err)
	}

	// 5. Reaper tests:
	// - claimsA[2]: expired with remaining budget -> recovered to PROCESS_RETRYING
	// - claimsA[3]: expired with exhausted budget (gen_attempt=2 == max_attempts=2) -> PROCESSING_FAILED
	// - fresh pre-claim ACCEPTED job with expired processing_deadline -> PROCESSING_FAILED with attempt_total=0!
	// - activeClaim: valid unexpired lease -> UNTOUCHED!
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET lease_until = clock_timestamp() - interval '5 seconds' WHERE id = $1`, claimsA[2].JobID.String())
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET lease_until = clock_timestamp() - interval '5 seconds', process_attempt_total = 2, process_generation_attempt = 2 WHERE id = $1`, claimsA[3].JobID.String())

	kPre, _ := application.ParseIdempotencyKey("pre-claim-expired")
	cmdPre, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kPre, fp, body, nil, "")
	outPre, err := admitSvc.Admit(ctx, cmdPre)
	if err != nil {
		t.Fatalf("admit pre-claim job: %v", err)
	}
	_, _ = migPool.Exec(ctx, `UPDATE eventworks.jobs SET processing_deadline = clock_timestamp() - interval '5 seconds' WHERE id = $1`, outPre.Job.JobID.String())

	reapRes, err := store.ReapExpiredAndExhausted(ctx, 50)
	if err != nil {
		t.Fatalf("ReapExpiredAndExhausted: %v", err)
	}
	if reapRes.RecoveredExpiredCount != 1 || reapRes.FailedExpiredCount != 1 || reapRes.FailedPreClaimCount != 1 {
		t.Fatalf("reapRes = %+v, want recovered=1 failedExpired=1 failedPreClaim=1", reapRes)
	}

	// Verify activeClaim untouched & pre-claim job has attempt_total == 0.
	var activeStatus string
	_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id = $1`, activeClaim.JobID.String()).Scan(&activeStatus)
	if activeStatus != "PROCESSING" {
		t.Fatalf("reaper modified active valid lease job: status=%s", activeStatus)
	}
	var preStatus string
	var preAtt, preGen int
	_ = migPool.QueryRow(ctx, `SELECT status, process_attempt_total, process_generation FROM eventworks.jobs WHERE id = $1`, outPre.Job.JobID.String()).Scan(&preStatus, &preAtt, &preGen)
	if preStatus != "PROCESSING_FAILED" || preAtt != 0 || preGen != 1 {
		t.Fatalf("pre-claim exhausted job = (%s, att=%d, gen=%d), want (PROCESSING_FAILED, 0, 1)", preStatus, preAtt, preGen)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after reap = (%+v, %v)", rep, err)
	}

	// 6. DB-time lock-wait expiry check: hold row lock across lease expiry so T4
	// acquires the row AFTER lease_until has elapsed and must fail with ErrStaleLease.
	waitClaim := claimsB[0]
	if _, err := migPool.Exec(ctx, `UPDATE eventworks.jobs SET lease_until = clock_timestamp() + interval '200 milliseconds' WHERE id = $1`, waitClaim.JobID.String()); err != nil {
		t.Fatalf("set short lease_until: %v", err)
	}
	lockTx, err := migPool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin lock holder tx: %v", err)
	}
	if _, err := lockTx.Exec(ctx, `SELECT id FROM eventworks.jobs WHERE id = $1 FOR UPDATE`, waitClaim.JobID.String()); err != nil {
		_ = lockTx.Rollback(ctx)
		t.Fatalf("acquire blocker lock: %v", err)
	}
	t4Done := make(chan error, 1)
	go func() {
		evtWait, _ := domain.ParseEventID("evt-lock-wait-1")
		t4Done <- storeB.CommitResultAndOutbox(ctx, application.ResultAndOutboxCommit{
			JobID: waitClaim.JobID, LeaseOwner: waitClaim.LeaseOwner, LeaseFence: waitClaim.LeaseFence,
			Processor: rev1.Processor, ResultBytes: json.RawMessage(`{"entity_id":"lease","processed_value":7}`),
			OutputSchemaDigest: rev1.OutputSchemaDigest, EventID: evtWait, Topic: rev1.Topic,
			PartitionKey: []byte("lease"), EventValueBytes: json.RawMessage(`{"ok":true}`),
			MaxPublicationAttempts: 3, PublicationDeadline: 120 * time.Second,
		})
	}()
	time.Sleep(350 * time.Millisecond)
	_ = lockTx.Rollback(ctx)
	if err := <-t4Done; !errors.Is(err, application.ErrStaleLease) {
		t.Fatalf("T4 after lock-wait lease expiry err = %v, want ErrStaleLease", err)
	}
}

// =============================================================================
// Q-04D: Isolated REST -> PG T1 -> Worker T2/T3/T4 -> Canonical Event + Fault Injection + Ambiguity + Panic/Retry + Restart + Live 404
// =============================================================================
type panicProcessor struct{}

func (panicProcessor) Process(context.Context, application.ProcessInput) (application.ProcessResult, error) {
	panic("synthetic unhandled processor bug with secret-value")
}

type flakyOnceProcessor struct {
	calls atomic.Int32
}

func (f *flakyOnceProcessor) Process(ctx context.Context, in application.ProcessInput) (application.ProcessResult, error) {
	if f.calls.Add(1) == 1 {
		return application.ProcessResult{}, fmt.Errorf("transient hiccup: %w", application.ErrProcessingFailed)
	}
	return transform.New().Process(ctx, in)
}

func TestPostgresQ04DEndToEndAtomicOutboxAndFaultInjection(t *testing.T) {
	env := requireRealPostgres(t)
	ctx := context.Background()
	migPool, store := resetAndMigrate(t, env)

	rev1 := makeTransformSnapshot(t, "default-transform", "1", 3, 120*time.Second)
	_ = store.PutRevision(ctx, rev1)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: rev1.Pipeline, ActiveRevision: rev1.Revision, Enabled: true})

	authz := makeTestAuthorizer(t)
	compiler := schema.NewCompiler(schema.DefaultValidatorOptions())
	admitSvc, _ := execution.NewAdmissionService(authz, store, store, compiler, execution.AdmissionLimits{
		MaxActiveJobs: 100, MaxLogicalBytes: 512 << 20, RetryAfterHint: 5 * time.Second,
	})

	// 1. Isolated HTTP Admission (signed JWT -> httpapi.NewAdmissionHandler -> real PG T1).
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa key: %v", err)
	}
	ks, err := authjwt.NewStaticKeySet(map[string]authjwt.KeyEntry{
		"k1": {Key: &rsaKey.PublicKey, Alg: "RS256"},
	})
	if err != nil {
		t.Fatalf("NewStaticKeySet: %v", err)
	}
	verifier, err := authjwt.NewVerifier(authjwt.Config{
		Issuer:            "https://idp.eventworks.test",
		Audience:          "eventworks-api",
		AllowedAlgorithms: []string{"RS256"},
		AllowedTypes:      []string{"at+jwt"},
		RolesClaim:        "roles",
	}, ks)
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}

	handler, err := httpapi.NewAdmissionHandler(httpapi.AdmissionHandlerConfig{
		Verifier:   verifier,
		Authorizer: authz,
		Admission:  admitSvc,
		Limits: httpapi.AdmissionLimits{
			MaxBodyBytes: 262144, MaxPayloadBytes: 131072, MaxJSONDepth: 32, MaxAuthHeaderBytes: 8192,
		},
	})
	if err != nil {
		t.Fatalf("NewAdmissionHandler: %v", err)
	}

	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":   "https://idp.eventworks.test",
		"sub":   "alice",
		"aud":   "eventworks-api",
		"exp":   time.Now().Add(time.Hour).Unix(),
		"iat":   time.Now().Unix(),
		"roles": []string{"submitter"},
	})
	tok.Header["kid"] = "k1"
	tok.Header["typ"] = "at+jwt"
	signedToken, err := tok.SignedString(rsaKey)
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}

	// Numeric precision > 2^53 (9007199254740993) end-to-end!
	reqBody := `{"pipeline":"default-transform","payload":{"entity_id":"demo-01","value":9007199254740993},"metadata":{"correlation_id":"e2e-corr-1"}}`
	httpReq := httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(reqBody))
	httpReq.Header.Set("Authorization", "Bearer "+signedToken)
	httpReq.Header.Set("Content-Type", "application/json; charset=utf-8")
	httpReq.Header.Set("Idempotency-Key", "e2e-key-01")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httpReq)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /api/v1/jobs status = %d, body = %s, want 202", rec.Code, rec.Body.String())
	}
	var resp struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || resp.JobID == "" {
		t.Fatalf("decode 202 body: %v (%s)", err, rec.Body.String())
	}

	// Verify live Foundation production router still returns 404 for POST /api/v1/jobs!
	var ready atomic.Bool
	ready.Store(true)
	liveRouter := httpapi.New(&ready)
	liveRec := httptest.NewRecorder()
	liveRouter.ServeHTTP(liveRec, httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(reqBody)))
	if liveRec.Code != http.StatusNotFound {
		t.Fatalf("live Foundation router POST /api/v1/jobs = %d, want 404", liveRec.Code)
	}

	// 2. Process via WorkerPool with real transform 1.0.0 processor -> atomic T4!
	reg, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: rev1.Processor, Processor: transform.New()},
	})
	if err != nil {
		t.Fatalf("NewProcessorRegistry: %v", err)
	}
	workerPool, err := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "worker-e2e", WorkerSlots: 2, ClaimBatchSize: 2,
		PollInterval: 25 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		MaxLogicalBytes: 512 << 20, RandUnit: func() float64 { return 0 },
	}, store, store, reg, compiler)
	if err != nil {
		t.Fatalf("NewWorkerPool: %v", err)
	}
	if n, err := workerPool.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("ProcessOnce = (%d, %v), want (1, nil)", n, err)
	}

	// Verify job=PUBLISH_PENDING, results exact precision, publications PENDING + conforms to event-v1.schema.json,
	// history=[ACCEPTED, PROCESSING, PROCESSED, PUBLISH_PENDING], zero COMPLETED/ACKED!
	var status string
	var resultBytes, pubValBytes, partKey []byte
	var pubState, pubTopic string
	if err := migPool.QueryRow(ctx, `
		SELECT j.status, r.data_bytes, p.state, p.topic, p.partition_key, p.value_bytes
		FROM eventworks.jobs j
		JOIN eventworks.results r ON r.job_id = j.id
		JOIN eventworks.publications p ON p.job_id = j.id
		WHERE j.id = $1`, resp.JobID,
	).Scan(&status, &resultBytes, &pubState, &pubTopic, &partKey, &pubValBytes); err != nil {
		t.Fatalf("inspect T4 persisted rows: %v", err)
	}
	if status != "PUBLISH_PENDING" || pubState != "PENDING" || pubTopic != "eventworks.data.processed" || string(partKey) != "demo-01" {
		t.Fatalf("unexpected T4 state: status=%s pubState=%s topic=%s key=%s", status, pubState, pubTopic, string(partKey))
	}
	if !bytes.Contains(resultBytes, []byte(`9007199254740993`)) || !bytes.Contains(pubValBytes, []byte(`9007199254740993`)) {
		t.Fatalf("exact numeric fidelity lost! result=%s event=%s", string(resultBytes), string(pubValBytes))
	}

	// Validate persisted event value_bytes against docs/design/draft/event-v1.schema.json!
	evtSchemaVal, err := schema.NewValidator(map[string][]byte{
		"event-v1": loadDraftFile(t, "event-v1.schema.json"),
	})
	if err != nil {
		t.Fatalf("compile event-v1 schema: %v", err)
	}
	if err := evtSchemaVal.ValidatePayload(ctx, "event-v1", pubValBytes); err != nil {
		t.Fatalf("persisted event failed event-v1.schema.json validation: %v (event=%s)", err, string(pubValBytes))
	}

	// Verify exact timeline milestones including PROCESSED.
	hRows, err := migPool.Query(ctx, `SELECT transition FROM eventworks.job_history WHERE job_id=$1 ORDER BY id ASC`, resp.JobID)
	if err != nil {
		t.Fatalf("query history: %v", err)
	}
	var transitions []string
	for hRows.Next() {
		var tr string
		_ = hRows.Scan(&tr)
		transitions = append(transitions, tr)
	}
	hRows.Close()
	if strings.Join(transitions, ",") != "ACCEPTED,PROCESSING,PROCESSED,PUBLISH_PENDING" {
		t.Fatalf("history transitions = %v, want [ACCEPTED PROCESSING PROCESSED PUBLISH_PENDING]", transitions)
	}

	// Assert ZERO false COMPLETED or ACKED rows anywhere in DB!
	var fakeDone int
	_ = migPool.QueryRow(ctx, `SELECT (SELECT COUNT(*) FROM eventworks.jobs WHERE status='COMPLETED') + (SELECT COUNT(*) FROM eventworks.publications WHERE state='ACKED')`).Scan(&fakeDone)
	if fakeDone != 0 {
		t.Fatalf("found %d unexpected COMPLETED/ACKED rows in PR04", fakeDone)
	}

	// Verify capacity reservation converted cleanly (reserved=0, active_jobs=1, consistent!).
	capAfterT4, _ := store.GetCapacity(ctx)
	if capAfterT4.ActiveJobs != 1 || capAfterT4.ReservedLogicalBytes != 0 {
		t.Fatalf("capacity after T4 = %+v, want active=1 reserved=0", capAfterT4)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after T4 = (%+v, %v)", rep, err)
	}

	// 3. T4 Atomicity Fault Injection at EVERY SQL boundary!
	alice := makePrincipal(t, "alice", "submitter")
	faultBody := []byte(`{"entity_id":"fault-01","value":12.5}`)
	kFault, _ := application.ParseIdempotencyKey("t4-fault-key")
	cmdFault, _ := application.NewAdmissionCommand(alice, rev1.Pipeline, kFault, application.ComputeBodyFingerprint(faultBody), faultBody, nil, "")
	if _, err := admitSvc.Admit(ctx, cmdFault); err != nil {
		t.Fatalf("admit fault job: %v", err)
	}
	faultClaims, err := store.ClaimJobs(ctx, "w-fault", 1, 30*time.Second)
	if err != nil || len(faultClaims) != 1 {
		t.Fatalf("claim fault job: %v", err)
	}
	fc := faultClaims[0]

	faultCases := []struct {
		name  string
		hooks postgres.FaultHooks
	}{
		{"before_result_insert", postgres.FaultHooks{BeforeT4ResultInsert: func(context.Context) error { return errors.New("inject 1") }}},
		{"after_result_insert", postgres.FaultHooks{AfterT4ResultInsert: func(context.Context) error { return errors.New("inject 2") }}},
		{"after_outbox_insert", postgres.FaultHooks{AfterT4OutboxInsert: func(context.Context) error { return errors.New("inject 3") }}},
		{"after_job_update", postgres.FaultHooks{AfterT4JobUpdate: func(context.Context) error { return errors.New("inject 4") }}},
		{"after_history_and_capacity_before_commit", postgres.FaultHooks{AfterT4HistoryAndCapacityBeforeCommit: func(context.Context) error { return errors.New("inject 5") }}},
	}
	for _, tc := range faultCases {
		t.Run("t4_rollback_"+tc.name, func(t *testing.T) {
			h := tc.hooks
			store.SetFaultHooks(&h)
			defer store.SetFaultHooks(nil)

			if err := workerPool.ProcessClaim(ctx, fc); err == nil {
				t.Fatalf("%s: expected injected fault error", tc.name)
			}
			var rCnt, pCnt int
			var st string
			_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.results WHERE job_id=$1`, fc.JobID.String()).Scan(&rCnt)
			_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.publications WHERE job_id=$1`, fc.JobID.String()).Scan(&pCnt)
			_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, fc.JobID.String()).Scan(&st)
			if rCnt != 0 || pCnt != 0 || st != "PROCESSING" {
				t.Fatalf("%s: partial T4 write leaked! results=%d pubs=%d status=%s", tc.name, rCnt, pCnt, st)
			}
			if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
				t.Fatalf("%s: capacity drifted after rollback: (%+v, %v)", tc.name, rep, err)
			}
		})
	}

	// 4. T4 Ambiguous Commit Reconciliation: DB commits, hook simulates lost ACK -> ProcessClaim reconciles cleanly!
	store.SetFaultHooks(&postgres.FaultHooks{
		AfterT4CommitAmbiguous: func(context.Context) error { return errors.New("network drop after commit") },
	})
	if err := workerPool.ProcessClaim(ctx, fc); err != nil {
		t.Fatalf("T4 ambiguous commit reconciliation failed: %v", err)
	}
	store.SetFaultHooks(nil)
	var fcStatus string
	_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, fc.JobID.String()).Scan(&fcStatus)
	if fcStatus != "PUBLISH_PENDING" {
		t.Fatalf("after T4 ambiguous reconciliation status = %s, want PUBLISH_PENDING", fcStatus)
	}

	// 5. Panic containment & transient retry in bounded WorkerPool.Run!
	panicProcID, _ := domain.ParseProcessorID("panicker")
	panicProcVer, _ := domain.ParseProcessorVersion("1.0.0")
	panicKey, _ := domain.NewProcessorKey(panicProcID, panicProcVer)
	flakyProcID, _ := domain.ParseProcessorID("flaky")
	flakyProcVer, _ := domain.ParseProcessorVersion("1.0.0")
	flakyKey, _ := domain.NewProcessorKey(flakyProcID, flakyProcVer)

	pipe2, _ := domain.ParsePipelineID("other-pipeline")
	panicSnapRaw := rev1.Clone()
	panicSnapRaw.Pipeline = pipe2
	panicSnapRaw.Revision, _ = domain.ParsePipelineRevision("1")
	panicSnapRaw.Processor = panicKey
	panicSnap, _ := panicSnapRaw.Finalize()
	_ = store.PutRevision(ctx, panicSnap)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: pipe2, ActiveRevision: panicSnap.Revision, Enabled: true})

	kPanic, _ := application.ParseIdempotencyKey("panic-job")
	cmdPanic, _ := application.NewAdmissionCommand(alice, pipe2, kPanic, application.ComputeBodyFingerprint(faultBody), faultBody, nil, "")
	outPanic, err := admitSvc.Admit(ctx, cmdPanic)
	if err != nil {
		t.Fatalf("admit panic job: %v", err)
	}

	flakySnapRaw := panicSnapRaw.Clone()
	flakySnapRaw.Revision, _ = domain.ParsePipelineRevision("2")
	flakySnapRaw.Processor = flakyKey
	flakySnap, _ := flakySnapRaw.Finalize()
	_ = store.PutRevision(ctx, flakySnap)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: pipe2, ActiveRevision: flakySnap.Revision, Enabled: true})

	kFlaky, _ := application.ParseIdempotencyKey("flaky-job")
	cmdFlaky, _ := application.NewAdmissionCommand(alice, pipe2, kFlaky, application.ComputeBodyFingerprint(faultBody), faultBody, nil, "")
	outFlaky, err := admitSvc.Admit(ctx, cmdFlaky)
	if err != nil {
		t.Fatalf("admit flaky job: %v", err)
	}

	flakyProc := &flakyOnceProcessor{}
	reg2, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: rev1.Processor, Processor: transform.New()},
		{Key: panicKey, Processor: panicProcessor{}},
		{Key: flakyKey, Processor: flakyProc},
	})
	poolRun, _ := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "worker-run", WorkerSlots: 2, ClaimBatchSize: 2,
		PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		ReapInterval: 100 * time.Millisecond, ReapBatchSize: 10,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 20 * time.Millisecond,
		MaxLogicalBytes: 512 << 20, RandUnit: func() float64 { return 0 },
	}, store, store, reg2, compiler)

	runCtx, cancelRun := context.WithCancel(ctx)
	doneRun := make(chan error, 1)
	go func() { doneRun <- poolRun.Run(runCtx) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var sPanic, sFlaky string
		_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, outPanic.Job.JobID.String()).Scan(&sPanic)
		_ = migPool.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id=$1`, outFlaky.Job.JobID.String()).Scan(&sFlaky)
		if sPanic == "PROCESSING_FAILED" && sFlaky == "PUBLISH_PENDING" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancelRun()
	if err := <-doneRun; err != nil {
		t.Fatalf("WorkerPool.Run clean shutdown error: %v", err)
	}

	var pCode string
	var pStatus, fStatus string
	var fAtt int
	_ = migPool.QueryRow(ctx, `SELECT status, failure_code FROM eventworks.jobs WHERE id=$1`, outPanic.Job.JobID.String()).Scan(&pStatus, &pCode)
	_ = migPool.QueryRow(ctx, `SELECT status, process_attempt_total FROM eventworks.jobs WHERE id=$1`, outFlaky.Job.JobID.String()).Scan(&fStatus, &fAtt)
	if pStatus != "PROCESSING_FAILED" || pCode != "PROCESSOR_PANIC" {
		t.Fatalf("panic job = (%s, %s), want (PROCESSING_FAILED, PROCESSOR_PANIC)", pStatus, pCode)
	}
	if fStatus != "PUBLISH_PENDING" || fAtt != 2 {
		t.Fatalf("flaky job = (%s, att=%d), want (PUBLISH_PENDING, 2)", fStatus, fAtt)
	}
	if rep, err := store.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("final ReconcileCapacity = (%+v, %v)", rep, err)
	}

	// 6. Restart recovery after claim + passthrough processor + output schema violation rejection.
	ptID, _ := domain.ParseProcessorID("passthrough")
	ptVer, _ := domain.ParseProcessorVersion("1.0.0")
	ptKey, _ := domain.NewProcessorKey(ptID, ptVer)
	ptSnapRaw := rev1.Clone()
	ptSnapRaw.Pipeline = pipe2
	ptSnapRaw.Revision, _ = domain.ParsePipelineRevision("3")
	ptSnapRaw.Processor = ptKey
	ptSnapRaw.OutputSchemaID = "pt-out-v1"
	ptSnapRaw.OutputSchemaBytes = []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","required":["entity_id","value"]}`)
	ptSnap, err := ptSnapRaw.Finalize()
	if err != nil {
		t.Fatalf("Finalize ptSnap: %v", err)
	}
	_ = store.PutRevision(ctx, ptSnap)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: pipe2, ActiveRevision: ptSnap.Revision, Enabled: true})

	kRestart, _ := application.ParseIdempotencyKey("restart-claim-job")
	cmdRestart, _ := application.NewAdmissionCommand(alice, pipe2, kRestart, application.ComputeBodyFingerprint(faultBody), faultBody, nil, "")
	outRestart, err := admitSvc.Admit(ctx, cmdRestart)
	if err != nil {
		t.Fatalf("admit restart job: %v", err)
	}
	// Worker 1 claims the job, then "crashes" (we close its pool without finishing).
	crashStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open crashStore: %v", err)
	}
	crashClaims, err := crashStore.ClaimJobs(ctx, "crashed-worker", 1, 200*time.Millisecond)
	if err != nil || len(crashClaims) != 1 || crashClaims[0].JobID != outRestart.Job.JobID {
		t.Fatalf("crashStore claim = (%+v, %v)", crashClaims, err)
	}
	crashStore.Close()
	time.Sleep(300 * time.Millisecond)

	// Fresh Worker 2 opens a new Store, reclaims expired lease, processes passthrough, commits T4 cleanly!
	recoverStore, err := postgres.NewStore(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("open recoverStore: %v", err)
	}
	defer recoverStore.Close()
	regPT, _ := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: ptKey, Processor: passthrough.New()},
	})
	poolRec, _ := execution.NewWorkerPool(execution.WorkerPoolConfig{
		WorkerOwner: "recovered-worker", WorkerSlots: 1, ClaimBatchSize: 1,
		PollInterval: 20 * time.Millisecond, AttemptTimeout: 5 * time.Second,
		LeaseDuration: 30 * time.Second, RenewalInterval: 5 * time.Second,
		RetryBaseDelay: 10 * time.Millisecond, RetryMaxDelay: 50 * time.Millisecond,
		MaxLogicalBytes: 512 << 20, RandUnit: func() float64 { return 0 },
	}, recoverStore, recoverStore, regPT, compiler)
	if n, err := poolRec.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("recovered worker ProcessOnce = (%d, %v), want (1, nil)", n, err)
	}
	var recStatus string
	var recAtt int
	var recFence int64
	_ = migPool.QueryRow(ctx, `SELECT status, process_attempt_total, lease_fence FROM eventworks.jobs WHERE id=$1`, outRestart.Job.JobID.String()).Scan(&recStatus, &recAtt, &recFence)
	if recStatus != "PUBLISH_PENDING" || recAtt != 2 || recFence != 2 {
		t.Fatalf("recovered job = (%s, att=%d, fence=%d), want (PUBLISH_PENDING, 2, 2)", recStatus, recAtt, recFence)
	}

	// Output schema violation check: passthrough output lacks "processed_value" required by output-v1 schema!
	badOutSnapRaw := ptSnapRaw.Clone()
	badOutSnapRaw.Revision, _ = domain.ParsePipelineRevision("4")
	badOutSnapRaw.OutputSchemaID = "output-v1"
	badOutSnapRaw.OutputSchemaBytes = loadDraftFile(t, "output-v1.schema.json")
	badOutSnap, _ := badOutSnapRaw.Finalize()
	_ = store.PutRevision(ctx, badOutSnap)
	_ = store.SetActivation(ctx, application.PipelineActivation{Pipeline: pipe2, ActiveRevision: badOutSnap.Revision, Enabled: true})

	kBadOut, _ := application.ParseIdempotencyKey("bad-output-schema-job")
	cmdBadOut, _ := application.NewAdmissionCommand(alice, pipe2, kBadOut, application.ComputeBodyFingerprint(faultBody), faultBody, nil, "")
	outBadOut, err := admitSvc.Admit(ctx, cmdBadOut)
	if err != nil {
		t.Fatalf("admit bad-out job: %v", err)
	}
	if n, err := poolRec.ProcessOnce(ctx); err != nil || n != 1 {
		t.Fatalf("bad-out ProcessOnce = (%d, %v)", n, err)
	}
	var boStatus, boCode string
	var boResCnt, boPubCnt int
	_ = migPool.QueryRow(ctx, `SELECT status, failure_code FROM eventworks.jobs WHERE id=$1`, outBadOut.Job.JobID.String()).Scan(&boStatus, &boCode)
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.results WHERE job_id=$1`, outBadOut.Job.JobID.String()).Scan(&boResCnt)
	_ = migPool.QueryRow(ctx, `SELECT COUNT(*) FROM eventworks.publications WHERE job_id=$1`, outBadOut.Job.JobID.String()).Scan(&boPubCnt)
	if boStatus != "PROCESSING_FAILED" || boCode != "OUTPUT_SCHEMA_VIOLATION" || boResCnt != 0 || boPubCnt != 0 {
		t.Fatalf("bad output job = (%s, %s, res=%d, pub=%d), want (PROCESSING_FAILED, OUTPUT_SCHEMA_VIOLATION, 0, 0)", boStatus, boCode, boResCnt, boPubCnt)
	}
	if rep, err := recoverStore.ReconcileCapacity(ctx); err != nil || !rep.Consistent {
		t.Fatalf("ReconcileCapacity after restart+badOut = (%+v, %v)", rep, err)
	}
}
