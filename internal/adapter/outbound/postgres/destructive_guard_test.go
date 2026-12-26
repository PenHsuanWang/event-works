package postgres_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
)

const (
	destructiveOptInEnv    = "EVENTWORKS_TEST_PG_ALLOW_DESTRUCTIVE"
	destructiveOptInToken  = "YES_DROP_EVENTWORKS_TEST_SCHEMA"
	roleAdminOptInEnv      = "EVENTWORKS_TEST_PG_ALLOW_ROLE_ADMIN"
	roleAdminOptInToken    = "YES_CREATE_DISPOSABLE_TEST_ROLE"
	disposableDBCommentTag = "eventworks_disposable_test_db"
)

type validatedDestructiveTarget struct {
	Database     string
	Host         string
	Port         uint16
	MigratorUser string
	RuntimeUser  string
}

// validateDestructiveTestEnv enforces F05-B and F11 safeguards using pgxpool.ParseConfig
// (NOT raw URL strings alone) so query parameter overrides, libpq keyword/value forms,
// default ports, and multi-host fallback targets are all validated before any destructive reset:
//   - Requires explicit destructive opt-in token.
//   - Rejects multi-host / fallback configurations (ambiguous target).
//   - Requires migrator and runtime effective Host, Port, and Database to match exactly.
//   - Requires dedicated *_test non-production effective Database name.
//   - Requires distinct non-empty migrator and runtime roles, and runtime user == runtimeRole.
//   - Live test harness additionally verifies current_database(), current_user,
//     inet_server_port(), and shobj_description == 'eventworks_disposable_test_db'
//     on BOTH live connections before executing DROP SCHEMA.
func validateDestructiveTestEnv(optIn, migratorDSN, runtimeDSN, expectedRuntimeRole string) (validatedDestructiveTarget, error) {
	if optIn != destructiveOptInToken {
		return validatedDestructiveTarget{}, fmt.Errorf("destructive DB reset blocked: %s must equal %q", destructiveOptInEnv, destructiveOptInToken)
	}
	migCfg, err := pgxpool.ParseConfig(strings.TrimSpace(migratorDSN))
	if err != nil || migCfg == nil || migCfg.ConnConfig == nil {
		return validatedDestructiveTarget{}, fmt.Errorf("invalid migrator DSN")
	}
	runCfg, err := pgxpool.ParseConfig(strings.TrimSpace(runtimeDSN))
	if err != nil || runCfg == nil || runCfg.ConnConfig == nil {
		return validatedDestructiveTarget{}, fmt.Errorf("invalid runtime DSN")
	}

	// F11: Reject multi-host / fallback targets whose effective destination is ambiguous.
	if len(migCfg.ConnConfig.Fallbacks) > 0 || len(runCfg.ConnConfig.Fallbacks) > 0 {
		return validatedDestructiveTarget{}, fmt.Errorf("destructive test DSNs must not contain multi-host fallback targets")
	}

	mHost := strings.TrimSpace(migCfg.ConnConfig.Host)
	rHost := strings.TrimSpace(runCfg.ConnConfig.Host)
	if mHost == "" || !strings.EqualFold(mHost, rHost) {
		return validatedDestructiveTarget{}, fmt.Errorf("effective migrator host (%q) and runtime host (%q) must match", mHost, rHost)
	}
	if migCfg.ConnConfig.Port == 0 || migCfg.ConnConfig.Port != runCfg.ConnConfig.Port {
		return validatedDestructiveTarget{}, fmt.Errorf("effective migrator port (%d) and runtime port (%d) must match", migCfg.ConnConfig.Port, runCfg.ConnConfig.Port)
	}

	migDB := strings.TrimSpace(migCfg.ConnConfig.Database)
	runDB := strings.TrimSpace(runCfg.ConnConfig.Database)
	if migDB == "" || migDB != runDB {
		return validatedDestructiveTarget{}, fmt.Errorf("effective migrator database (%q) and runtime database (%q) must match", migDB, runDB)
	}
	lowerDB := strings.ToLower(migDB)
	if !strings.HasSuffix(lowerDB, "_test") || lowerDB == "postgres" || lowerDB == "eventworks" {
		return validatedDestructiveTarget{}, fmt.Errorf("effective database %q is not a dedicated *_test disposable database", migDB)
	}
	for _, forbidden := range []string{"prod", "staging", "stage", "live", "main"} {
		if strings.Contains(lowerDB, forbidden) {
			return validatedDestructiveTarget{}, fmt.Errorf("effective database %q contains forbidden non-disposable segment %q", migDB, forbidden)
		}
	}

	migUser := strings.TrimSpace(migCfg.ConnConfig.User)
	runUser := strings.TrimSpace(runCfg.ConnConfig.User)
	if migUser == "" || runUser == "" || migUser == runUser {
		return validatedDestructiveTarget{}, fmt.Errorf("effective migrator user (%q) and runtime user (%q) must be distinct non-empty roles", migUser, runUser)
	}
	if expectedRuntimeRole != "" && runUser != expectedRuntimeRole {
		return validatedDestructiveTarget{}, fmt.Errorf("effective runtime user (%q) does not match expected role (%q)", runUser, expectedRuntimeRole)
	}

	return validatedDestructiveTarget{
		Database:     migDB,
		Host:         mHost,
		Port:         migCfg.ConnConfig.Port,
		MigratorUser: migUser,
		RuntimeUser:  runUser,
	}, nil
}

// validateLiveDBIdentity verifies observed live PostgreSQL server identity
// values against the expected disposable test target (F08-A).
func validateLiveDBIdentity(
	target validatedDestructiveTarget,
	label string,
	actualDB string,
	actualUser string,
	actualPort int,
	actualComment *string,
	expectedUser string,
	referencePort int,
) error {
	if actualDB != target.Database {
		return fmt.Errorf("F08-A refused destructive reset (%s): live db=%q (want %q)", label, actualDB, target.Database)
	}
	if actualUser != expectedUser {
		return fmt.Errorf("F08-A refused destructive reset (%s): live user=%q (want %q)", label, actualUser, expectedUser)
	}
	if actualComment == nil || *actualComment != disposableDBCommentTag {
		got := "<nil>"
		if actualComment != nil {
			got = *actualComment
		}
		return fmt.Errorf("F08-A refused destructive reset (%s): live db comment=%q (want %q)", label, got, disposableDBCommentTag)
	}
	if actualPort <= 0 {
		return fmt.Errorf("F08-A refused destructive reset (%s): invalid live server port %d", label, actualPort)
	}
	if referencePort > 0 && actualPort != referencePort {
		return fmt.Errorf("F08-A refused destructive reset (%s): live server port (%d) != reference port (%d)", label, actualPort, referencePort)
	}
	return nil
}

// verifyLiveDisposableTarget enforces the authoritative F05-B / F11 / F08-A live
// database identity, role, port, and disposable-sentinel check across every
// provided migrator pool AND a live runtime connection BEFORE any DROP SCHEMA.
func verifyLiveDisposableTarget(t *testing.T, ctx context.Context, env pgEnv, migratorPools ...*pgxpool.Pool) {
	t.Helper()
	if len(migratorPools) == 0 {
		t.Fatalf("F08-A verifyLiveDisposableTarget requires at least one migrator pool")
	}

	checkPool := func(label string, pool *pgxpool.Pool, wantUser string, refPort int) int {
		var actualDB, actualUser string
		var srvPort int
		var dbComment *string
		if err := pool.QueryRow(ctx, `
			SELECT current_database(), current_user, COALESCE(inet_server_port(), 0), shobj_description(oid, 'pg_database')
			FROM pg_database
			WHERE datname = current_database()`,
		).Scan(&actualDB, &actualUser, &srvPort, &dbComment); err != nil {
			t.Fatalf("F08-A verify live %s connection identity: %v", label, err)
		}
		if err := validateLiveDBIdentity(env.target, label, actualDB, actualUser, srvPort, dbComment, wantUser, refPort); err != nil {
			t.Fatalf("%v", err)
		}
		return srvPort
	}

	refPort := 0
	for i, mp := range migratorPools {
		p := checkPool(fmt.Sprintf("migrator[%d]", i), mp, env.target.MigratorUser, refPort)
		if refPort == 0 {
			refPort = p
		}
	}

	rtCheckPool, err := postgres.OpenPool(ctx, testPGConfig(env.runtimeDSN))
	if err != nil {
		t.Fatalf("F08-A open runtime check pool: %v", err)
	}
	defer rtCheckPool.Close()
	_ = checkPool("runtime", rtCheckPool, env.target.RuntimeUser, refPort)
}

func TestF05BAndF11DestructiveIntegrationGuard(t *testing.T) {
	validMig := "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_test?sslmode=disable"
	validRun := "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks_test?sslmode=disable"

	target, err := validateDestructiveTestEnv(destructiveOptInToken, validMig, validRun, "ew_runtime")
	if err != nil || target.Database != "eventworks_test" || target.Port != 55432 || target.MigratorUser != "ew_migrator" || target.RuntimeUser != "ew_runtime" {
		t.Fatalf("valid disposable test env rejected: (%+v, %v)", target, err)
	}

	cases := []struct {
		name  string
		optIn string
		mig   string
		run   string
		role  string
	}{
		{"missing_opt_in_even_on_localhost", "", validMig, validRun, "ew_runtime"},
		{"wrong_opt_in_token", "true", validMig, validRun, "ew_runtime"},
		{"production_db_name_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_prod_test?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks_prod_test?sslmode=disable", "ew_runtime"},
		{"staging_db_name_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/staging_test?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/staging_test?sslmode=disable", "ew_runtime"},
		{"generic_eventworks_db_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks?sslmode=disable", "ew_runtime"},
		{"postgres_default_db_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/postgres?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/postgres?sslmode=disable", "ew_runtime"},
		{"mismatched_databases_rejected", destructiveOptInToken, validMig, "postgres://ew_runtime:pw@127.0.0.1:55432/other_test?sslmode=disable", "ew_runtime"},
		{"mismatched_hosts_rejected", destructiveOptInToken, validMig, "postgres://ew_runtime:pw@localhost:55432/eventworks_test?sslmode=disable", "ew_runtime"},
		{"mismatched_effective_ports_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1/eventworks_test?sslmode=disable", validRun, "ew_runtime"},
		{"same_migrator_and_runtime_role_rejected", destructiveOptInToken, validMig, validMig, "ew_migrator"},
		{"f11_query_override_database_to_prod_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_test?dbname=eventworks&sslmode=disable", validRun, "ew_runtime"},
		{"f11_query_override_user_same_as_migrator_rejected", destructiveOptInToken, validMig, "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks_test?user=ew_migrator&sslmode=disable", "ew_runtime"},
		{"f11_multihost_fallback_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432,127.0.0.1:55433/eventworks_test?sslmode=disable", validRun, "ew_runtime"},
		{"f11_runtime_role_mismatch_rejected", destructiveOptInToken, validMig, validRun, "different_role"},
		{"f11_libpq_keyval_prod_db_rejected", destructiveOptInToken, "host=127.0.0.1 port=55432 user=ew_migrator password=pw dbname=production sslmode=disable", "host=127.0.0.1 port=55432 user=ew_runtime password=pw dbname=production sslmode=disable", "ew_runtime"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := validateDestructiveTestEnv(tc.optIn, tc.mig, tc.run, tc.role); err == nil {
				t.Fatalf("%s: expected destructive guard rejection", tc.name)
			}
		})
	}
}

func TestF08ALiveDBIdentityNegativeControls(t *testing.T) {
	target := validatedDestructiveTarget{
		Database:     "eventworks_test",
		Host:         "127.0.0.1",
		Port:         55432,
		MigratorUser: "ew_migrator",
		RuntimeUser:  "ew_runtime",
	}
	goodTag := disposableDBCommentTag
	wrongTag := "some_other_comment"

	if err := validateLiveDBIdentity(target, "migrator[0]", "eventworks_test", "ew_migrator", 55432, &goodTag, "ew_migrator", 55432); err != nil {
		t.Fatalf("valid live identity rejected: %v", err)
	}

	negCases := []struct {
		name    string
		db      string
		user    string
		port    int
		comment *string
		wantU   string
		refPort int
	}{
		{"missing_live_sentinel_nil", "eventworks_test", "ew_migrator", 55432, nil, "ew_migrator", 55432},
		{"wrong_live_sentinel_tag", "eventworks_test", "ew_migrator", 55432, &wrongTag, "ew_migrator", 55432},
		{"mismatched_live_database", "eventworks_prod", "ew_migrator", 55432, &goodTag, "ew_migrator", 55432},
		{"incorrect_runtime_role", "eventworks_test", "postgres", 55432, &goodTag, "ew_runtime", 55432},
		{"mismatched_pool_server_port", "eventworks_test", "ew_migrator", 55433, &goodTag, "ew_migrator", 55432},
		{"invalid_zero_server_port", "eventworks_test", "ew_migrator", 0, &goodTag, "ew_migrator", 0},
	}
	for _, tc := range negCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateLiveDBIdentity(target, tc.name, tc.db, tc.user, tc.port, tc.comment, tc.wantU, tc.refPort); err == nil {
				t.Fatalf("%s: expected live identity guard rejection", tc.name)
			}
		})
	}
}
