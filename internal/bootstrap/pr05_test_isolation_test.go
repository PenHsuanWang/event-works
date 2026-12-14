package bootstrap_test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
)

const (
	pgDestructiveOptInEnv   = "EVENTWORKS_TEST_PG_ALLOW_DESTRUCTIVE"
	pgDestructiveOptInToken = "YES_DROP_EVENTWORKS_TEST_SCHEMA"
	pgDisposableCommentTag  = "eventworks_disposable_test_db"
	kafkaIsolatedOptInEnv   = "EVENTWORKS_TEST_KAFKA_ALLOW_ISOLATED"
	kafkaIsolatedOptInToken = "YES_ISOLATED_TEST_KAFKA"
)

type validatedPR05PGTarget struct {
	Database     string
	Host         string
	Port         uint16
	MigratorUser string
	RuntimeUser  string
}

// validatePR05PGIsolation enforces the complete PR04 F05-B / F11 destructive
// PostgreSQL safeguards using pgxpool.ParseConfig (NOT raw URL strings alone)
// before any destructive reset in bootstrap integration tests (F04).
func validatePR05PGIsolation(optIn, migratorDSN, runtimeDSN, expectedRuntimeRole string) (validatedPR05PGTarget, error) {
	if optIn != pgDestructiveOptInToken {
		return validatedPR05PGTarget{}, fmt.Errorf("destructive DB reset blocked: %s must equal %q", pgDestructiveOptInEnv, pgDestructiveOptInToken)
	}
	migCfg, err := pgxpool.ParseConfig(strings.TrimSpace(migratorDSN))
	if err != nil || migCfg == nil || migCfg.ConnConfig == nil {
		return validatedPR05PGTarget{}, fmt.Errorf("invalid migrator DSN")
	}
	runCfg, err := pgxpool.ParseConfig(strings.TrimSpace(runtimeDSN))
	if err != nil || runCfg == nil || runCfg.ConnConfig == nil {
		return validatedPR05PGTarget{}, fmt.Errorf("invalid runtime DSN")
	}
	if len(migCfg.ConnConfig.Fallbacks) > 0 || len(runCfg.ConnConfig.Fallbacks) > 0 {
		return validatedPR05PGTarget{}, fmt.Errorf("destructive test DSNs must not contain multi-host fallback targets")
	}
	mHost := strings.TrimSpace(migCfg.ConnConfig.Host)
	rHost := strings.TrimSpace(runCfg.ConnConfig.Host)
	if mHost == "" || !strings.EqualFold(mHost, rHost) {
		return validatedPR05PGTarget{}, fmt.Errorf("effective migrator host (%q) and runtime host (%q) must match", mHost, rHost)
	}
	if migCfg.ConnConfig.Port == 0 || migCfg.ConnConfig.Port != runCfg.ConnConfig.Port {
		return validatedPR05PGTarget{}, fmt.Errorf("effective migrator port (%d) and runtime port (%d) must match", migCfg.ConnConfig.Port, runCfg.ConnConfig.Port)
	}
	migDB := strings.TrimSpace(migCfg.ConnConfig.Database)
	runDB := strings.TrimSpace(runCfg.ConnConfig.Database)
	if migDB == "" || migDB != runDB {
		return validatedPR05PGTarget{}, fmt.Errorf("effective migrator database (%q) and runtime database (%q) must match", migDB, runDB)
	}
	lowerDB := strings.ToLower(migDB)
	if !strings.HasSuffix(lowerDB, "_test") || lowerDB == "postgres" || lowerDB == "eventworks" {
		return validatedPR05PGTarget{}, fmt.Errorf("effective database %q is not a dedicated *_test disposable database", migDB)
	}
	for _, forbidden := range []string{"prod", "staging", "stage", "live", "main"} {
		if strings.Contains(lowerDB, forbidden) {
			return validatedPR05PGTarget{}, fmt.Errorf("effective database %q contains forbidden non-disposable segment %q", migDB, forbidden)
		}
	}
	migUser := strings.TrimSpace(migCfg.ConnConfig.User)
	runUser := strings.TrimSpace(runCfg.ConnConfig.User)
	if migUser == "" || runUser == "" || migUser == runUser {
		return validatedPR05PGTarget{}, fmt.Errorf("effective migrator user (%q) and runtime user (%q) must be distinct non-empty roles", migUser, runUser)
	}
	if expectedRuntimeRole != "" && runUser != expectedRuntimeRole {
		return validatedPR05PGTarget{}, fmt.Errorf("effective runtime user (%q) does not match expected role (%q)", runUser, expectedRuntimeRole)
	}
	return validatedPR05PGTarget{
		Database:     migDB,
		Host:         mHost,
		Port:         migCfg.ConnConfig.Port,
		MigratorUser: migUser,
		RuntimeUser:  runUser,
	}, nil
}

// validatePR05KafkaIsolation enforces explicit isolated test broker and synthetic
// disposable topic safeguards so integration tests and subprocess helpers can
// never accidentally write to staging or production Kafka clusters (F04).
func validatePR05KafkaIsolation(optIn string, brokers []string, topic string) error {
	if optIn != kafkaIsolatedOptInToken {
		return fmt.Errorf("isolated Kafka test blocked: %s must equal %q", kafkaIsolatedOptInEnv, kafkaIsolatedOptInToken)
	}
	if len(brokers) == 0 {
		return fmt.Errorf("at least one isolated test Kafka broker is required")
	}
	for _, b := range brokers {
		host, port, err := net.SplitHostPort(strings.TrimSpace(b))
		if err != nil || host == "" || port == "" {
			return fmt.Errorf("invalid Kafka test broker %q", b)
		}
		lowerHost := strings.ToLower(host)
		if lowerHost != "127.0.0.1" && lowerHost != "localhost" && lowerHost != "::1" {
			return fmt.Errorf("Kafka test broker %q is not an isolated loopback target", b)
		}
	}
	lowerTopic := strings.ToLower(strings.TrimSpace(topic))
	if lowerTopic == "" || (!strings.Contains(lowerTopic, ".test.") && !strings.HasSuffix(lowerTopic, "_test") && !strings.HasPrefix(lowerTopic, "test.")) {
		return fmt.Errorf("Kafka test topic %q must be an explicit synthetic test topic (*.test.*, *_test, or test.*)", topic)
	}
	for _, forbidden := range []string{"prod", "staging", "stage", "live", "main"} {
		if strings.Contains(lowerTopic, forbidden) {
			return fmt.Errorf("Kafka test topic %q contains forbidden non-disposable segment %q", topic, forbidden)
		}
	}
	return nil
}

// verifyDualLivePGIdentity verifies BOTH live migrator and runtime PostgreSQL
// connections against current_database(), current_user, inet_server_port(), and
// shobj_description == 'eventworks_disposable_test_db' before any DROP SCHEMA (F04).
func verifyDualLivePGIdentity(t *testing.T, ctx context.Context, migPool *pgxpool.Pool, runDSN string, target validatedPR05PGTarget) {
	t.Helper()
	checkConn := func(label string, pool *pgxpool.Pool, wantUser string) int {
		var actualDB, actualUser string
		var srvPort int
		var dbComment *string
		if err := pool.QueryRow(ctx, `
			SELECT current_database(), current_user, COALESCE(inet_server_port(), 0), shobj_description(oid, 'pg_database')
			FROM pg_database
			WHERE datname = current_database()`,
		).Scan(&actualDB, &actualUser, &srvPort, &dbComment); err != nil {
			t.Fatalf("F04 verify live %s connection identity: %v", label, err)
		}
		if actualDB != target.Database || actualUser != wantUser || dbComment == nil || *dbComment != pgDisposableCommentTag {
			gotComment := "<nil>"
			if dbComment != nil {
				gotComment = *dbComment
			}
			t.Fatalf("F04 refused destructive reset (%s): db=%q (want %q), user=%q (want %q), comment=%q (want %q)",
				label, actualDB, target.Database, actualUser, wantUser, gotComment, pgDisposableCommentTag)
		}
		return srvPort
	}
	migPort := checkConn("migrator", migPool, target.MigratorUser)
	rtPool, err := postgres.OpenPool(ctx, pgCfgFor(runDSN))
	if err != nil {
		t.Fatalf("F04 open runtime identity verification pool: %v", err)
	}
	rtPort := checkConn("runtime", rtPool, target.RuntimeUser)
	rtPool.Close()
	if migPort != rtPort {
		t.Fatalf("F04 refused destructive reset: live migrator server port (%d) != runtime server port (%d)", migPort, rtPort)
	}
}

func TestF04IntegrationTestIsolationGuards(t *testing.T) {
	validMig := "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_test?sslmode=disable"
	validRun := "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks_test?sslmode=disable"

	if _, err := validatePR05PGIsolation(pgDestructiveOptInToken, validMig, validRun, "ew_runtime"); err != nil {
		t.Fatalf("valid PG isolation config rejected: %v", err)
	}
	pgNegCases := []struct {
		name  string
		optIn string
		mig   string
		run   string
		role  string
	}{
		{"missing_opt_in", "", validMig, validRun, "ew_runtime"},
		{"prod_db_name", pgDestructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_prod_test?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks_prod_test?sslmode=disable", "ew_runtime"},
		{"query_override_dbname", pgDestructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_test?dbname=eventworks&sslmode=disable", validRun, "ew_runtime"},
		{"multihost_fallback", pgDestructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432,127.0.0.1:55433/eventworks_test?sslmode=disable", validRun, "ew_runtime"},
		{"same_role", pgDestructiveOptInToken, validMig, validMig, "ew_migrator"},
		{"mismatched_port", pgDestructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:5432/eventworks_test?sslmode=disable", validRun, "ew_runtime"},
		{"role_mismatch", pgDestructiveOptInToken, validMig, validRun, "other_role"},
	}
	for _, tc := range pgNegCases {
		t.Run("pg_"+tc.name, func(t *testing.T) {
			if _, err := validatePR05PGIsolation(tc.optIn, tc.mig, tc.run, tc.role); err == nil {
				t.Fatalf("F04 PG guard failed to reject %s", tc.name)
			}
		})
	}

	if err := validatePR05KafkaIsolation(kafkaIsolatedOptInToken, []string{"127.0.0.1:19092"}, "eventworks.test.processed.v1"); err != nil {
		t.Fatalf("valid Kafka isolation config rejected: %v", err)
	}
	kafkaNegCases := []struct {
		name    string
		optIn   string
		brokers []string
		topic   string
	}{
		{"missing_opt_in", "", []string{"127.0.0.1:19092"}, "eventworks.test.processed.v1"},
		{"remote_broker_rejected", kafkaIsolatedOptInToken, []string{"kafka.prod.internal:9093"}, "eventworks.test.processed.v1"},
		{"non_test_topic_rejected", kafkaIsolatedOptInToken, []string{"127.0.0.1:19092"}, "eventworks.orders.v1"},
		{"prod_topic_segment_rejected", kafkaIsolatedOptInToken, []string{"127.0.0.1:19092"}, "eventworks.prod.test.v1"},
		{"empty_brokers", kafkaIsolatedOptInToken, nil, "eventworks.test.processed.v1"},
	}
	for _, tc := range kafkaNegCases {
		t.Run("kafka_"+tc.name, func(t *testing.T) {
			if err := validatePR05KafkaIsolation(tc.optIn, tc.brokers, tc.topic); err == nil {
				t.Fatalf("F04 Kafka guard failed to reject %s", tc.name)
			}
		})
	}
}
