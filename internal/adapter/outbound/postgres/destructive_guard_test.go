package postgres_test

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
)

const (
	destructiveOptInEnv    = "EVENTWORKS_TEST_PG_ALLOW_DESTRUCTIVE"
	destructiveOptInToken  = "YES_DROP_EVENTWORKS_TEST_SCHEMA"
	disposableDBCommentTag = "eventworks_disposable_test_db"
)

// validateDestructiveTestEnv enforces F05-B safeguards before any integration
// test may drop or reset the eventworks schema:
//   - Requires explicit destructive opt-in token.
//   - Requires migrator and runtime DSNs to target the exact same host, port, and database.
//   - Requires distinct migrator and runtime roles.
//   - Rejects production-like or generic database names; requires dedicated *_test database.
//   - Never treats hostname (e.g. localhost) alone as proof of isolation; the live DB
//     harness additionally verifies the PostgreSQL database comment isolation marker.
func validateDestructiveTestEnv(optIn, migratorDSN, runtimeDSN string) (string, error) {
	if optIn != destructiveOptInToken {
		return "", fmt.Errorf("destructive DB reset blocked: %s must equal %q", destructiveOptInEnv, destructiveOptInToken)
	}
	migURL, err := url.Parse(strings.TrimSpace(migratorDSN))
	if err != nil || (migURL.Scheme != "postgres" && migURL.Scheme != "postgresql") || migURL.Host == "" {
		return "", fmt.Errorf("invalid migrator DSN")
	}
	runURL, err := url.Parse(strings.TrimSpace(runtimeDSN))
	if err != nil || (runURL.Scheme != "postgres" && runURL.Scheme != "postgresql") || runURL.Host == "" {
		return "", fmt.Errorf("invalid runtime DSN")
	}
	if !strings.EqualFold(migURL.Host, runURL.Host) {
		return "", fmt.Errorf("migrator host (%s) and runtime host (%s) must target the exact same isolated database", migURL.Host, runURL.Host)
	}
	migDB := strings.TrimPrefix(migURL.Path, "/")
	runDB := strings.TrimPrefix(runURL.Path, "/")
	if migDB == "" || migDB != runDB {
		return "", fmt.Errorf("migrator database (%q) and runtime database (%q) must match", migDB, runDB)
	}
	lowerDB := strings.ToLower(migDB)
	if !strings.HasSuffix(lowerDB, "_test") || lowerDB == "postgres" || lowerDB == "eventworks" {
		return "", fmt.Errorf("database %q is not a dedicated *_test disposable database", migDB)
	}
	for _, forbidden := range []string{"prod", "staging", "stage", "live", "main"} {
		if strings.Contains(lowerDB, forbidden) {
			return "", fmt.Errorf("database %q contains forbidden non-disposable segment %q", migDB, forbidden)
		}
	}
	migUser := ""
	if migURL.User != nil {
		migUser = migURL.User.Username()
	}
	runUser := ""
	if runURL.User != nil {
		runUser = runURL.User.Username()
	}
	if migUser == "" || runUser == "" || migUser == runUser {
		return "", fmt.Errorf("migrator user (%q) and runtime user (%q) must be distinct non-empty roles", migUser, runUser)
	}
	return migDB, nil
}

func TestF05BDestructiveIntegrationGuard(t *testing.T) {
	validMig := "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_test?sslmode=disable"
	validRun := "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks_test?sslmode=disable"

	db, err := validateDestructiveTestEnv(destructiveOptInToken, validMig, validRun)
	if err != nil || db != "eventworks_test" {
		t.Fatalf("valid disposable test env rejected: (%q, %v)", db, err)
	}

	cases := []struct {
		name  string
		optIn string
		mig   string
		run   string
	}{
		{"missing_opt_in_even_on_localhost", "", validMig, validRun},
		{"wrong_opt_in_token", "true", validMig, validRun},
		{"production_db_name_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks_prod_test?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks_prod_test?sslmode=disable"},
		{"staging_db_name_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/staging_test?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/staging_test?sslmode=disable"},
		{"generic_eventworks_db_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/eventworks?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/eventworks?sslmode=disable"},
		{"postgres_default_db_rejected", destructiveOptInToken, "postgres://ew_migrator:pw@127.0.0.1:55432/postgres?sslmode=disable", "postgres://ew_runtime:pw@127.0.0.1:55432/postgres?sslmode=disable"},
		{"mismatched_databases_rejected", destructiveOptInToken, validMig, "postgres://ew_runtime:pw@127.0.0.1:55432/other_test?sslmode=disable"},
		{"mismatched_hosts_rejected", destructiveOptInToken, validMig, "postgres://ew_runtime:pw@127.0.0.1:55433/eventworks_test?sslmode=disable"},
		{"same_migrator_and_runtime_role_rejected", destructiveOptInToken, validMig, validMig},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := validateDestructiveTestEnv(tc.optIn, tc.mig, tc.run); err == nil {
				t.Fatalf("%s: expected destructive guard rejection", tc.name)
			}
		})
	}
	_ = errors.New
}
