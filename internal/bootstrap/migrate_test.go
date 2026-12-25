package bootstrap

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/config"
)

func TestRunMigrateValidationAndErrorClassification(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	err := RunMigrate(context.Background(), config.MigrateConfig{}, logger)
	if !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("empty MigrateConfig: got err=%v, want ErrInvalidConfig", err)
	}
	if got := ClassifyRuntimeErrorCode(err); got != "INVALID_CONFIG" {
		t.Fatalf("ClassifyRuntimeErrorCode = %q, want INVALID_CONFIG", got)
	}

	// Verify unreachable isolated local port fails cleanly with DEPENDENCY_UNAVAILABLE
	// and never leaks credentials through ClassifyRuntimeErrorCode.
	cfg := config.MigrateConfig{
		DSN:                   "postgres://ew_migrator:SUPER_SECRET_PASSWORD_999@127.0.0.1:1/eventworks_test?sslmode=disable",
		RequireTLS:            false,
		AllowInsecureTestMode: true,
		ConnectTimeout:        200 * time.Millisecond,
		LockTimeout:           200 * time.Millisecond,
		StatementTimeout:      500 * time.Millisecond,
		OverallTimeout:        2 * time.Second,
	}
	err = RunMigrate(context.Background(), cfg, logger)
	if !errors.Is(err, application.ErrDependencyUnavailable) {
		t.Fatalf("unreachable port: got err=%v, want ErrDependencyUnavailable", err)
	}
	if got := ClassifyRuntimeErrorCode(err); got != "DEPENDENCY_UNAVAILABLE" {
		t.Fatalf("ClassifyRuntimeErrorCode = %q, want DEPENDENCY_UNAVAILABLE", got)
	}
	if got := ClassifyRuntimeErrorCode(application.ErrAmbiguousCommit); got != "AMBIGUOUS_COMMIT" {
		t.Fatalf("ClassifyRuntimeErrorCode(ErrAmbiguousCommit) = %q, want AMBIGUOUS_COMMIT", got)
	}
}
