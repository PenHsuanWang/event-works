package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/PenHsuanWang/event-works/internal/bootstrap"
	"github.com/PenHsuanWang/event-works/internal/config"
)

func TestRunCLIDispatchAndCommandRejection(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	emptyEnv := func(string) (string, bool) { return "", false }

	t.Run("no_args_starts_default_off_foundation_server", func(t *testing.T) {
		var serverCalled, migrateCalled bool
		var gotCfg config.Config
		err := runCLI(
			context.Background(),
			nil,
			emptyEnv,
			logger,
			func(_ context.Context, cfg config.Config, _ *slog.Logger) error {
				serverCalled = true
				gotCfg = cfg
				return nil
			},
			func(_ context.Context, _ config.MigrateConfig, _ *slog.Logger) error {
				migrateCalled = true
				return nil
			},
		)
		if err != nil {
			t.Fatalf("runCLI no-args returned error: %v", err)
		}
		if !serverCalled || migrateCalled {
			t.Fatalf("expected serverCalled=true migrateCalled=false, got server=%v migrate=%v", serverCalled, migrateCalled)
		}
		if gotCfg.BusinessEnabled {
			t.Fatalf("Foundation default must keep BusinessEnabled=false")
		}
		if gotCfg.HTTPAddr != "127.0.0.1:8080" {
			t.Fatalf("unexpected default HTTPAddr %q", gotCfg.HTTPAddr)
		}
	})

	t.Run("migrate_subcommand_invokes_migrator_only", func(t *testing.T) {
		var serverCalled, migrateCalled bool
		var gotMigrate config.MigrateConfig
		env := func(k string) (string, bool) {
			switch k {
			case "EVENTWORKS_MIGRATOR_DSN":
				return "postgres://ew_migrator:pw@db.internal:5432/eventworks?sslmode=verify-full", true
			case "EVENTWORKS_RUNTIME_ROLE":
				return "ew_runtime", true
			default:
				return "", false
			}
		}
		err := runCLI(
			context.Background(),
			[]string{"migrate"},
			env,
			logger,
			func(_ context.Context, _ config.Config, _ *slog.Logger) error {
				serverCalled = true
				return nil
			},
			func(_ context.Context, cfg config.MigrateConfig, _ *slog.Logger) error {
				migrateCalled = true
				gotMigrate = cfg
				return nil
			},
		)
		if err != nil {
			t.Fatalf("runCLI migrate returned error: %v", err)
		}
		if serverCalled || !migrateCalled {
			t.Fatalf("expected serverCalled=false migrateCalled=true, got server=%v migrate=%v", serverCalled, migrateCalled)
		}
		if gotMigrate.RuntimeRole != "ew_runtime" || !gotMigrate.RequireTLS {
			t.Fatalf("unexpected migrate config: %+v", gotMigrate)
		}
	})

	t.Run("migrate_never_falls_back_to_runtime_dsn", func(t *testing.T) {
		var serverCalled, migrateCalled bool
		env := func(k string) (string, bool) {
			if k == "EVENTWORKS_DATABASE_DSN" {
				return "postgres://ew_runtime:pw@db.internal:5432/eventworks?sslmode=verify-full", true
			}
			return "", false
		}
		err := runCLI(
			context.Background(),
			[]string{"migrate"},
			env,
			logger,
			func(_ context.Context, _ config.Config, _ *slog.Logger) error {
				serverCalled = true
				return nil
			},
			func(_ context.Context, _ config.MigrateConfig, _ *slog.Logger) error {
				migrateCalled = true
				return nil
			},
		)
		if err == nil {
			t.Fatal("expected migrate to fail without EVENTWORKS_MIGRATOR_DSN")
		}
		if serverCalled || migrateCalled {
			t.Fatalf("expected neither runner invoked on invalid config")
		}
		if got := bootstrap.ClassifyRuntimeErrorCode(err); got != "INVALID_CONFIG" {
			t.Fatalf("ClassifyRuntimeErrorCode = %q, want INVALID_CONFIG", got)
		}
	})

	invalidCommands := [][]string{
		{"serve"},
		{"purge"},
		{"--help"},
		{"migrate", "--extra"},
		{"migrate", "down"},
		{""},
	}
	for _, args := range invalidCommands {
		t.Run("reject_unknown_"+args[0], func(t *testing.T) {
			var serverCalled, migrateCalled bool
			err := runCLI(
				context.Background(),
				args,
				emptyEnv,
				logger,
				func(_ context.Context, _ config.Config, _ *slog.Logger) error {
					serverCalled = true
					return nil
				},
				func(_ context.Context, _ config.MigrateConfig, _ *slog.Logger) error {
					migrateCalled = true
					return nil
				},
			)
			if !errors.Is(err, bootstrap.ErrInvalidCommand) {
				t.Fatalf("args=%v: got err=%v, want ErrInvalidCommand", args, err)
			}
			if serverCalled || migrateCalled {
				t.Fatalf("args=%v: unknown command must never start server or migrator", args)
			}
			if got := bootstrap.ClassifyRuntimeErrorCode(err); got != "INVALID_COMMAND" {
				t.Fatalf("ClassifyRuntimeErrorCode = %q, want INVALID_COMMAND", got)
			}
		})
	}
}
