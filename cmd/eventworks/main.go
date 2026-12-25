package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/PenHsuanWang/event-works/internal/bootstrap"
	"github.com/PenHsuanWang/event-works/internal/config"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := runCLI(ctx, os.Args[1:], os.LookupEnv, logger, bootstrap.Run, bootstrap.RunMigrate); err != nil {
		logger.Error("application stopped", "error_code", bootstrap.ClassifyRuntimeErrorCode(err))
		os.Exit(1)
	}
}

type (
	serverRunner  func(ctx context.Context, cfg config.Config, logger *slog.Logger) error
	migrateRunner func(ctx context.Context, cfg config.MigrateConfig, logger *slog.Logger) error
)

// runCLI dispatches the single-executable EventWorks entrypoint:
//   - no arguments: starts the Foundation (default) or explicitly enabled Business HTTP runtime.
//   - `migrate`: runs the dedicated one-shot PostgreSQL schema migration & grant CLI.
//   - any other command or argument: fails closed with ErrInvalidCommand without starting HTTP.
func runCLI(
	ctx context.Context,
	args []string,
	lookup func(string) (string, bool),
	logger *slog.Logger,
	runServer serverRunner,
	runMigrate migrateRunner,
) error {
	if len(args) == 0 {
		cfg, err := config.Load(lookup)
		if err != nil {
			return bootstrap.WrapConfigError(err)
		}
		return runServer(ctx, cfg, logger)
	}
	if len(args) == 1 && args[0] == "migrate" {
		mcfg, err := config.LoadMigrate(lookup)
		if err != nil {
			return bootstrap.WrapConfigError(err)
		}
		return runMigrate(ctx, mcfg, logger)
	}
	return fmt.Errorf("unsupported command or arguments: %w", bootstrap.ErrInvalidCommand)
}
