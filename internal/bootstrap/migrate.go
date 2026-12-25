package bootstrap

import (
	"context"
	"log/slog"

	"github.com/PenHsuanWang/event-works/internal/adapter/outbound/postgres"
	"github.com/PenHsuanWang/event-works/internal/config"
	"github.com/PenHsuanWang/event-works/migrations"
)

// RunMigrate executes the dedicated one-shot PostgreSQL schema migration and
// optional least-privilege runtime role grant lifecycle (Decision X).
//
// It starts zero HTTP listeners, workers, relays, or Kafka clients, publishes
// no pipeline activations, uses dedicated EVENTWORKS_MIGRATOR_DSN credentials
// only, and never logs raw DSN or secret material.
func RunMigrate(ctx context.Context, cfg config.MigrateConfig, logger *slog.Logger) error {
	if err := cfg.Validate(); err != nil {
		return WrapConfigError(err)
	}
	if logger == nil {
		logger = slog.Default()
	}

	overallCtx, cancel := context.WithTimeout(ctx, cfg.OverallTimeout)
	defer cancel()

	pool, err := postgres.OpenMigratorPool(overallCtx, postgres.MigratorConfig{
		DSN:                   cfg.DSN,
		ConnectTimeout:        cfg.ConnectTimeout,
		LockTimeout:           cfg.LockTimeout,
		StatementTimeout:      cfg.StatementTimeout,
		OverallTimeout:        cfg.OverallTimeout,
		RequireTLS:            cfg.RequireTLS,
		AllowInsecureTestMode: cfg.AllowInsecureTestMode,
	})
	if err != nil {
		return err
	}
	defer pool.Close()

	res, err := postgres.ApplyMigrationsAndGrants(overallCtx, pool, postgres.MigrateAndGrantOptions{
		MigrationsFS:     migrations.FS,
		ExpectedVersion:  postgres.CurrentSchemaVersion,
		RuntimeRole:      cfg.RuntimeRole,
		LockTimeout:      cfg.LockTimeout,
		StatementTimeout: cfg.StatementTimeout,
	})
	if err != nil {
		return err
	}

	logger.Info("database migration completed",
		"schema_version", res.CurrentVersion,
		"applied_count", len(res.AppliedVersions),
		"runtime_role_granted", res.RuntimeRoleGranted != "",
		"build_version", BuildVersion,
	)
	return nil
}
