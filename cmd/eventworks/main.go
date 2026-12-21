package main

import (
	"context"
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
	cfg, err := config.Load(os.LookupEnv)
	if err == nil {
		err = bootstrap.Run(ctx, cfg, logger)
	}
	if err != nil {
		logger.Error("application stopped", "error_code", bootstrap.ClassifyRuntimeErrorCode(err))
		os.Exit(1)
	}
}
