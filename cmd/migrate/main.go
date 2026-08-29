package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"atlasflow/internal/bootstrap"
	"atlasflow/internal/config"
	"atlasflow/internal/logging"
)

func main() {
	cfg, err := config.Load("atlasflow-migrate", "0")
	if err != nil {
		panic(err)
	}
	if cfg.DatabaseURL == "" {
		panic("DATABASE_URL must be set for migrations")
	}

	logger := logging.New(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := bootstrap.ApplyMigrations(ctx, cfg.DatabaseURL, "migrations", logger); err != nil {
		logger.Error("migration bootstrap failed", "error", err)
		os.Exit(1)
	}
	logger.Info("migrations complete")
}
