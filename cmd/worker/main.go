package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"atlasflow/internal/app"
	"atlasflow/internal/config"
	"atlasflow/internal/logging"
	"atlasflow/internal/workerdaemon"
)

func main() {
	cfg, err := config.Load("atlasflow-worker", "8083")
	if err != nil {
		panic(err)
	}

	logger := logging.New(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	runner, err := workerdaemon.New(cfg.DatabaseURL, cfg.NATSAddr, cfg.WorkerID, cfg.WorkerCapacity, logger)
	if err != nil {
		logger.Error("failed to create worker runner", "error", err)
		os.Exit(1)
	}
	defer func() {
		_ = runner.Close()
	}()
	go func() {
		if err := runner.Run(ctx); err != nil {
			logger.Error("worker runner stopped with error", "error", err)
			stop()
		}
	}()

	// Give the database-backed runner a brief moment to register before readiness checks.
	time.Sleep(250 * time.Millisecond)

	deps := []app.Dependency{
		{Name: "cockroachdb", Address: cfg.CockroachAddr},
		{Name: "nats", Address: cfg.NATSAddr},
		{Name: "etcd", Address: cfg.EtcdAddr},
	}

	if err := app.Run(ctx, cfg, deps, logger); err != nil {
		logger.Error("worker stopped with error", "error", err)
		os.Exit(1)
	}
}
