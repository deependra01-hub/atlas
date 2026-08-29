package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"atlasflow/internal/app"
	"atlasflow/internal/config"
	"atlasflow/internal/logging"
	"atlasflow/internal/schedulerdaemon"
)

func main() {
	cfg, err := config.Load("atlasflow-scheduler", "8082")
	if err != nil {
		panic(err)
	}

	logger := logging.New(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	scheduler, err := schedulerdaemon.New(cfg.DatabaseURL, cfg.NATSAddr, logger)
	if err != nil {
		logger.Error("failed to create scheduler", "error", err)
		os.Exit(1)
	}
	defer func() {
		_ = scheduler.Close()
	}()
	go func() {
		if err := scheduler.Run(ctx); err != nil {
			logger.Error("scheduler stopped with error", "error", err)
			stop()
		}
	}()

	deps := []app.Dependency{
		{Name: "cockroachdb", Address: cfg.CockroachAddr},
		{Name: "nats", Address: cfg.NATSAddr},
		{Name: "etcd", Address: cfg.EtcdAddr},
	}

	if err := app.Run(ctx, cfg, deps, logger); err != nil {
		logger.Error("scheduler stopped with error", "error", err)
		os.Exit(1)
	}
}
