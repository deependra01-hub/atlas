package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"atlasflow/internal/app"
	"atlasflow/internal/config"
	"atlasflow/internal/logging"
	"atlasflow/internal/workflowengine"
)

func main() {
	cfg, err := config.Load("atlasflow-workflow-engine", "8081")
	if err != nil {
		panic(err)
	}

	logger := logging.New(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reconciler, err := workflowengine.New(cfg.DatabaseURL, logger)
	if err != nil {
		logger.Error("failed to create workflow reconciler", "error", err)
		os.Exit(1)
	}
	defer func() {
		_ = reconciler.Close()
	}()
	go func() {
		if err := reconciler.Run(ctx); err != nil {
			logger.Error("workflow reconciler stopped with error", "error", err)
			stop()
		}
	}()

	deps := []app.Dependency{
		{Name: "cockroachdb", Address: cfg.CockroachAddr},
		{Name: "nats", Address: cfg.NATSAddr},
		{Name: "etcd", Address: cfg.EtcdAddr},
	}

	if err := app.Run(ctx, cfg, deps, logger); err != nil {
		logger.Error("workflow-engine stopped with error", "error", err)
		os.Exit(1)
	}
}
