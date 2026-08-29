package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"atlasflow/internal/api"
	"atlasflow/internal/app"
	"atlasflow/internal/config"
	"atlasflow/internal/logging"
)

func main() {
	cfg, err := config.Load("atlasflow-api", "8080")
	if err != nil {
		panic(err)
	}

	logger := logging.New(cfg.LogLevel)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	service, err := api.NewService(ctx, cfg, logger)
	if err != nil {
		logger.Error("failed to create api service", "error", err)
		os.Exit(1)
	}
	defer func() {
		_ = service.Close()
	}()

	deps := []app.Dependency{
		{Name: "cockroachdb", Address: cfg.CockroachAddr},
		{Name: "nats", Address: cfg.NATSAddr},
		{Name: "etcd", Address: cfg.EtcdAddr},
		{Name: "workflow-engine", Address: cfg.WorkflowEngineAddr},
	}

	if err := app.Run(ctx, cfg, deps, logger, service.Routes()...); err != nil {
		logger.Error("api stopped with error", "error", err)
		os.Exit(1)
	}
}
