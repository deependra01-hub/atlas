package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ServiceName       string
	InstanceID        string
	HTTPAddr          string
	LogLevel          string
	ShutdownTimeout   time.Duration
	ReadinessTimeout   time.Duration
	DatabaseURL       string
	CockroachAddr     string
	NATSAddr          string
	EtcdAddr          string
	JaegerAddr        string
	WorkflowEngineAddr string
	SchedulerAddr     string
	WorkerID          string
	WorkerCapacity    int
}

func Load(serviceName, defaultPort string) (Config, error) {
	cfg := Config{
		ServiceName:        envString("SERVICE_NAME", serviceName),
		InstanceID:         envString("INSTANCE_ID", serviceName+"-1"),
		HTTPAddr:           envAddr("HTTP_ADDR", defaultPort),
		LogLevel:           envString("LOG_LEVEL", "info"),
		ShutdownTimeout:    envDuration("SHUTDOWN_TIMEOUT", 15*time.Second),
		ReadinessTimeout:   envDuration("READINESS_TIMEOUT", 2*time.Second),
		DatabaseURL:        envString("DATABASE_URL", ""),
		CockroachAddr:      envString("COCKROACH_ADDR", "127.0.0.1:26257"),
		NATSAddr:           envString("NATS_ADDR", "127.0.0.1:4222"),
		EtcdAddr:           envString("ETCD_ADDR", "127.0.0.1:2379"),
		JaegerAddr:         envString("JAEGER_ADDR", "127.0.0.1:4318"),
		WorkflowEngineAddr:  envString("WORKFLOW_ENGINE_ADDR", "127.0.0.1:8081"),
		SchedulerAddr:      envString("SCHEDULER_ADDR", "127.0.0.1:8082"),
		WorkerID:           envString("WORKER_ID", envString("INSTANCE_ID", serviceName+"-1")),
		WorkerCapacity:     envInt("WORKER_CAPACITY", 4),
	}
	if strings.TrimSpace(cfg.ServiceName) == "" {
		return Config{}, errors.New("service name must not be empty")
	}
	if strings.TrimSpace(cfg.HTTPAddr) == "" {
		return Config{}, errors.New("HTTP address must not be empty")
	}
	if cfg.ShutdownTimeout <= 0 {
		return Config{}, fmt.Errorf("shutdown timeout must be positive")
	}
	if cfg.ReadinessTimeout <= 0 {
		return Config{}, fmt.Errorf("readiness timeout must be positive")
	}
	if cfg.WorkerCapacity <= 0 {
		return Config{}, fmt.Errorf("worker capacity must be positive")
	}
	return cfg, nil
}

func envString(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envAddr(key, defaultPort string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	if strings.TrimSpace(defaultPort) == "" {
		return ":8080"
	}
	if strings.HasPrefix(defaultPort, ":") {
		return defaultPort
	}
	return ":" + defaultPort
}

func envDuration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fallback
	}
	return parsed
}

func envInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return value
}
