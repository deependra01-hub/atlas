package config

import "testing"

func TestLoadUsesDefaults(t *testing.T) {
	t.Setenv("SERVICE_NAME", "")
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("WORKER_CAPACITY", "")

	cfg, err := Load("atlasflow-api", "8080")
	if err != nil {
		t.Fatalf("Load() returned error: %v", err)
	}
	if cfg.ServiceName != "atlasflow-api" {
		t.Fatalf("unexpected service name: %s", cfg.ServiceName)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Fatalf("unexpected http addr: %s", cfg.HTTPAddr)
	}
	if cfg.WorkerCapacity != 4 {
		t.Fatalf("unexpected worker capacity: %d", cfg.WorkerCapacity)
	}
}

