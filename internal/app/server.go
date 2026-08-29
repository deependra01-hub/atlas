package app

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"atlasflow/internal/config"
)

type Dependency struct {
	Name    string `json:"name"`
	Address string `json:"address"`
}

type Route struct {
	Pattern string
	Handler http.HandlerFunc
}

type healthResponse struct {
	Service      string            `json:"service"`
	InstanceID   string            `json:"instance_id"`
	Status       string            `json:"status"`
	Dependencies map[string]string `json:"dependencies,omitempty"`
}

func Run(ctx context.Context, cfg config.Config, deps []Dependency, logger *slog.Logger, routes ...Route) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/health/live", liveHandler(cfg))
	mux.HandleFunc("/health/ready", readyHandler(cfg, deps))
	mux.HandleFunc("/", infoHandler(cfg))
	for _, route := range routes {
		if route.Pattern == "" || route.Handler == nil {
			continue
		}
		mux.HandleFunc(route.Pattern, route.Handler)
	}

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting http service", "service", cfg.ServiceName, "addr", cfg.HTTPAddr)
		errCh <- server.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		logger.Info("shutting down http service", "service", cfg.ServiceName)
		if err := server.Shutdown(shutdownCtx); err != nil {
			return err
		}
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func liveHandler(cfg config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, healthResponse{
			Service:    cfg.ServiceName,
			InstanceID: cfg.InstanceID,
			Status:     "alive",
		})
	}
}

func readyHandler(cfg config.Config, deps []Dependency) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		statuses := make(map[string]string, len(deps))
		allReady := true

		for _, dep := range deps {
			if dep.Address == "" {
				statuses[dep.Name] = "skipped"
				continue
			}
			if err := checkTCP(r.Context(), dep.Address, cfg.ReadinessTimeout); err != nil {
				allReady = false
				statuses[dep.Name] = "unhealthy: " + err.Error()
				continue
			}
			statuses[dep.Name] = "ok"
		}

		code := http.StatusOK
		state := "ready"
		if !allReady {
			code = http.StatusServiceUnavailable
			state = "not_ready"
		}

		writeJSON(w, code, healthResponse{
			Service:      cfg.ServiceName,
			InstanceID:   cfg.InstanceID,
			Status:       state,
			Dependencies: statuses,
		})
	}
}

func infoHandler(cfg config.Config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"service":     cfg.ServiceName,
			"instance_id": cfg.InstanceID,
			"status":      "running",
		})
	}
}

func checkTCP(ctx context.Context, address string, timeout time.Duration) error {
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return err
	}
	return conn.Close()
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	_ = encoder.Encode(payload)
}
