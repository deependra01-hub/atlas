package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"atlasflow/internal/app"
	"atlasflow/internal/config"
	"atlasflow/internal/workflow"
)

type Service struct {
	cfg   config.Config
	backend Backend
	log   *slog.Logger
}

func NewService(ctx context.Context, cfg config.Config, logger *slog.Logger) (*Service, error) {
	var backend Backend
	if strings.TrimSpace(cfg.DatabaseURL) != "" {
		cockroachBackend, err := NewCockroachBackend(ctx, cfg.DatabaseURL)
		if err != nil {
			return nil, err
		}
		backend = cockroachBackend
	} else {
		backend = NewMemoryBackend()
	}
	return &Service{
		cfg:     cfg,
		backend: backend,
		log:     logger,
	}, nil
}

func (s *Service) Close() error {
	if s == nil || s.backend == nil {
		return nil
	}
	return s.backend.Close()
}

func (s *Service) Routes() []app.Route {
	return []app.Route{
		{Pattern: "/api/v1/workflows", Handler: s.handleWorkflows},
		{Pattern: "/api/v1/workflows/{workflowID}", Handler: s.handleWorkflowByID},
		{Pattern: "/api/v1/workflows/{workflowID}/executions", Handler: s.handleWorkflowExecutions},
		{Pattern: "/api/v1/executions/{executionID}", Handler: s.handleExecutionByID},
		{Pattern: "/api/v1/executions/{executionID}/tasks", Handler: s.handleExecutionTasks},
		{Pattern: "/api/v1/executions/{executionID}/events", Handler: s.handleExecutionEvents},
		{Pattern: "/api/v1/executions/{executionID}/cancel", Handler: s.handleExecutionCancel},
		{Pattern: "/api/v1/workers", Handler: s.handleWorkers},
		{Pattern: "/api/v1/system/health", Handler: s.handleSystemHealth},
	}
}

func (s *Service) handleWorkflows(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.createWorkflow(w, r)
	case http.MethodGet:
		s.listWorkflows(w, r)
	default:
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "unsupported method")
	}
}

func (s *Service) handleWorkflowByID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "unsupported method")
		return
	}
	workflowID := r.PathValue("workflowID")
	record, err := s.backend.GetWorkflow(r.Context(), workflowID)
	if err != nil {
		if errors.Is(err, ErrWorkflowNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "workflow not found")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "workflow_lookup_failed", err.Error())
		return
	}
	if record.ID == "" {
		writeAPIError(w, http.StatusNotFound, "not_found", "workflow not found")
		return
	}
	writeJSON(w, http.StatusOK, workflowRecordResponse(record))
}

func (s *Service) handleWorkflowExecutions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "unsupported method")
		return
	}
	workflowID := r.PathValue("workflowID")
	var req startExecutionRequest
	if err := decodeJSON(w, r, &req); err != nil {
		return
	}

	record, err := s.backend.StartExecution(r.Context(), workflowID, req.Input)
	if err != nil {
		if errors.Is(err, ErrWorkflowNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "workflow not found")
			return
		}
		writeAPIError(w, http.StatusBadRequest, "start_execution_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, executionResponse(record))
}

func (s *Service) handleExecutionByID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "unsupported method")
		return
	}
	executionID := r.PathValue("executionID")
	record, err := s.backend.GetExecution(r.Context(), executionID)
	if err != nil {
		if errors.Is(err, ErrExecutionNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "execution not found")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "execution_lookup_failed", err.Error())
		return
	}
	if record.ID == "" {
		writeAPIError(w, http.StatusNotFound, "not_found", "execution not found")
		return
	}
	writeJSON(w, http.StatusOK, executionResponse(record))
}

func (s *Service) handleExecutionTasks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "unsupported method")
		return
	}
	executionID := r.PathValue("executionID")
	tasks, err := s.backend.ListExecutionTasks(r.Context(), executionID)
	if err != nil {
		if errors.Is(err, ErrExecutionNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "execution not found")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "task_lookup_failed", err.Error())
		return
	}
	if len(tasks) == 0 {
		writeAPIError(w, http.StatusNotFound, "not_found", "execution not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tasks": tasks})
}

func (s *Service) handleExecutionEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "unsupported method")
		return
	}
	executionID := r.PathValue("executionID")
	events, err := s.backend.ListExecutionEvents(r.Context(), executionID)
	if err != nil {
		if errors.Is(err, ErrExecutionNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "execution not found")
			return
		}
		writeAPIError(w, http.StatusInternalServerError, "event_lookup_failed", err.Error())
		return
	}
	if len(events) == 0 {
		writeAPIError(w, http.StatusNotFound, "not_found", "execution not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Service) handleExecutionCancel(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "unsupported method")
		return
	}
	executionID := r.PathValue("executionID")
	record, err := s.backend.CancelExecution(r.Context(), executionID)
	if err != nil {
		if errors.Is(err, ErrExecutionNotFound) {
			writeAPIError(w, http.StatusNotFound, "not_found", "execution not found")
			return
		}
		writeAPIError(w, http.StatusConflict, "cancel_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, executionResponse(record))
}

func (s *Service) handleWorkers(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "unsupported method")
		return
	}
	workers, err := s.backend.ListWorkers(r.Context())
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "worker_list_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": workers})
}

func (s *Service) handleSystemHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "unsupported method")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service":     s.cfg.ServiceName,
		"instance_id": s.cfg.InstanceID,
		"status":      "ok",
		"workflows":   s.countOrZero(r.Context(), s.backend.WorkflowCount),
		"executions":  s.countOrZero(r.Context(), s.backend.ExecutionCount),
		"workers":     s.countOrZero(r.Context(), s.backend.WorkerCount),
	})
}

func (s *Service) createWorkflow(w http.ResponseWriter, r *http.Request) {
	var raw map[string]any
	if err := decodeJSON(w, r, &raw); err != nil {
		return
	}
	data, err := json.Marshal(raw)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "invalid workflow definition body")
		return
	}

	definition, err := workflow.ParseDefinition(data)
	if err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_workflow_definition", err.Error())
		return
	}
	record, err := s.backend.CreateWorkflow(r.Context(), definition)
	if err != nil {
		if errors.Is(err, ErrWorkflowAlreadyExists) {
			writeAPIError(w, http.StatusConflict, "workflow_already_exists", err.Error())
			return
		}
		writeAPIError(w, http.StatusConflict, "workflow_create_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, workflowRecordResponse(record))
}

func (s *Service) listWorkflows(w http.ResponseWriter, r *http.Request) {
	pagination := parsePagination(r)
	workflows, err := s.backend.ListWorkflows(r.Context(), pagination.Limit, pagination.Offset)
	if err != nil {
		writeAPIError(w, http.StatusInternalServerError, "workflow_list_failed", err.Error())
		return
	}
	items := make([]map[string]any, 0, len(workflows))
	for _, record := range workflows {
		items = append(items, workflowRecordResponse(record))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":  items,
		"limit":  pagination.Limit,
		"offset": pagination.Offset,
		"count":  len(items),
	})
}

type pagination struct {
	Limit  int
	Offset int
}

func parsePagination(r *http.Request) pagination {
	limit := 20
	offset := 0
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			if n > 100 {
				n = 100
			}
			limit = n
		}
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("offset")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			offset = n
		}
	}
	return pagination{Limit: limit, Offset: offset}
}

type apiError struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

func writeAPIError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, apiError{Error: code, Message: message})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	const maxBody = 1 << 20
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_json", err.Error())
		return err
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_json", "request body must contain a single JSON object")
			return errors.New("multiple JSON values")
		}
		writeAPIError(w, http.StatusBadRequest, "invalid_json", err.Error())
		return err
	}
	return nil
}

func workflowRecordResponse(record WorkflowRecord) map[string]any {
	return map[string]any{
		"id":          record.ID,
		"name":        record.Definition.Name,
		"version":     record.Definition.Version,
		"description": record.Definition.Description,
		"created_at":  record.CreatedAt,
		"updated_at":  record.UpdatedAt,
		"tasks":       record.Definition.Tasks,
	}
}

func executionResponse(record ExecutionRecord) map[string]any {
	return map[string]any{
		"id":                    record.ID,
		"workflow_definition_id": record.WorkflowDefinitionID,
		"status":                record.Status,
		"input":                 record.Input,
		"output":                record.Output,
		"started_at":            record.StartedAt,
		"completed_at":          record.CompletedAt,
		"created_at":            record.CreatedAt,
	}
}

type startExecutionRequest struct {
	Input map[string]any `json:"input"`
}

func (s *Service) countOrZero(ctx context.Context, fn func(context.Context) (int, error)) int {
	count, err := fn(ctx)
	if err != nil {
		return 0
	}
	return count
}
