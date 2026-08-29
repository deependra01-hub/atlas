package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"atlasflow/internal/domain"
	"atlasflow/internal/storage"
	"atlasflow/internal/storage/cockroach"
	"atlasflow/internal/workflow"
)

type CockroachBackend struct {
	db   *sql.DB
	repo *cockroach.Repository
}

func NewCockroachBackend(ctx context.Context, databaseURL string) (*CockroachBackend, error) {
	if databaseURL == "" {
		return nil, errors.New("database url must not be empty")
	}
	if _, err := url.Parse(databaseURL); err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(30 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return &CockroachBackend{db: db, repo: cockroach.New(db)}, nil
}

func (b *CockroachBackend) Close() error {
	if b == nil || b.db == nil {
		return nil
	}
	return b.db.Close()
}

func (b *CockroachBackend) CreateWorkflow(ctx context.Context, def workflow.Definition) (WorkflowRecord, error) {
	record, err := b.repo.CreateWorkflowDefinition(ctx, def)
	if err != nil {
		return WorkflowRecord{}, err
	}
	return toWorkflowRecord(record), nil
}

func (b *CockroachBackend) ListWorkflows(ctx context.Context, limit, offset int) ([]WorkflowRecord, error) {
	records, err := b.repo.ListWorkflowDefinitions(ctx, limit, offset)
	if err != nil {
		return nil, err
	}
	out := make([]WorkflowRecord, 0, len(records))
	for _, record := range records {
		out = append(out, toWorkflowRecord(record))
	}
	return out, nil
}

func (b *CockroachBackend) GetWorkflow(ctx context.Context, id string) (WorkflowRecord, error) {
	record, err := b.repo.GetWorkflowDefinition(ctx, id)
	if err != nil {
		if errors.Is(err, cockroach.ErrWorkflowDefinitionNotFound) {
			return WorkflowRecord{}, ErrWorkflowNotFound
		}
		return WorkflowRecord{}, err
	}
	return toWorkflowRecord(record), nil
}

func (b *CockroachBackend) StartExecution(ctx context.Context, workflowID string, input map[string]any) (ExecutionRecord, error) {
	record, _, _, err := b.repo.StartWorkflowExecution(ctx, workflowID, input)
	if err != nil {
		if errors.Is(err, cockroach.ErrWorkflowDefinitionNotFound) {
			return ExecutionRecord{}, ErrWorkflowNotFound
		}
		return ExecutionRecord{}, err
	}
	return toExecutionRecord(record), nil
}

func (b *CockroachBackend) GetExecution(ctx context.Context, id string) (ExecutionRecord, error) {
	record, err := b.repo.GetWorkflowExecution(ctx, id)
	if err != nil {
		if errors.Is(err, cockroach.ErrWorkflowExecutionNotFound) {
			return ExecutionRecord{}, ErrExecutionNotFound
		}
		return ExecutionRecord{}, err
	}
	return toExecutionRecord(record), nil
}

func (b *CockroachBackend) ListExecutionTasks(ctx context.Context, executionID string) ([]TaskRecord, error) {
	records, err := b.repo.ListExecutionTasks(ctx, executionID)
	if err != nil {
		return nil, err
	}
	out := make([]TaskRecord, 0, len(records))
	for _, record := range records {
		out = append(out, toTaskRecord(record))
	}
	return out, nil
}

func (b *CockroachBackend) ListExecutionEvents(ctx context.Context, executionID string) ([]EventRecord, error) {
	records, err := b.repo.ListExecutionEvents(ctx, executionID)
	if err != nil {
		return nil, err
	}
	out := make([]EventRecord, 0, len(records))
	for _, record := range records {
		out = append(out, toEventRecord(record))
	}
	return out, nil
}

func (b *CockroachBackend) CancelExecution(ctx context.Context, executionID string) (ExecutionRecord, error) {
	record, _, _, err := b.repo.CancelWorkflowExecution(ctx, executionID)
	if err != nil {
		if errors.Is(err, cockroach.ErrWorkflowExecutionNotFound) {
			return ExecutionRecord{}, ErrExecutionNotFound
		}
		return ExecutionRecord{}, err
	}
	return toExecutionRecord(record), nil
}

func (b *CockroachBackend) ListWorkers(ctx context.Context) ([]WorkerRecord, error) {
	rows, err := b.db.QueryContext(
		ctx,
		`SELECT id, hostname, status, capacity, active_tasks, registered_at, last_heartbeat
		 FROM workers
		 ORDER BY registered_at ASC, id ASC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []WorkerRecord
	for rows.Next() {
		var record WorkerRecord
		if err := rows.Scan(&record.ID, &record.Hostname, &record.Status, &record.Capacity, &record.ActiveTasks, &record.RegisteredAt, &record.LastHeartbeat); err != nil {
			return nil, err
		}
		out = append(out, record)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (b *CockroachBackend) WorkflowCount(ctx context.Context) (int, error) {
	var count int
	if err := b.db.QueryRowContext(ctx, `SELECT count(*) FROM workflow_definitions`).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func (b *CockroachBackend) ExecutionCount(ctx context.Context) (int, error) {
	var count int
	if err := b.db.QueryRowContext(ctx, `SELECT count(*) FROM workflow_executions`).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func (b *CockroachBackend) WorkerCount(ctx context.Context) (int, error) {
	var count int
	if err := b.db.QueryRowContext(ctx, `SELECT count(*) FROM workers`).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func toWorkflowRecord(record storage.WorkflowDefinitionRecord) WorkflowRecord {
	graph, _ := workflow.NewGraph(record.Definition)
	return WorkflowRecord{
		ID:         record.ID,
		Definition: record.Definition,
		Graph:      graph,
		CreatedAt:  record.CreatedAt,
		UpdatedAt:  record.UpdatedAt,
	}
}

func toExecutionRecord(record storage.WorkflowExecutionRecord) ExecutionRecord {
	out := ExecutionRecord{
		ID:                  record.ID,
		WorkflowDefinitionID: record.WorkflowDefinitionID,
		Status:              record.Status,
		Input:               cloneMap(record.Input),
		Output:              cloneMap(record.Output),
		CreatedAt:           record.CreatedAt,
		Tasks:               make(map[string]*TaskRecord),
		Events:              make([]EventRecord, 0),
	}
	if record.StartedAt != nil {
		started := *record.StartedAt
		out.StartedAt = &started
	}
	if record.CompletedAt != nil {
		completed := *record.CompletedAt
		out.CompletedAt = &completed
	}
	return out
}

func toTaskRecord(record storage.TaskExecutionRecord) TaskRecord {
	out := TaskRecord{
		ID:                  record.ID,
		WorkflowExecutionID:  record.WorkflowExecutionID,
		NodeID:              record.NodeID,
		WorkerID:            record.WorkerID,
		Attempt:             record.Attempt,
		Status:              record.Status,
		Input:               cloneMap(record.Input),
		Output:              cloneMap(record.Output),
		Error:               record.Error,
		CreatedAt:           record.CreatedAt,
	}
	if record.StartedAt != nil {
		started := *record.StartedAt
		out.StartedAt = &started
	}
	if record.CompletedAt != nil {
		completed := *record.CompletedAt
		out.CompletedAt = &completed
	}
	if record.HeartbeatAt != nil {
		heartbeat := *record.HeartbeatAt
		out.HeartbeatAt = &heartbeat
	}
	return out
}

func toEventRecord(record storage.WorkflowEventRecord) EventRecord {
	out := EventRecord{
		ID:                 record.ID,
		WorkflowExecutionID: record.WorkflowExecutionID,
		TaskExecutionID:     record.TaskExecutionID,
		EventType:          record.EventType,
		Metadata:           cloneMap(record.Metadata),
		CreatedAt:          record.CreatedAt,
	}
	return out
}
