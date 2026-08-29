package api

import (
	"context"

	"atlasflow/internal/workflow"
)

type MemoryBackend struct {
	*Store
}

func NewMemoryBackend() *MemoryBackend {
	return &MemoryBackend{Store: NewStore()}
}

func (b *MemoryBackend) CreateWorkflow(_ context.Context, def workflow.Definition) (WorkflowRecord, error) {
	return b.Store.CreateWorkflow(def)
}

func (b *MemoryBackend) ListWorkflows(_ context.Context, limit, offset int) ([]WorkflowRecord, error) {
	return b.Store.ListWorkflows(limit, offset), nil
}

func (b *MemoryBackend) GetWorkflow(_ context.Context, id string) (WorkflowRecord, error) {
	record, ok := b.Store.GetWorkflow(id)
	if !ok {
		return WorkflowRecord{}, ErrWorkflowNotFound
	}
	return record, nil
}

func (b *MemoryBackend) StartExecution(_ context.Context, workflowID string, input map[string]any) (ExecutionRecord, error) {
	return b.Store.StartExecution(workflowID, input)
}

func (b *MemoryBackend) GetExecution(_ context.Context, id string) (ExecutionRecord, error) {
	record, ok := b.Store.GetExecution(id)
	if !ok {
		return ExecutionRecord{}, ErrExecutionNotFound
	}
	return record, nil
}

func (b *MemoryBackend) ListExecutionTasks(_ context.Context, executionID string) ([]TaskRecord, error) {
	tasks, ok := b.Store.ListExecutionTasks(executionID)
	if !ok {
		return nil, ErrExecutionNotFound
	}
	return tasks, nil
}

func (b *MemoryBackend) ListExecutionEvents(_ context.Context, executionID string) ([]EventRecord, error) {
	events, ok := b.Store.ListExecutionEvents(executionID)
	if !ok {
		return nil, ErrExecutionNotFound
	}
	return events, nil
}

func (b *MemoryBackend) CancelExecution(_ context.Context, executionID string) (ExecutionRecord, error) {
	return b.Store.CancelExecution(executionID)
}

func (b *MemoryBackend) ListWorkers(_ context.Context) ([]WorkerRecord, error) {
	return b.Store.ListWorkers(), nil
}

func (b *MemoryBackend) WorkflowCount(_ context.Context) (int, error) {
	return b.Store.WorkflowCount(), nil
}

func (b *MemoryBackend) ExecutionCount(_ context.Context) (int, error) {
	return b.Store.ExecutionCount(), nil
}

func (b *MemoryBackend) WorkerCount(_ context.Context) (int, error) {
	return b.Store.WorkerCount(), nil
}

func (b *MemoryBackend) Close() error { return nil }
