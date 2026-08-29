package api

import (
	"context"

	"atlasflow/internal/workflow"
)

type Backend interface {
	CreateWorkflow(ctx context.Context, def workflow.Definition) (WorkflowRecord, error)
	ListWorkflows(ctx context.Context, limit, offset int) ([]WorkflowRecord, error)
	GetWorkflow(ctx context.Context, id string) (WorkflowRecord, error)
	StartExecution(ctx context.Context, workflowID string, input map[string]any) (ExecutionRecord, error)
	GetExecution(ctx context.Context, id string) (ExecutionRecord, error)
	ListExecutionTasks(ctx context.Context, executionID string) ([]TaskRecord, error)
	ListExecutionEvents(ctx context.Context, executionID string) ([]EventRecord, error)
	CancelExecution(ctx context.Context, executionID string) (ExecutionRecord, error)
	ListWorkers(ctx context.Context) ([]WorkerRecord, error)
	WorkflowCount(ctx context.Context) (int, error)
	ExecutionCount(ctx context.Context) (int, error)
	WorkerCount(ctx context.Context) (int, error)
	Close() error
}
