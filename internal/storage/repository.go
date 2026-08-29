package storage

import (
	"context"

	"atlasflow/internal/workflow"
)

type Repository interface {
	CreateWorkflowDefinition(ctx context.Context, def workflow.Definition) (WorkflowDefinitionRecord, error)
	ListWorkflowDefinitions(ctx context.Context, limit, offset int) ([]WorkflowDefinitionRecord, error)
	GetWorkflowDefinition(ctx context.Context, id string) (WorkflowDefinitionRecord, error)
	StartWorkflowExecution(ctx context.Context, workflowDefinitionID string, input map[string]any) (WorkflowExecutionRecord, []TaskExecutionRecord, []WorkflowEventRecord, error)
	GetWorkflowExecution(ctx context.Context, id string) (WorkflowExecutionRecord, error)
	ListExecutionTasks(ctx context.Context, executionID string) ([]TaskExecutionRecord, error)
	ListExecutionEvents(ctx context.Context, executionID string) ([]WorkflowEventRecord, error)
	CancelWorkflowExecution(ctx context.Context, executionID string) (WorkflowExecutionRecord, []TaskExecutionRecord, []WorkflowEventRecord, error)
}

