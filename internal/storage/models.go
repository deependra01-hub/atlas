package storage

import (
	"time"

	"atlasflow/internal/domain"
	"atlasflow/internal/workflow"
)

type WorkflowDefinitionRecord struct {
	ID          string
	Definition  workflow.Definition
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type WorkflowNodeRecord struct {
	ID             string
	WorkflowID     string
	Position       int
	Task           workflow.TaskDefinition
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

type WorkflowExecutionRecord struct {
	ID                  string
	WorkflowDefinitionID string
	Status              domain.WorkflowStatus
	Input               map[string]any
	Output              map[string]any
	StartedAt           *time.Time
	CompletedAt         *time.Time
	CreatedAt           time.Time
}

type TaskExecutionRecord struct {
	ID                  string
	WorkflowExecutionID  string
	NodeID              string
	WorkerID            string
	Attempt             int
	Status              domain.TaskStatus
	Input               map[string]any
	Output              map[string]any
	Error               string
	StartedAt           *time.Time
	CompletedAt         *time.Time
	HeartbeatAt         *time.Time
	CreatedAt           time.Time
}

type WorkflowEventRecord struct {
	ID                  string
	WorkflowExecutionID  string
	TaskExecutionID      string
	EventType           string
	Metadata            map[string]any
	CreatedAt           time.Time
}

type DeadLetterRecord struct {
	ID                  string
	TaskExecutionID     string
	WorkflowExecutionID string
	Payload             map[string]any
	Attempts            int
	FinalError          string
	FirstAttemptAt      *time.Time
	LastAttemptAt       *time.Time
	CreatedAt           time.Time
}
