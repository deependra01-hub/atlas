package domain

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"time"
)

type WorkflowStatus string

const (
	WorkflowStatusPending   WorkflowStatus = "PENDING"
	WorkflowStatusRunning   WorkflowStatus = "RUNNING"
	WorkflowStatusCompleted WorkflowStatus = "COMPLETED"
	WorkflowStatusFailed    WorkflowStatus = "FAILED"
	WorkflowStatusCancelled WorkflowStatus = "CANCELLED"
	WorkflowStatusPaused    WorkflowStatus = "PAUSED"
)

type TaskStatus string

const (
	TaskStatusPending     TaskStatus = "PENDING"
	TaskStatusReady       TaskStatus = "READY"
	TaskStatusQueued      TaskStatus = "QUEUED"
	TaskStatusAssigned    TaskStatus = "ASSIGNED"
	TaskStatusRunning     TaskStatus = "RUNNING"
	TaskStatusSucceeded   TaskStatus = "SUCCEEDED"
	TaskStatusFailed      TaskStatus = "FAILED"
	TaskStatusRetryWaiting TaskStatus = "RETRY_WAITING"
	TaskStatusCancelled   TaskStatus = "CANCELLED"
	TaskStatusTimedOut    TaskStatus = "TIMED_OUT"
)

type TaskPriority string

const (
	TaskPriorityHigh   TaskPriority = "HIGH"
	TaskPriorityNormal TaskPriority = "NORMAL"
	TaskPriorityLow    TaskPriority = "LOW"
)

type RetryStrategy string

const (
	RetryStrategyFixed      RetryStrategy = "fixed"
	RetryStrategyExponential RetryStrategy = "exponential"
)

type RetryPolicy struct {
	MaxAttempts         int           `json:"max_attempts"`
	Strategy            RetryStrategy  `json:"strategy"`
	InitialDelaySeconds  int           `json:"initial_delay_seconds"`
	MaxDelaySeconds      int           `json:"max_delay_seconds"`
	Jitter              bool          `json:"jitter"`
}

type WorkflowDefinition struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Version     int       `json:"version"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type WorkflowNode struct {
	ID          string       `json:"id"`
	WorkflowID  string       `json:"workflow_id"`
	TaskType    string       `json:"task_type"`
	Dependencies []string    `json:"dependencies"`
	Timeout     time.Duration `json:"timeout"`
	RetryPolicy RetryPolicy  `json:"retry_policy"`
	Priority    TaskPriority `json:"priority"`
}

type WorkflowExecution struct {
	ID                   string         `json:"id"`
	WorkflowDefinitionID  string         `json:"workflow_definition_id"`
	Status               WorkflowStatus `json:"status"`
	Input                map[string]any `json:"input"`
	Output               map[string]any `json:"output"`
	StartedAt            *time.Time     `json:"started_at"`
	CompletedAt          *time.Time     `json:"completed_at"`
	CreatedAt            time.Time      `json:"created_at"`
}

type TaskExecution struct {
	ID                  string         `json:"id"`
	WorkflowExecutionID  string         `json:"workflow_execution_id"`
	NodeID              string         `json:"node_id"`
	WorkerID            string         `json:"worker_id"`
	Attempt             int            `json:"attempt"`
	Status              TaskStatus     `json:"status"`
	Input               map[string]any `json:"input"`
	Output              map[string]any `json:"output"`
	Error               string         `json:"error"`
	StartedAt           *time.Time     `json:"started_at"`
	CompletedAt         *time.Time     `json:"completed_at"`
	HeartbeatAt         *time.Time     `json:"heartbeat_at"`
}

type Worker struct {
	ID            string    `json:"id"`
	Hostname      string    `json:"hostname"`
	Status        string    `json:"status"`
	Capacity      int       `json:"capacity"`
	ActiveTasks   int       `json:"active_tasks"`
	RegisteredAt  time.Time `json:"registered_at"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
}

var workflowTransitions = map[WorkflowStatus]map[WorkflowStatus]struct{}{
	WorkflowStatusPending: {
		WorkflowStatusRunning:   {},
		WorkflowStatusCancelled: {},
	},
	WorkflowStatusRunning: {
		WorkflowStatusCompleted: {},
		WorkflowStatusFailed:    {},
		WorkflowStatusCancelled: {},
		WorkflowStatusPaused:    {},
	},
	WorkflowStatusPaused: {
		WorkflowStatusRunning:   {},
		WorkflowStatusCancelled: {},
	},
	WorkflowStatusFailed: {
		WorkflowStatusCancelled: {},
	},
}

var taskTransitions = map[TaskStatus]map[TaskStatus]struct{}{
	TaskStatusPending: {
		TaskStatusReady:     {},
		TaskStatusCancelled: {},
	},
	TaskStatusReady: {
		TaskStatusQueued:    {},
		TaskStatusCancelled: {},
	},
	TaskStatusQueued: {
		TaskStatusAssigned:  {},
		TaskStatusCancelled: {},
	},
	TaskStatusAssigned: {
		TaskStatusRunning:   {},
		TaskStatusCancelled: {},
	},
	TaskStatusRunning: {
		TaskStatusSucceeded:   {},
		TaskStatusFailed:      {},
		TaskStatusTimedOut:    {},
		TaskStatusCancelled:   {},
	},
	TaskStatusFailed: {
		TaskStatusRetryWaiting: {},
		TaskStatusCancelled:    {},
	},
	TaskStatusRetryWaiting: {
		TaskStatusReady:     {},
		TaskStatusCancelled: {},
	},
	TaskStatusTimedOut: {
		TaskStatusRetryWaiting: {},
		TaskStatusCancelled:    {},
	},
}

func CanTransitionWorkflow(from, to WorkflowStatus) bool {
	if from == to {
		return true
	}
	next, ok := workflowTransitions[from]
	if !ok {
		return false
	}
	_, ok = next[to]
	return ok
}

func CanTransitionTask(from, to TaskStatus) bool {
	if from == to {
		return true
	}
	next, ok := taskTransitions[from]
	if !ok {
		return false
	}
	_, ok = next[to]
	return ok
}

func ValidateRetryPolicy(policy RetryPolicy) error {
	if policy.MaxAttempts <= 0 {
		return errors.New("max_attempts must be positive")
	}
	switch policy.Strategy {
	case RetryStrategyFixed, RetryStrategyExponential:
	default:
		return fmt.Errorf("unsupported retry strategy %q", policy.Strategy)
	}
	if policy.InitialDelaySeconds < 0 || policy.MaxDelaySeconds < 0 {
		return errors.New("retry delays must not be negative")
	}
	if policy.MaxDelaySeconds > 0 && policy.InitialDelaySeconds > policy.MaxDelaySeconds {
		return errors.New("initial delay must not exceed max delay")
	}
	return nil
}

func NextRetryDelay(policy RetryPolicy, attempt int) time.Duration {
	if attempt <= 0 {
		attempt = 1
	}
	delaySeconds := policy.InitialDelaySeconds
	if delaySeconds <= 0 {
		delaySeconds = 1
	}
	switch policy.Strategy {
	case RetryStrategyExponential:
		scale := math.Pow(2, float64(attempt-1))
		delaySeconds = int(float64(delaySeconds) * scale)
	}
	if policy.MaxDelaySeconds > 0 && delaySeconds > policy.MaxDelaySeconds {
		delaySeconds = policy.MaxDelaySeconds
	}
	if policy.Jitter && delaySeconds > 1 {
		seed := rand.New(rand.NewSource(time.Now().UnixNano()))
		min := delaySeconds / 2
		if min < 1 {
			min = 1
		}
		delaySeconds = min + seed.Intn(delaySeconds-min+1)
	}
	return time.Duration(delaySeconds) * time.Second
}
