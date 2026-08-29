package domain

import (
	"testing"
	"time"
)

func TestCanTransitionWorkflow(t *testing.T) {
	if !CanTransitionWorkflow(WorkflowStatusPending, WorkflowStatusRunning) {
		t.Fatal("expected pending -> running to be valid")
	}
	if CanTransitionWorkflow(WorkflowStatusCompleted, WorkflowStatusRunning) {
		t.Fatal("expected completed -> running to be invalid")
	}
}

func TestCanTransitionTask(t *testing.T) {
	if !CanTransitionTask(TaskStatusRunning, TaskStatusSucceeded) {
		t.Fatal("expected running -> succeeded to be valid")
	}
	if CanTransitionTask(TaskStatusSucceeded, TaskStatusRunning) {
		t.Fatal("expected succeeded -> running to be invalid")
	}
}

func TestNextRetryDelay(t *testing.T) {
	fixed := RetryPolicy{
		Strategy:             RetryStrategyFixed,
		InitialDelaySeconds:   3,
		MaxDelaySeconds:       10,
	}
	if got := NextRetryDelay(fixed, 1); got != 3*time.Second {
		t.Fatalf("expected fixed retry delay to be 3s, got %s", got)
	}

	exponential := RetryPolicy{
		Strategy:             RetryStrategyExponential,
		InitialDelaySeconds:   2,
		MaxDelaySeconds:       5,
	}
	if got := NextRetryDelay(exponential, 3); got != 5*time.Second {
		t.Fatalf("expected exponential retry delay to cap at 5s, got %s", got)
	}
}
