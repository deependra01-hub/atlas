package api

import (
	"testing"

	"atlasflow/internal/domain"
	"atlasflow/internal/workflow"
)

func TestStoreCreatesAndListsWorkflows(t *testing.T) {
	store := NewStore()
	def := mustParseDefinition(t, `{
		"name": "sequential",
		"version": 1,
		"tasks": [
			{"id": "a", "type": "noop"},
			{"id": "b", "type": "noop", "depends_on": ["a"]}
		]
	}`)

	record, err := store.CreateWorkflow(def)
	if err != nil {
		t.Fatalf("CreateWorkflow() returned error: %v", err)
	}
	if record.ID == "" {
		t.Fatal("expected workflow id to be assigned")
	}

	workflows := store.ListWorkflows(10, 0)
	if len(workflows) != 1 {
		t.Fatalf("unexpected workflow count: %d", len(workflows))
	}
	if workflows[0].Definition.Name != "sequential" {
		t.Fatalf("unexpected workflow name: %s", workflows[0].Definition.Name)
	}
}

func TestStoreStartsAndCancelsExecution(t *testing.T) {
	store := NewStore()
	def := mustParseDefinition(t, `{
		"name": "parallel",
		"version": 1,
		"tasks": [
			{"id": "a", "type": "noop"},
			{"id": "b", "type": "noop", "depends_on": ["a"]},
			{"id": "c", "type": "noop", "depends_on": ["a"]}
		]
	}`)

	record, err := store.CreateWorkflow(def)
	if err != nil {
		t.Fatalf("CreateWorkflow() returned error: %v", err)
	}

	exec, err := store.StartExecution(record.ID, map[string]any{"hello": "world"})
	if err != nil {
		t.Fatalf("StartExecution() returned error: %v", err)
	}
	if exec.Status != domain.WorkflowStatusRunning {
		t.Fatalf("unexpected workflow status: %s", exec.Status)
	}
	if len(exec.Tasks) != 3 {
		t.Fatalf("unexpected task count: %d", len(exec.Tasks))
	}

	tasks, ok := store.ListExecutionTasks(exec.ID)
	if !ok {
		t.Fatal("expected execution tasks to exist")
	}
	if len(tasks) != 3 {
		t.Fatalf("unexpected task list size: %d", len(tasks))
	}

	events, ok := store.ListExecutionEvents(exec.ID)
	if !ok {
		t.Fatal("expected execution events to exist")
	}
	if len(events) != 2 {
		t.Fatalf("expected workflow started and root task ready events, got %d", len(events))
	}

	cancelled, err := store.CancelExecution(exec.ID)
	if err != nil {
		t.Fatalf("CancelExecution() returned error: %v", err)
	}
	if cancelled.Status != domain.WorkflowStatusCancelled {
		t.Fatalf("unexpected cancelled status: %s", cancelled.Status)
	}
	cancelledTasks, ok := store.ListExecutionTasks(exec.ID)
	if !ok {
		t.Fatal("expected execution tasks to exist after cancellation")
	}
	if cancelledTasks[0].Status != domain.TaskStatusCancelled && cancelledTasks[0].Status != domain.TaskStatusSucceeded {
		t.Fatalf("unexpected task status after cancellation: %s", cancelledTasks[0].Status)
	}
}

func mustParseDefinition(t *testing.T, input string) workflow.Definition {
	t.Helper()
	def, err := workflow.ParseDefinition([]byte(input))
	if err != nil {
		t.Fatalf("ParseDefinition() returned error: %v", err)
	}
	return def
}

