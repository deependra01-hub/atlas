package workflow

import (
	"reflect"
	"testing"

	"atlasflow/internal/domain"
)

func TestGraphPropagationUnlocksParallelTasks(t *testing.T) {
	def := Definition{
		Name:    "parallel",
		Version: 1,
		Tasks: []TaskDefinition{
			{ID: "A", Type: "root"},
			{ID: "B", Type: "branch", DependsOn: []string{"A"}},
			{ID: "C", Type: "branch", DependsOn: []string{"A"}},
			{ID: "D", Type: "join", DependsOn: []string{"B", "C"}},
		},
	}

	graph, err := NewGraph(def)
	if err != nil {
		t.Fatalf("NewGraph() returned error: %v", err)
	}

	if got := graph.ReadyTaskIDs(); !reflect.DeepEqual(got, []string{"A"}) {
		t.Fatalf("unexpected initial ready nodes: %#v", got)
	}

	if _, err := graph.UpdateTaskStatus("A", domain.TaskStatusRunning); err != nil {
		t.Fatalf("A running transition failed: %v", err)
	}
	ready, err := graph.UpdateTaskStatus("A", domain.TaskStatusSucceeded)
	if err != nil {
		t.Fatalf("A success transition failed: %v", err)
	}
	if !reflect.DeepEqual(ready, []string{"B", "C"}) {
		t.Fatalf("unexpected ready nodes after A succeeds: %#v", ready)
	}

	if _, err := graph.UpdateTaskStatus("B", domain.TaskStatusRunning); err != nil {
		t.Fatalf("B running transition failed: %v", err)
	}
	ready, err = graph.UpdateTaskStatus("B", domain.TaskStatusSucceeded)
	if err != nil {
		t.Fatalf("B success transition failed: %v", err)
	}
	if len(ready) != 0 {
		t.Fatalf("D should not be ready yet: %#v", ready)
	}

	if _, err := graph.UpdateTaskStatus("C", domain.TaskStatusRunning); err != nil {
		t.Fatalf("C running transition failed: %v", err)
	}
	ready, err = graph.UpdateTaskStatus("C", domain.TaskStatusSucceeded)
	if err != nil {
		t.Fatalf("C success transition failed: %v", err)
	}
	if !reflect.DeepEqual(ready, []string{"D"}) {
		t.Fatalf("unexpected ready nodes after C succeeds: %#v", ready)
	}

	if status, ok := graph.TaskStatus("D"); !ok || status != domain.TaskStatusReady {
		t.Fatalf("expected D to be ready, got %q, ok=%v", status, ok)
	}
}

func TestGraphRejectsInvalidTransitions(t *testing.T) {
	def := Definition{
		Name:    "linear",
		Version: 1,
		Tasks: []TaskDefinition{
			{ID: "A", Type: "root"},
		},
	}

	graph, err := NewGraph(def)
	if err != nil {
		t.Fatalf("NewGraph() returned error: %v", err)
	}

	if _, err := graph.UpdateTaskStatus("A", domain.TaskStatusSucceeded); err == nil {
		t.Fatal("expected invalid transition error")
	}
}

