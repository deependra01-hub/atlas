package workflow

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"atlasflow/internal/domain"
)

type Graph struct {
	mu         sync.RWMutex
	definition Definition
	nodes      map[string]*graphNode
}

type graphNode struct {
	task        TaskDefinition
	status      domain.TaskStatus
	remaining   int
	dependents  []string
}

// NewGraph builds a validated DAG from a workflow definition.
func NewGraph(def Definition) (*Graph, error) {
	if err := validateDefinition(&def); err != nil {
		return nil, err
	}

	nodes := make(map[string]*graphNode, len(def.Tasks))
	for i := range def.Tasks {
		task := def.Tasks[i]
		nodes[task.ID] = &graphNode{
			task:      task,
			status:    domain.TaskStatusPending,
			remaining: len(task.DependsOn),
		}
	}
	for i := range def.Tasks {
		task := def.Tasks[i]
		for _, dep := range task.DependsOn {
			nodes[dep].dependents = append(nodes[dep].dependents, task.ID)
		}
	}
	for _, node := range nodes {
		if node.remaining == 0 {
			node.status = domain.TaskStatusReady
		}
		sort.Strings(node.dependents)
	}

	return &Graph{
		definition: normalizeDefinition(def),
		nodes:      nodes,
	}, nil
}

// ReadyTaskIDs returns the currently runnable tasks in deterministic order.
func (g *Graph) ReadyTaskIDs() []string {
	g.mu.RLock()
	defer g.mu.RUnlock()

	ids := make([]string, 0)
	for id, node := range g.nodes {
		if node.status == domain.TaskStatusReady {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

// TopologicalOrder returns a deterministic valid order for the DAG.
func (g *Graph) TopologicalOrder() ([]string, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return topologicalOrder(g.definition.Tasks)
}

// TaskStatus returns the current status for a task, if it exists.
func (g *Graph) TaskStatus(taskID string) (domain.TaskStatus, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()

	node, ok := g.nodes[taskID]
	if !ok {
		return "", false
	}
	return node.status, true
}

// MarkTaskStatus updates the task state and propagates completion when a node succeeds.
func (g *Graph) MarkTaskStatus(taskID string, next domain.TaskStatus) ([]string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	node, ok := g.nodes[taskID]
	if !ok {
		return nil, fmt.Errorf("unknown task %q", taskID)
	}
	if node.status == next {
		if next == domain.TaskStatusSucceeded {
			return nil, nil
		}
		return nil, nil
	}
	if !domain.CanTransitionTask(node.status, next) {
		return nil, fmt.Errorf("invalid task transition %s -> %s for %q", node.status, next, taskID)
	}

	node.status = next
	if next != domain.TaskStatusSucceeded {
		return nil, nil
	}

	var newlyReady []string
	for _, dependentID := range node.dependents {
		dependent := g.nodes[dependentID]
		if dependent.remaining > 0 {
			dependent.remaining--
		}
		if dependent.remaining == 0 && dependent.status == domain.TaskStatusPending {
			dependent.status = domain.TaskStatusReady
			newlyReady = append(newlyReady, dependentID)
		}
	}
	sort.Strings(newlyReady)
	return newlyReady, nil
}

// UpdateTaskStatus is a convenience wrapper for state transitions.
func (g *Graph) UpdateTaskStatus(taskID string, next domain.TaskStatus) ([]string, error) {
	return g.MarkTaskStatus(taskID, next)
}

func topologicalOrder(tasks []TaskDefinition) ([]string, error) {
	if len(tasks) == 0 {
		return nil, errors.New("workflow definition must contain at least one task")
	}

	indegree := make(map[string]int, len(tasks))
	dependents := make(map[string][]string, len(tasks))
	for _, task := range tasks {
		indegree[task.ID] = 0
	}
	for _, task := range tasks {
		for _, dep := range task.DependsOn {
			indegree[task.ID]++
			dependents[dep] = append(dependents[dep], task.ID)
		}
	}

	ready := make([]string, 0, len(tasks))
	for id, degree := range indegree {
		if degree == 0 {
			ready = append(ready, id)
		}
	}
	sort.Strings(ready)

	order := make([]string, 0, len(tasks))
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		order = append(order, id)

		for _, dependentID := range dependents[id] {
			indegree[dependentID]--
			if indegree[dependentID] == 0 {
				ready = append(ready, dependentID)
			}
		}
		sort.Strings(ready)
	}

	if len(order) != len(tasks) {
		return nil, errors.New("workflow definition contains a cycle")
	}
	return order, nil
}

