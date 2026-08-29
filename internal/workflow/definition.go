package workflow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"atlasflow/internal/domain"
)

// Definition is the persisted workflow definition envelope.
type Definition struct {
	Name        string         `json:"name"`
	Version     int            `json:"version"`
	Description string         `json:"description,omitempty"`
	Tasks       []TaskDefinition `json:"tasks"`
}

// TaskDefinition describes a single DAG node in a workflow.
type TaskDefinition struct {
	ID             string              `json:"id"`
	Type           string              `json:"type"`
	DependsOn      []string            `json:"depends_on,omitempty"`
	TimeoutSeconds int                 `json:"timeout_seconds,omitempty"`
	RetryPolicy    domain.RetryPolicy  `json:"retry_policy,omitempty"`
	Priority       domain.TaskPriority `json:"priority,omitempty"`
}

// ParseDefinition parses and validates a workflow definition from JSON.
func ParseDefinition(data []byte) (Definition, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	var def Definition
	if err := dec.Decode(&def); err != nil {
		return Definition{}, fmt.Errorf("decode workflow definition: %w", err)
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return Definition{}, errors.New("workflow definition contains trailing data")
		}
		return Definition{}, fmt.Errorf("decode workflow definition: %w", err)
	}
	if err := validateDefinition(&def); err != nil {
		return Definition{}, err
	}
	return normalizeDefinition(def), nil
}

func validateDefinition(def *Definition) error {
	if def == nil {
		return errors.New("workflow definition must not be nil")
	}
	def.Name = strings.TrimSpace(def.Name)
	if def.Name == "" {
		return errors.New("workflow definition name must not be empty")
	}
	if def.Version <= 0 {
		return errors.New("workflow definition version must be positive")
	}
	if len(def.Tasks) == 0 {
		return errors.New("workflow definition must contain at least one task")
	}

	taskIndex := make(map[string]int, len(def.Tasks))
	for i := range def.Tasks {
		task := &def.Tasks[i]
		task.ID = strings.TrimSpace(task.ID)
		task.Type = strings.TrimSpace(task.Type)
		if task.ID == "" {
			return fmt.Errorf("task at index %d has an empty id", i)
		}
		if task.Type == "" {
			return fmt.Errorf("task %q has an empty type", task.ID)
		}
		if _, exists := taskIndex[task.ID]; exists {
			return fmt.Errorf("duplicate task id %q", task.ID)
		}
		taskIndex[task.ID] = i

		normalizedDeps, err := normalizeDependencyList(task.ID, task.DependsOn)
		if err != nil {
			return err
		}
		task.DependsOn = normalizedDeps

		if task.TimeoutSeconds < 0 {
			return fmt.Errorf("task %q has invalid timeout_seconds", task.ID)
		}
		if err := validateTaskRetryPolicy(task); err != nil {
			return fmt.Errorf("task %q retry policy: %w", task.ID, err)
		}
	}

	for _, task := range def.Tasks {
		for _, dep := range task.DependsOn {
			if _, ok := taskIndex[dep]; !ok {
				return fmt.Errorf("task %q depends on unknown task %q", task.ID, dep)
			}
		}
	}

	if _, err := topologicalOrder(def.Tasks); err != nil {
		return err
	}
	return nil
}

func validateTaskRetryPolicy(task *TaskDefinition) error {
	p := task.RetryPolicy
	if p == (domain.RetryPolicy{}) {
		return nil
	}
	return domain.ValidateRetryPolicy(p)
}

func normalizeDefinition(def Definition) Definition {
	def.Name = strings.TrimSpace(def.Name)
	def.Description = strings.TrimSpace(def.Description)
	def.Tasks = append([]TaskDefinition(nil), def.Tasks...)
	for i := range def.Tasks {
		def.Tasks[i].DependsOn = normalizeStrings(def.Tasks[i].DependsOn)
	}
	return def
}

func normalizeStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func normalizeDependencyList(taskID string, dependencies []string) ([]string, error) {
	if len(dependencies) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(dependencies))
	cleaned := make([]string, 0, len(dependencies))
	for _, dep := range dependencies {
		dep = strings.TrimSpace(dep)
		if dep == "" {
			return nil, fmt.Errorf("task %q has an empty dependency", taskID)
		}
		if dep == taskID {
			return nil, fmt.Errorf("task %q cannot depend on itself", taskID)
		}
		if _, ok := seen[dep]; ok {
			continue
		}
		seen[dep] = struct{}{}
		cleaned = append(cleaned, dep)
	}
	sort.Strings(cleaned)
	return cleaned, nil
}
