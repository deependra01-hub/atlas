package api

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"atlasflow/internal/domain"
	"atlasflow/internal/workflow"
)

var (
	ErrWorkflowAlreadyExists = errors.New("workflow already exists")
	ErrWorkflowNotFound      = errors.New("workflow not found")
	ErrExecutionNotFound     = errors.New("execution not found")
)

type Store struct {
	mu            sync.RWMutex
	seq           uint64
	workflows     map[string]*WorkflowRecord
	workflowOrder []string
	executions    map[string]*ExecutionRecord
	executionOrder []string
	workers       map[string]WorkerRecord
}

type WorkflowRecord struct {
	ID         string
	Definition workflow.Definition
	Graph      *workflow.Graph
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

type ExecutionRecord struct {
	ID                  string
	WorkflowDefinitionID string
	Status              domain.WorkflowStatus
	Input               map[string]any
	Output              map[string]any
	StartedAt           *time.Time
	CompletedAt         *time.Time
	CreatedAt           time.Time
	Tasks               map[string]*TaskRecord
	Events              []EventRecord
	Graph               *workflow.Graph
	WorkflowTaskOrder   []string
}

type TaskRecord struct {
	ID              string
	WorkflowExecutionID string
	NodeID          string
	WorkerID        string
	Attempt         int
	Status          domain.TaskStatus
	Input           map[string]any
	Output          map[string]any
	Error           string
	StartedAt       *time.Time
	CompletedAt     *time.Time
	HeartbeatAt     *time.Time
	CreatedAt       time.Time
	TimeoutSeconds  int
	RetryPolicy     domain.RetryPolicy
	Priority        domain.TaskPriority
}

type EventRecord struct {
	ID                  string
	WorkflowExecutionID  string
	TaskExecutionID      string
	EventType           string
	Metadata            map[string]any
	CreatedAt           time.Time
}

type WorkerRecord struct {
	ID            string
	Hostname      string
	Status        string
	Capacity      int
	ActiveTasks   int
	RegisteredAt  time.Time
	LastHeartbeat time.Time
}

func NewStore() *Store {
	return &Store{
		workflows:  make(map[string]*WorkflowRecord),
		executions: make(map[string]*ExecutionRecord),
		workers:    make(map[string]WorkerRecord),
	}
}

func (s *Store) CreateWorkflow(def workflow.Definition) (WorkflowRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, existing := range s.workflows {
		if existing.Definition.Name == def.Name && existing.Definition.Version == def.Version {
			return WorkflowRecord{}, ErrWorkflowAlreadyExists
		}
	}

	now := time.Now().UTC()
	record := &WorkflowRecord{
		ID:         s.nextID("wf"),
		Definition: def,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	graph, err := workflow.NewGraph(def)
	if err != nil {
		return WorkflowRecord{}, err
	}
	record.Graph = graph
	s.workflows[record.ID] = record
	s.workflowOrder = append(s.workflowOrder, record.ID)
	return cloneWorkflowRecord(record), nil
}

func (s *Store) ListWorkflows(limit, offset int) []WorkflowRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	if offset >= len(s.workflowOrder) {
		return nil
	}
	end := offset + limit
	if end > len(s.workflowOrder) {
		end = len(s.workflowOrder)
	}
	out := make([]WorkflowRecord, 0, end-offset)
	for _, id := range s.workflowOrder[offset:end] {
		out = append(out, cloneWorkflowRecord(s.workflows[id]))
	}
	return out
}

func (s *Store) GetWorkflow(id string) (WorkflowRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	record, ok := s.workflows[id]
	if !ok {
		return WorkflowRecord{}, false
	}
	return cloneWorkflowRecord(record), true
}

func (s *Store) StartExecution(workflowID string, input map[string]any) (ExecutionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.workflows[workflowID]
	if !ok {
		return ExecutionRecord{}, ErrWorkflowNotFound
	}

	definition := record.Definition
	graph, err := workflow.NewGraph(definition)
	if err != nil {
		return ExecutionRecord{}, err
	}

	now := time.Now().UTC()
	executionID := s.nextID("we")
	exec := &ExecutionRecord{
		ID:                  executionID,
		WorkflowDefinitionID: workflowID,
		Status:              domain.WorkflowStatusRunning,
		Input:               cloneMap(input),
		Output:              map[string]any{},
		StartedAt:           &now,
		CreatedAt:           now,
		Tasks:               make(map[string]*TaskRecord, len(definition.Tasks)),
		Events:              make([]EventRecord, 0, len(definition.Tasks)+2),
		Graph:               graph,
		WorkflowTaskOrder:   make([]string, 0, len(definition.Tasks)),
	}

	exec.appendEventLocked(s.nextID("evt"), "WORKFLOW_STARTED", nil)
	ready := graph.ReadyTaskIDs()
	readySet := make(map[string]struct{}, len(ready))
	for _, taskID := range ready {
		readySet[taskID] = struct{}{}
	}

	order, err := graph.TopologicalOrder()
	if err != nil {
		return ExecutionRecord{}, err
	}
	exec.WorkflowTaskOrder = append(exec.WorkflowTaskOrder, order...)

	for _, task := range definition.Tasks {
		status, _ := graph.TaskStatus(task.ID)
		taskRecord := &TaskRecord{
			ID:                  s.nextID("task"),
			WorkflowExecutionID:  exec.ID,
			NodeID:              task.ID,
			Attempt:             0,
			Status:              status,
			Input:               cloneMap(input),
			Output:              map[string]any{},
			TimeoutSeconds:      task.TimeoutSeconds,
			RetryPolicy:         task.RetryPolicy,
			Priority:            task.Priority,
			CreatedAt:           now,
		}
		exec.Tasks[task.ID] = taskRecord
		if _, ok := readySet[task.ID]; ok {
			exec.appendEventLocked(s.nextID("evt"), "TASK_READY", map[string]any{"task_id": task.ID})
		}
	}

	s.executions[exec.ID] = exec
	s.executionOrder = append(s.executionOrder, exec.ID)
	return cloneExecutionRecord(exec), nil
}

func (s *Store) GetExecution(id string) (ExecutionRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	record, ok := s.executions[id]
	if !ok {
		return ExecutionRecord{}, false
	}
	return cloneExecutionRecord(record), true
}

func (s *Store) ListExecutionTasks(executionID string) ([]TaskRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	exec, ok := s.executions[executionID]
	if !ok {
		return nil, false
	}
	out := make([]TaskRecord, 0, len(exec.WorkflowTaskOrder))
	for _, taskID := range exec.WorkflowTaskOrder {
		task := exec.Tasks[taskID]
		if task == nil {
			continue
		}
		out = append(out, *cloneTaskRecord(task))
	}
	return out, true
}

func (s *Store) ListExecutionEvents(executionID string) ([]EventRecord, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	exec, ok := s.executions[executionID]
	if !ok {
		return nil, false
	}
	out := make([]EventRecord, 0, len(exec.Events))
	for _, event := range exec.Events {
		out = append(out, cloneEventRecord(event))
	}
	return out, true
}

func (s *Store) CancelExecution(executionID string) (ExecutionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	exec, ok := s.executions[executionID]
	if !ok {
		return ExecutionRecord{}, ErrExecutionNotFound
	}
	if exec.Status == domain.WorkflowStatusCancelled || exec.Status == domain.WorkflowStatusCompleted || exec.Status == domain.WorkflowStatusFailed {
		return cloneExecutionRecord(exec), nil
	}

	now := time.Now().UTC()
	exec.Status = domain.WorkflowStatusCancelled
	exec.CompletedAt = &now
	exec.appendEventLocked(s.nextID("evt"), "WORKFLOW_CANCELLED", nil)
	for _, taskID := range exec.WorkflowTaskOrder {
		task := exec.Tasks[taskID]
		if task == nil {
			continue
		}
		switch task.Status {
		case domain.TaskStatusSucceeded, domain.TaskStatusCancelled:
			continue
		default:
			task.Status = domain.TaskStatusCancelled
			task.CompletedAt = &now
			exec.appendEventLocked(s.nextID("evt"), "TASK_CANCELLED", map[string]any{"task_id": task.ID})
		}
	}
	return cloneExecutionRecord(exec), nil
}

func (s *Store) ListWorkers() []WorkerRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.workers) == 0 {
		return nil
	}
	out := make([]WorkerRecord, 0, len(s.workers))
	for _, worker := range s.workers {
		out = append(out, worker)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *Store) WorkflowCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.workflows)
}

func (s *Store) ExecutionCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.executions)
}

func (s *Store) WorkerCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.workers)
}

func (s *Store) nextID(prefix string) string {
	seq := atomic.AddUint64(&s.seq, 1)
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UTC().UnixNano(), seq)
}

func cloneWorkflowRecord(record *WorkflowRecord) WorkflowRecord {
	if record == nil {
		return WorkflowRecord{}
	}
	return WorkflowRecord{
		ID:         record.ID,
		Definition: record.Definition,
		Graph:      record.Graph,
		CreatedAt:  record.CreatedAt,
		UpdatedAt:  record.UpdatedAt,
	}
}

func cloneExecutionRecord(record *ExecutionRecord) ExecutionRecord {
	if record == nil {
		return ExecutionRecord{}
	}
	out := ExecutionRecord{
		ID:                  record.ID,
		WorkflowDefinitionID: record.WorkflowDefinitionID,
		Status:              record.Status,
		Input:               cloneMap(record.Input),
		Output:              cloneMap(record.Output),
		CreatedAt:           record.CreatedAt,
		WorkflowTaskOrder:   append([]string(nil), record.WorkflowTaskOrder...),
		Graph:               record.Graph,
	}
	if record.StartedAt != nil {
		started := *record.StartedAt
		out.StartedAt = &started
	}
	if record.CompletedAt != nil {
		completed := *record.CompletedAt
		out.CompletedAt = &completed
	}
	if len(record.Tasks) > 0 {
		out.Tasks = make(map[string]*TaskRecord, len(record.Tasks))
		for id, task := range record.Tasks {
			out.Tasks[id] = cloneTaskRecord(task)
		}
	}
	if len(record.Events) > 0 {
		out.Events = make([]EventRecord, 0, len(record.Events))
		for _, event := range record.Events {
			out.Events = append(out.Events, cloneEventRecord(event))
		}
	}
	return out
}

func cloneTaskRecord(record *TaskRecord) *TaskRecord {
	if record == nil {
		return nil
	}
	out := &TaskRecord{
		ID:                  record.ID,
		WorkflowExecutionID:  record.WorkflowExecutionID,
		NodeID:              record.NodeID,
		WorkerID:            record.WorkerID,
		Attempt:             record.Attempt,
		Status:              record.Status,
		Input:               cloneMap(record.Input),
		Output:              cloneMap(record.Output),
		Error:               record.Error,
		TimeoutSeconds:      record.TimeoutSeconds,
		RetryPolicy:         record.RetryPolicy,
		Priority:            record.Priority,
		CreatedAt:           record.CreatedAt,
	}
	if record.StartedAt != nil {
		started := *record.StartedAt
		out.StartedAt = &started
	}
	if record.CompletedAt != nil {
		completed := *record.CompletedAt
		out.CompletedAt = &completed
	}
	if record.HeartbeatAt != nil {
		heartbeat := *record.HeartbeatAt
		out.HeartbeatAt = &heartbeat
	}
	return out
}

func cloneEventRecord(record EventRecord) EventRecord {
	out := EventRecord{
		ID:                 record.ID,
		WorkflowExecutionID: record.WorkflowExecutionID,
		TaskExecutionID:     record.TaskExecutionID,
		EventType:          record.EventType,
		Metadata:           cloneMap(record.Metadata),
		CreatedAt:          record.CreatedAt,
	}
	return out
}

func cloneMap(input map[string]any) map[string]any {
	if len(input) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(input))
	for k, v := range input {
		out[k] = v
	}
	return out
}

func (e *ExecutionRecord) appendEventLocked(id, eventType string, metadata map[string]any) {
	e.Events = append(e.Events, EventRecord{
		ID:                 id,
		WorkflowExecutionID: e.ID,
		EventType:          eventType,
		Metadata:           cloneMap(metadata),
		CreatedAt:          time.Now().UTC(),
	})
}
