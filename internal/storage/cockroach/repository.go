package cockroach

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"atlasflow/internal/domain"
	"atlasflow/internal/storage"
	"atlasflow/internal/workflow"
)

var (
	ErrWorkflowDefinitionNotFound = errors.New("workflow definition not found")
	ErrWorkflowExecutionNotFound  = errors.New("workflow execution not found")
)

type Repository struct {
	db *sql.DB
}

func New(db *sql.DB) *Repository {
	return &Repository{db: db}
}

func (r *Repository) CreateWorkflowDefinition(ctx context.Context, def workflow.Definition) (storage.WorkflowDefinitionRecord, error) {
	if r.db == nil {
		return storage.WorkflowDefinitionRecord{}, errors.New("database handle is nil")
	}
	if _, err := workflow.NewGraph(def); err != nil {
		return storage.WorkflowDefinitionRecord{}, err
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return storage.WorkflowDefinitionRecord{}, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var id string
	var createdAt time.Time
	var updatedAt time.Time
	if err := tx.QueryRowContext(
		ctx,
		`INSERT INTO workflow_definitions (name, version, description)
		 VALUES ($1, $2, $3)
		 RETURNING id, created_at, updated_at`,
		def.Name, def.Version, def.Description,
	).Scan(&id, &createdAt, &updatedAt); err != nil {
		return storage.WorkflowDefinitionRecord{}, fmt.Errorf("insert workflow definition: %w", err)
	}

	for position, task := range def.Tasks {
		deps, err := json.Marshal(task.DependsOn)
		if err != nil {
			return storage.WorkflowDefinitionRecord{}, fmt.Errorf("marshal dependencies: %w", err)
		}
		retryPolicy, err := json.Marshal(task.RetryPolicy)
		if err != nil {
			return storage.WorkflowDefinitionRecord{}, fmt.Errorf("marshal retry policy: %w", err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO workflow_nodes
			 (workflow_id, position, task_id, task_type, dependency_ids, timeout_seconds, retry_policy, priority)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			id, position, task.ID, task.Type, deps, task.TimeoutSeconds, retryPolicy, string(task.Priority),
		); err != nil {
			return storage.WorkflowDefinitionRecord{}, fmt.Errorf("insert workflow node %q: %w", task.ID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return storage.WorkflowDefinitionRecord{}, fmt.Errorf("commit workflow definition: %w", err)
	}

	return storage.WorkflowDefinitionRecord{
		ID:         id,
		Definition: def,
		CreatedAt:  createdAt,
		UpdatedAt:  updatedAt,
	}, nil
}

func (r *Repository) ListWorkflowDefinitions(ctx context.Context, limit, offset int) ([]storage.WorkflowDefinitionRecord, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	rows, err := r.db.QueryContext(
		ctx,
		`SELECT id, name, version, description, created_at, updated_at
		 FROM workflow_definitions
		 ORDER BY created_at ASC
		 LIMIT $1 OFFSET $2`,
		limit, offset,
	)
	if err != nil {
		return nil, fmt.Errorf("list workflow definitions: %w", err)
	}
	defer rows.Close()

	var out []storage.WorkflowDefinitionRecord
	for rows.Next() {
		record, err := scanWorkflowDefinitionRow(rows)
		if err != nil {
			return nil, err
		}
		def, err := r.loadWorkflowDefinition(ctx, record.ID)
		if err != nil {
			return nil, err
		}
		out = append(out, storage.WorkflowDefinitionRecord{
			ID:         record.ID,
			Definition: def,
			CreatedAt:  record.CreatedAt,
			UpdatedAt:  record.UpdatedAt,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow definitions: %w", err)
	}
	return out, nil
}

func (r *Repository) GetWorkflowDefinition(ctx context.Context, id string) (storage.WorkflowDefinitionRecord, error) {
	row := r.db.QueryRowContext(
		ctx,
		`SELECT id, name, version, description, created_at, updated_at
		 FROM workflow_definitions
		 WHERE id = $1`,
		id,
	)
	record, err := scanWorkflowDefinitionRow(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return storage.WorkflowDefinitionRecord{}, ErrWorkflowDefinitionNotFound
		}
		return storage.WorkflowDefinitionRecord{}, err
	}
	def, err := r.loadWorkflowDefinition(ctx, id)
	if err != nil {
		return storage.WorkflowDefinitionRecord{}, err
	}
	record.Definition = def
	return record, nil
}

func (r *Repository) StartWorkflowExecution(ctx context.Context, workflowDefinitionID string, input map[string]any) (storage.WorkflowExecutionRecord, []storage.TaskExecutionRecord, []storage.WorkflowEventRecord, error) {
	defRecord, err := r.GetWorkflowDefinition(ctx, workflowDefinitionID)
	if err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, err
	}
	graph, err := workflow.NewGraph(defRecord.Definition)
	if err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, err
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	var executionID string
	var createdAt time.Time
	if err := tx.QueryRowContext(
		ctx,
		`INSERT INTO workflow_executions (workflow_definition_id, status, input, output, started_at, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 RETURNING id, created_at`,
		workflowDefinitionID, string(domain.WorkflowStatusRunning), mustJSON(input), mustJSON(map[string]any{}), now, now,
	).Scan(&executionID, &createdAt); err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("insert workflow execution: %w", err)
	}

	nodeRows, err := tx.QueryContext(
		ctx,
		`SELECT id, task_id, task_type, position, dependency_ids, timeout_seconds, retry_policy, priority, created_at, updated_at
		 FROM workflow_nodes
		 WHERE workflow_id = $1
		 ORDER BY position ASC`,
		workflowDefinitionID,
	)
	if err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("load workflow nodes: %w", err)
	}
	defer nodeRows.Close()

	var taskExecutions []storage.TaskExecutionRecord
	allEvents := []storage.WorkflowEventRecord{{
		ID:                 nextEventID(),
		WorkflowExecutionID: executionID,
		EventType:          "WORKFLOW_STARTED",
		Metadata:           map[string]any{},
		CreatedAt:          now,
	}}
	for nodeRows.Next() {
		node, err := scanWorkflowNodeRow(nodeRows)
		if err != nil {
			return storage.WorkflowExecutionRecord{}, nil, nil, err
		}
		status := domain.TaskStatusPending
		if ready, ok := graph.TaskStatus(node.Task.ID); ok {
			status = ready
		}
		taskID := ""
		var taskExecutionID string
		if err := tx.QueryRowContext(
			ctx,
			`INSERT INTO task_executions
			 (workflow_execution_id, node_id, worker_id, attempt, status, input, output, error, started_at, completed_at, heartbeat_at, created_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
			 RETURNING id`,
			executionID, node.ID, "", 0, string(status), mustJSON(input), mustJSON(map[string]any{}), "", nil, nil, nil, now,
		).Scan(&taskExecutionID); err != nil {
			return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("insert task execution %q: %w", node.Task.ID, err)
		}
		taskID = node.Task.ID
		taskExecutions = append(taskExecutions, storage.TaskExecutionRecord{
			ID:                  taskExecutionID,
			WorkflowExecutionID:  executionID,
			NodeID:              node.ID,
			WorkerID:            "",
			Attempt:             0,
			Status:              status,
			Input:               cloneMap(input),
			Output:              map[string]any{},
			CreatedAt:           now,
		})
		if status == domain.TaskStatusReady {
			allEvents = append(allEvents, storage.WorkflowEventRecord{
				ID:                  nextEventID(),
				WorkflowExecutionID:  executionID,
				TaskExecutionID:      taskExecutionID,
				EventType:           "TASK_READY",
				Metadata:            map[string]any{"task_id": taskID},
				CreatedAt:           now,
			})
		}
	}
	if err := nodeRows.Err(); err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("iterate workflow nodes: %w", err)
	}

	for _, event := range allEvents {
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO workflow_events (id, workflow_execution_id, task_execution_id, event_type, metadata, created_at)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			event.ID, event.WorkflowExecutionID, nullString(event.TaskExecutionID), event.EventType, mustJSON(event.Metadata), event.CreatedAt,
		); err != nil {
			return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("insert workflow event %s: %w", event.EventType, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("commit workflow execution: %w", err)
	}

	return storage.WorkflowExecutionRecord{
		ID:                  executionID,
		WorkflowDefinitionID: workflowDefinitionID,
		Status:              domain.WorkflowStatusRunning,
		Input:               cloneMap(input),
		Output:              map[string]any{},
		StartedAt:           &now,
		CreatedAt:           createdAt,
	}, taskExecutions, allEvents, nil
}

func (r *Repository) GetWorkflowExecution(ctx context.Context, id string) (storage.WorkflowExecutionRecord, error) {
	row := r.db.QueryRowContext(
		ctx,
		`SELECT id, workflow_definition_id, status, input, output, started_at, completed_at, created_at
		 FROM workflow_executions
		 WHERE id = $1`,
		id,
	)
	var record storage.WorkflowExecutionRecord
	var inputRaw, outputRaw []byte
	var startedAt, completedAt sql.NullTime
	var statusRaw string
	if err := row.Scan(&record.ID, &record.WorkflowDefinitionID, &statusRaw, &inputRaw, &outputRaw, &startedAt, &completedAt, &record.CreatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return storage.WorkflowExecutionRecord{}, ErrWorkflowExecutionNotFound
		}
		return storage.WorkflowExecutionRecord{}, fmt.Errorf("scan workflow execution: %w", err)
	}
	record.Status = domain.WorkflowStatus(statusRaw)
	record.Input = map[string]any{}
	record.Output = map[string]any{}
	_ = json.Unmarshal(inputRaw, &record.Input)
	_ = json.Unmarshal(outputRaw, &record.Output)
	if startedAt.Valid {
		t := startedAt.Time
		record.StartedAt = &t
	}
	if completedAt.Valid {
		t := completedAt.Time
		record.CompletedAt = &t
	}
	return record, nil
}

func (r *Repository) ListExecutionTasks(ctx context.Context, executionID string) ([]storage.TaskExecutionRecord, error) {
	rows, err := r.db.QueryContext(
		ctx,
		`SELECT id, workflow_execution_id, node_id, worker_id, attempt, status, input, output, error, started_at, completed_at, heartbeat_at, created_at
		 FROM task_executions
		 WHERE workflow_execution_id = $1
		 ORDER BY created_at ASC, id ASC`,
		executionID,
	)
	if err != nil {
		return nil, fmt.Errorf("list task executions: %w", err)
	}
	defer rows.Close()

	var out []storage.TaskExecutionRecord
	for rows.Next() {
		record, err := scanTaskExecutionRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate task executions: %w", err)
	}
	return out, nil
}

func (r *Repository) ListExecutionEvents(ctx context.Context, executionID string) ([]storage.WorkflowEventRecord, error) {
	rows, err := r.db.QueryContext(
		ctx,
		`SELECT id, workflow_execution_id, task_execution_id, event_type, metadata, created_at
		 FROM workflow_events
		 WHERE workflow_execution_id = $1
		 ORDER BY created_at ASC, id ASC`,
		executionID,
	)
	if err != nil {
		return nil, fmt.Errorf("list workflow events: %w", err)
	}
	defer rows.Close()

	var out []storage.WorkflowEventRecord
	for rows.Next() {
		record, err := scanWorkflowEventRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate workflow events: %w", err)
	}
	return out, nil
}

func (r *Repository) CancelWorkflowExecution(ctx context.Context, executionID string) (storage.WorkflowExecutionRecord, []storage.TaskExecutionRecord, []storage.WorkflowEventRecord, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	exec, err := r.GetWorkflowExecution(ctx, executionID)
	if err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, err
	}
	if exec.Status == domain.WorkflowStatusCancelled || exec.Status == domain.WorkflowStatusCompleted || exec.Status == domain.WorkflowStatusFailed {
		tasks, _ := r.ListExecutionTasks(ctx, executionID)
		events, _ := r.ListExecutionEvents(ctx, executionID)
		return exec, tasks, events, nil
	}

	now := time.Now().UTC()
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE workflow_executions
		 SET status = $2, completed_at = $3
		 WHERE id = $1`,
		executionID, string(domain.WorkflowStatusCancelled), now,
	); err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("update workflow execution: %w", err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE task_executions
		 SET status = $2, completed_at = $3
		 WHERE workflow_execution_id = $1
		   AND status NOT IN ($4, $5)`,
		executionID, string(domain.TaskStatusCancelled), now, string(domain.TaskStatusSucceeded), string(domain.TaskStatusCancelled),
	); err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("cancel task executions: %w", err)
	}

	cancelEvent := storage.WorkflowEventRecord{
		ID:                 nextEventID(),
		WorkflowExecutionID: executionID,
		EventType:          "WORKFLOW_CANCELLED",
		Metadata:           map[string]any{},
		CreatedAt:          now,
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO workflow_events (id, workflow_execution_id, task_execution_id, event_type, metadata, created_at)
		 VALUES ($1, $2, NULL, $3, $4, $5)`,
		cancelEvent.ID, cancelEvent.WorkflowExecutionID, cancelEvent.EventType, mustJSON(cancelEvent.Metadata), cancelEvent.CreatedAt,
	); err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("insert cancel event: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return storage.WorkflowExecutionRecord{}, nil, nil, fmt.Errorf("commit cancel workflow execution: %w", err)
	}

	exec.Status = domain.WorkflowStatusCancelled
	exec.CompletedAt = &now
	tasks, _ := r.ListExecutionTasks(ctx, executionID)
	events, _ := r.ListExecutionEvents(ctx, executionID)
	return exec, tasks, events, nil
}

func (r *Repository) loadWorkflowDefinition(ctx context.Context, workflowID string) (workflow.Definition, error) {
	rows, err := r.db.QueryContext(
		ctx,
		`SELECT task_id, task_type, dependency_ids, timeout_seconds, retry_policy, priority
		 FROM workflow_nodes
		 WHERE workflow_id = $1
		 ORDER BY position ASC`,
		workflowID,
	)
	if err != nil {
		return workflow.Definition{}, fmt.Errorf("load workflow nodes: %w", err)
	}
	defer rows.Close()

	tasks := make([]workflow.TaskDefinition, 0)
	for rows.Next() {
		node, err := scanWorkflowNodeDefinitionRow(rows)
		if err != nil {
			return workflow.Definition{}, err
		}
		tasks = append(tasks, node)
	}
	if err := rows.Err(); err != nil {
		return workflow.Definition{}, fmt.Errorf("iterate workflow nodes: %w", err)
	}

	var def workflow.Definition
	row := r.db.QueryRowContext(
		ctx,
		`SELECT name, version, description
		 FROM workflow_definitions
		 WHERE id = $1`,
		workflowID,
	)
	if err := row.Scan(&def.Name, &def.Version, &def.Description); err != nil {
		return workflow.Definition{}, err
	}
	def.Tasks = tasks
	return def, nil
}

func scanWorkflowDefinitionRow(row interface{ Scan(dest ...any) error }) (storage.WorkflowDefinitionRecord, error) {
	var record storage.WorkflowDefinitionRecord
	if err := row.Scan(&record.ID, &record.Definition.Name, &record.Definition.Version, &record.Definition.Description, &record.CreatedAt, &record.UpdatedAt); err != nil {
		return storage.WorkflowDefinitionRecord{}, err
	}
	return record, nil
}

func scanWorkflowNodeRow(row interface{ Scan(dest ...any) error }) (storage.WorkflowNodeRecord, error) {
	var record storage.WorkflowNodeRecord
	var depsRaw, retryRaw []byte
	var priorityRaw string
	if err := row.Scan(&record.ID, &record.Task.ID, &record.Task.Type, &record.Position, &depsRaw, &record.Task.TimeoutSeconds, &retryRaw, &priorityRaw, &record.CreatedAt, &record.UpdatedAt); err != nil {
		return storage.WorkflowNodeRecord{}, err
	}
	_ = json.Unmarshal(depsRaw, &record.Task.DependsOn)
	_ = json.Unmarshal(retryRaw, &record.Task.RetryPolicy)
	record.Task.Priority = domain.TaskPriority(priorityRaw)
	return record, nil
}

func scanWorkflowNodeDefinitionRow(row interface{ Scan(dest ...any) error }) (workflow.TaskDefinition, error) {
	var record workflow.TaskDefinition
	var depsRaw, retryRaw []byte
	var priorityRaw string
	if err := row.Scan(&record.ID, &record.Type, &depsRaw, &record.TimeoutSeconds, &retryRaw, &priorityRaw); err != nil {
		return workflow.TaskDefinition{}, err
	}
	_ = json.Unmarshal(depsRaw, &record.DependsOn)
	_ = json.Unmarshal(retryRaw, &record.RetryPolicy)
	record.Priority = domain.TaskPriority(priorityRaw)
	return record, nil
}

func scanTaskExecutionRow(row interface{ Scan(dest ...any) error }) (storage.TaskExecutionRecord, error) {
	var record storage.TaskExecutionRecord
	var inputRaw, outputRaw []byte
	var startedAt, completedAt, heartbeatAt sql.NullTime
	var statusRaw string
	if err := row.Scan(&record.ID, &record.WorkflowExecutionID, &record.NodeID, &record.WorkerID, &record.Attempt, &statusRaw, &inputRaw, &outputRaw, &record.Error, &startedAt, &completedAt, &heartbeatAt, &record.CreatedAt); err != nil {
		return storage.TaskExecutionRecord{}, err
	}
	record.Status = domain.TaskStatus(statusRaw)
	record.Input = map[string]any{}
	record.Output = map[string]any{}
	_ = json.Unmarshal(inputRaw, &record.Input)
	_ = json.Unmarshal(outputRaw, &record.Output)
	if startedAt.Valid {
		t := startedAt.Time
		record.StartedAt = &t
	}
	if completedAt.Valid {
		t := completedAt.Time
		record.CompletedAt = &t
	}
	if heartbeatAt.Valid {
		t := heartbeatAt.Time
		record.HeartbeatAt = &t
	}
	return record, nil
}

func scanWorkflowEventRow(row interface{ Scan(dest ...any) error }) (storage.WorkflowEventRecord, error) {
	var record storage.WorkflowEventRecord
	var metadataRaw []byte
	var taskExecutionID sql.NullString
	if err := row.Scan(&record.ID, &record.WorkflowExecutionID, &taskExecutionID, &record.EventType, &metadataRaw, &record.CreatedAt); err != nil {
		return storage.WorkflowEventRecord{}, err
	}
	if taskExecutionID.Valid {
		record.TaskExecutionID = taskExecutionID.String
	}
	record.Metadata = map[string]any{}
	_ = json.Unmarshal(metadataRaw, &record.Metadata)
	return record, nil
}

func mustJSON(value any) []byte {
	data, _ := json.Marshal(value)
	return data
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

func nextEventID() string {
	return fmt.Sprintf("evt-%d", time.Now().UTC().UnixNano())
}

func nullString(value string) any {
	if value == "" {
		return nil
	}
	return value
}
