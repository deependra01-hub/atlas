package workerdaemon

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"strings"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/nats-io/nats.go"

	"atlasflow/internal/domain"
	"atlasflow/internal/messaging"
)

type Runner struct {
	db                *sql.DB
	bus               *messaging.JetStreamClient
	workerID          string
	hostname          string
	capacity          int
	logger            *slog.Logger
	heartbeatInterval time.Duration
	pollInterval      time.Duration
	rng               *rand.Rand
}

type claimedTask struct {
	taskExecutionID    string
	workflowExecutionID string
	nodeID            string
	taskID            string
	taskType          string
	input             map[string]any
	attempt           int
	retryPolicy       domain.RetryPolicy
}

func New(databaseURL, natsURL, workerID string, capacity int, logger *slog.Logger) (*Runner, error) {
	if stringsTrimSpace(databaseURL) == "" {
		return nil, errors.New("database url must not be empty")
	}
	if stringsTrimSpace(workerID) == "" {
		return nil, errors.New("worker id must not be empty")
	}
	if capacity <= 0 {
		capacity = 1
	}
	if logger == nil {
		logger = slog.Default()
	}

	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	db.SetMaxOpenConns(capacity + 2)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)

	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}

	var bus *messaging.JetStreamClient
	if stringsTrimSpace(natsURL) != "" {
		bus, err = messaging.Connect(pingCtx, messaging.JetStreamConfig{URL: natsURL})
		if err != nil {
			_ = db.Close()
			return nil, err
		}
	}

	return &Runner{
		db:                db,
		bus:               bus,
		workerID:          workerID,
		hostname:          workerID,
		capacity:          capacity,
		logger:            logger,
		heartbeatInterval: 5 * time.Second,
		pollInterval:      250 * time.Millisecond,
		rng:               rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

func (r *Runner) Close() error {
	if r == nil || r.db == nil {
		return nil
	}
	if r.bus != nil {
		r.bus.Close()
	}
	return r.db.Close()
}

func (r *Runner) Run(ctx context.Context) error {
	if err := r.register(ctx); err != nil {
		return err
	}

	wakeCh := make(chan struct{}, r.capacity*4)
	if r.bus != nil {
		sub, err := r.bus.SubscribeSync(messaging.TaskAssignmentSubject(r.workerID), r.workerID)
		if err != nil {
			return err
		}
		defer sub.Unsubscribe()
		go r.listenAssignments(ctx, sub, wakeCh)
	}

	r.notifyWake(wakeCh)

	errCh := make(chan error, 1)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(r.heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := r.heartbeat(ctx); err != nil {
					r.logger.Error("worker heartbeat failed", "worker_id", r.workerID, "error", err)
				}
			}
		}
	}()

	for i := 0; i < r.capacity; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			r.loop(ctx, errCh, wakeCh, slot)
		}(i)
	}

	go func() {
		wg.Wait()
		close(errCh)
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case err, ok := <-errCh:
			if !ok {
				return nil
			}
			if err != nil {
				return err
			}
		}
	}
}

func (r *Runner) loop(ctx context.Context, errCh chan<- error, wakeCh <-chan struct{}, slot int) {
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-wakeCh:
			if err := r.processOneAssignedTask(ctx, slot); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
		case <-ticker.C:
			if err := r.processOneAssignedTask(ctx, slot); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
		}
	}
}

func (r *Runner) listenAssignments(ctx context.Context, sub *nats.Subscription, wakeCh chan<- struct{}) {
	for {
		msg, err := sub.NextMsgWithContext(ctx)
		if err != nil {
			return
		}
		_ = msg.Ack()
		r.notifyWake(wakeCh)
	}
}

func (r *Runner) notifyWake(wakeCh chan<- struct{}) {
	select {
	case wakeCh <- struct{}{}:
		default:
	}
}

func (r *Runner) processOneAssignedTask(ctx context.Context, slot int) error {
	task, ok, err := r.claimNextTask(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	r.logger.Info("claimed task", "worker_id", r.workerID, "task_execution_id", task.taskExecutionID, "task_id", task.taskID, "slot", slot)
	output := map[string]any{
		"worker_id": r.workerID,
		"task_id":   task.taskID,
		"task_type": task.taskType,
		"attempt":   task.attempt,
		"result":    "success",
		"completed": time.Now().UTC(),
	}
	time.Sleep(time.Duration(150+r.rng.Intn(250)) * time.Millisecond)
	return r.completeTask(ctx, task, output, "")
}

func (r *Runner) register(ctx context.Context) error {
	_, err := r.db.ExecContext(
		ctx,
		`INSERT INTO workers (id, hostname, status, capacity, active_tasks, registered_at, last_heartbeat)
		 VALUES ($1, $2, $3, $4, 0, now(), now())
		 ON CONFLICT (id) DO UPDATE
		 SET hostname = EXCLUDED.hostname,
		     status = EXCLUDED.status,
		     capacity = EXCLUDED.capacity,
		     last_heartbeat = EXCLUDED.last_heartbeat`,
		r.workerID, r.hostname, "READY", r.capacity,
	)
	if err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	return nil
}

func (r *Runner) heartbeat(ctx context.Context) error {
	_, err := r.db.ExecContext(
		ctx,
		`UPDATE workers
		 SET last_heartbeat = now(),
		     status = $2
		 WHERE id = $1`,
		r.workerID, "READY",
	)
	if err != nil {
		return fmt.Errorf("update heartbeat: %w", err)
	}
	return nil
}

func (r *Runner) claimNextTask(ctx context.Context) (claimedTask, bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return claimedTask{}, false, fmt.Errorf("begin claim transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	row := tx.QueryRowContext(
		ctx,
		`SELECT te.id, te.workflow_execution_id, te.node_id, te.attempt, wn.task_id, wn.task_type, te.input, wn.retry_policy
		 FROM task_executions te
		 JOIN workflow_nodes wn ON wn.id = te.node_id
		 JOIN workflow_executions we ON we.id = te.workflow_execution_id
		 WHERE te.status = $1
		   AND te.worker_id = $2
		   AND we.status = $3
		 ORDER BY te.created_at ASC, te.id ASC
		 LIMIT 1
		 FOR UPDATE SKIP LOCKED`,
		string(domain.TaskStatusAssigned), r.workerID, string(domain.WorkflowStatusRunning),
	)

	var task claimedTask
	var inputRaw []byte
	var retryRaw []byte
	if err := row.Scan(&task.taskExecutionID, &task.workflowExecutionID, &task.nodeID, &task.attempt, &task.taskID, &task.taskType, &inputRaw, &retryRaw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return claimedTask{}, false, nil
		}
		return claimedTask{}, false, fmt.Errorf("scan claim task: %w", err)
	}

	task.input = map[string]any{}
	_ = json.Unmarshal(inputRaw, &task.input)
	_ = json.Unmarshal(retryRaw, &task.retryPolicy)
	task.attempt++
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE task_executions
		 SET status = $2,
		     worker_id = $3,
		     attempt = $4,
		     started_at = now(),
		     heartbeat_at = now()
		 WHERE id = $1`,
		task.taskExecutionID, string(domain.TaskStatusRunning), r.workerID, task.attempt,
	); err != nil {
		return claimedTask{}, false, fmt.Errorf("claim task %s: %w", task.taskExecutionID, err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
		 VALUES ($1, $2, $3, $4)`,
		task.workflowExecutionID, task.taskExecutionID, "TASK_STARTED", mustJSON(map[string]any{
			"task_id":   task.taskID,
			"worker_id": r.workerID,
		}),
	); err != nil {
		return claimedTask{}, false, fmt.Errorf("insert task started event: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return claimedTask{}, false, fmt.Errorf("commit task claim: %w", err)
	}
	return task, true, nil
}

func (r *Runner) completeTask(ctx context.Context, task claimedTask, output map[string]any, errorText string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin complete transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	nextStatus := domain.TaskStatusSucceeded
	eventType := "TASK_SUCCEEDED"
	shouldRefreshWorkflow := true
	if errorText != "" {
		if task.attempt < task.retryPolicy.MaxAttempts {
			delay := domain.NextRetryDelay(task.retryPolicy, task.attempt)
			nextAttemptAt := now.Add(delay)
			nextStatus = domain.TaskStatusRetryWaiting
			eventType = "TASK_RETRY_SCHEDULED"
			shouldRefreshWorkflow = false
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE task_executions
				 SET status = $2,
				     output = $3,
				     error = $4,
				     completed_at = $5,
				     heartbeat_at = $5,
				     next_attempt_at = $6,
				     worker_id = ''
				 WHERE id = $1
				   AND status = $7`,
				task.taskExecutionID, string(nextStatus), mustJSON(output), errorText, now, nextAttemptAt, string(domain.TaskStatusRunning),
			); err != nil {
				return fmt.Errorf("schedule task retry: %w", err)
			}
			if _, err := tx.ExecContext(
				ctx,
				`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
				 VALUES ($1, $2, $3, $4)`,
				task.workflowExecutionID, task.taskExecutionID, eventType, mustJSON(map[string]any{
					"task_id":         task.taskID,
					"worker_id":       r.workerID,
					"attempt":         task.attempt,
					"retry_delay_sec": int(delay.Seconds()),
					"next_attempt_at": nextAttemptAt,
					"error":           errorText,
				}),
			); err != nil {
				return fmt.Errorf("insert retry scheduled event: %w", err)
			}
		} else {
			nextStatus = domain.TaskStatusFailed
			eventType = "TASK_FAILED"
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE task_executions
				 SET status = $2,
				     output = $3,
				     error = $4,
				     completed_at = $5,
				     heartbeat_at = $5,
				     next_attempt_at = NULL,
				     worker_id = ''
				 WHERE id = $1
				   AND status = $6`,
				task.taskExecutionID, string(nextStatus), mustJSON(output), errorText, now, string(domain.TaskStatusRunning),
			); err != nil {
				return fmt.Errorf("mark task failed: %w", err)
			}
			if _, err := tx.ExecContext(
				ctx,
				`INSERT INTO dead_letters (task_execution_id, workflow_execution_id, payload, attempts, final_error, first_attempt_at, last_attempt_at)
				 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
				task.taskExecutionID, task.workflowExecutionID, mustJSON(map[string]any{
					"task_id":   task.taskID,
					"worker_id": r.workerID,
					"reason":    "task failure",
				}), task.attempt, errorText, now, now,
			); err != nil {
				return fmt.Errorf("insert dead letter: %w", err)
			}
			if _, err := tx.ExecContext(
				ctx,
				`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
				 VALUES ($1, $2, $3, $4)`,
				task.workflowExecutionID, task.taskExecutionID, eventType, mustJSON(map[string]any{
					"task_id": task.taskID,
					"worker_id": r.workerID,
					"error":   errorText,
				}),
			); err != nil {
				return fmt.Errorf("insert task failure event: %w", err)
			}
		}
	}

	if nextStatus == domain.TaskStatusSucceeded {
		if err := r.unlockDependents(ctx, tx, task.workflowExecutionID, task.taskID); err != nil {
			return err
		}
	}

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE workers
		 SET active_tasks = GREATEST(active_tasks - 1, 0),
		     last_heartbeat = now()
		 WHERE id = $1`,
		r.workerID,
	); err != nil {
		return fmt.Errorf("decrement worker load: %w", err)
	}

	if shouldRefreshWorkflow {
		if err := r.updateWorkflowStatus(ctx, tx, task.workflowExecutionID); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit complete transaction: %w", err)
	}
	return nil
}

func (r *Runner) unlockDependents(ctx context.Context, tx *sql.Tx, workflowExecutionID, completedTaskID string) error {
	nodes, err := loadExecutionNodes(ctx, tx, workflowExecutionID)
	if err != nil {
		return err
	}
	statuses, err := loadTaskStatuses(ctx, tx, workflowExecutionID)
	if err != nil {
		return err
	}

	readyTaskIDs := make([]string, 0)
	for _, node := range nodes {
		taskID := node.taskID
		if statuses[taskID] != string(domain.TaskStatusPending) {
			continue
		}
		if allDependenciesSucceeded(node.dependencyIDs, statuses) {
			readyTaskIDs = append(readyTaskIDs, taskID)
		}
	}

	if len(readyTaskIDs) == 0 {
		return nil
	}

	for _, taskID := range readyTaskIDs {
		taskExecutionID, err := lookupTaskExecutionID(ctx, tx, workflowExecutionID, taskID)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE task_executions
			 SET status = $2
			 WHERE id = $1
			   AND status = $3`,
			taskExecutionID, string(domain.TaskStatusReady), string(domain.TaskStatusPending),
		); err != nil {
			return fmt.Errorf("ready task %s: %w", taskID, err)
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
			 VALUES ($1, $2, $3, $4)`,
			workflowExecutionID, taskExecutionID, "TASK_READY", mustJSON(map[string]any{
				"task_id": taskID,
			}),
		); err != nil {
			return fmt.Errorf("insert task ready event: %w", err)
		}
	}
	return nil
}

func (r *Runner) updateWorkflowStatus(ctx context.Context, tx *sql.Tx, workflowExecutionID string) error {
	rows, err := tx.QueryContext(
		ctx,
		`SELECT status
		 FROM task_executions
		 WHERE workflow_execution_id = $1
		 ORDER BY created_at ASC, id ASC`,
		workflowExecutionID,
	)
	if err != nil {
		return fmt.Errorf("load workflow task statuses: %w", err)
	}
	defer rows.Close()

	allSucceeded := true
	hasFailed := false
	for rows.Next() {
		var status string
		if err := rows.Scan(&status); err != nil {
			return fmt.Errorf("scan workflow task status: %w", err)
		}
		switch status {
		case string(domain.TaskStatusSucceeded):
		case string(domain.TaskStatusFailed), string(domain.TaskStatusCancelled), string(domain.TaskStatusTimedOut):
			hasFailed = true
			allSucceeded = false
		default:
			allSucceeded = false
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate workflow task statuses: %w", err)
	}

	if !allSucceeded && !hasFailed {
		return nil
	}

	newStatus := string(domain.WorkflowStatusCompleted)
	eventType := "WORKFLOW_COMPLETED"
	if hasFailed {
		newStatus = string(domain.WorkflowStatusFailed)
		eventType = "WORKFLOW_FAILED"
	}

	_, err = tx.ExecContext(
		ctx,
		`UPDATE workflow_executions
		 SET status = $2,
		     completed_at = $3
		 WHERE id = $1
		   AND status = $4`,
		workflowExecutionID, newStatus, time.Now().UTC(), string(domain.WorkflowStatusRunning),
	)
	if err != nil {
		return fmt.Errorf("update workflow execution: %w", err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
		 VALUES ($1, NULL, $2, $3)`,
		workflowExecutionID, eventType, mustJSON(map[string]any{}),
	); err != nil {
		return fmt.Errorf("insert workflow completion event: %w", err)
	}
	return nil
}

type executionNode struct {
	taskID        string
	taskType      string
	dependencyIDs []string
}

func loadExecutionNodes(ctx context.Context, q queryer, workflowExecutionID string) ([]executionNode, error) {
	rows, err := q.QueryContext(
		ctx,
		`SELECT wn.task_id, wn.task_type, wn.dependency_ids
		 FROM task_executions te
		 JOIN workflow_nodes wn ON wn.id = te.node_id
		 WHERE te.workflow_execution_id = $1
		 ORDER BY wn.position ASC`,
		workflowExecutionID,
	)
	if err != nil {
		return nil, fmt.Errorf("load execution nodes: %w", err)
	}
	defer rows.Close()

	var nodes []executionNode
	for rows.Next() {
		var node executionNode
		var depsRaw []byte
		if err := rows.Scan(&node.taskID, &node.taskType, &depsRaw); err != nil {
			return nil, fmt.Errorf("scan execution node: %w", err)
		}
		_ = json.Unmarshal(depsRaw, &node.dependencyIDs)
		nodes = append(nodes, node)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate execution nodes: %w", err)
	}
	return nodes, nil
}

func loadTaskStatuses(ctx context.Context, q queryer, workflowExecutionID string) (map[string]string, error) {
	rows, err := q.QueryContext(
		ctx,
		`SELECT wn.task_id, te.status
		 FROM task_executions te
		 JOIN workflow_nodes wn ON wn.id = te.node_id
		 WHERE te.workflow_execution_id = $1`,
		workflowExecutionID,
	)
	if err != nil {
		return nil, fmt.Errorf("load task statuses: %w", err)
	}
	defer rows.Close()

	statuses := make(map[string]string)
	for rows.Next() {
		var taskID, status string
		if err := rows.Scan(&taskID, &status); err != nil {
			return nil, fmt.Errorf("scan task status: %w", err)
		}
		statuses[taskID] = status
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate task statuses: %w", err)
	}
	return statuses, nil
}

func lookupTaskExecutionID(ctx context.Context, q queryer, workflowExecutionID, taskID string) (string, error) {
	row := q.QueryRowContext(
		ctx,
		`SELECT te.id
		 FROM task_executions te
		 JOIN workflow_nodes wn ON wn.id = te.node_id
		 WHERE te.workflow_execution_id = $1
		   AND wn.task_id = $2`,
		workflowExecutionID, taskID,
	)
	var id string
	if err := row.Scan(&id); err != nil {
		return "", fmt.Errorf("lookup task execution id for %s: %w", taskID, err)
	}
	return id, nil
}

func allDependenciesSucceeded(dependencies []string, statuses map[string]string) bool {
	for _, dependency := range dependencies {
		if statuses[dependency] != string(domain.TaskStatusSucceeded) {
			return false
		}
	}
	return true
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func mustJSON(value any) []byte {
	data, _ := json.Marshal(value)
	return data
}

func stringsTrimSpace(value string) string {
	return strings.TrimSpace(value)
}
