package workflowengine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"atlasflow/internal/domain"
)

type Reconciler struct {
	db                *sql.DB
	logger            *slog.Logger
	pollInterval      time.Duration
	heartbeatInterval time.Duration
}

type timedOutTask struct {
	taskExecutionID     string
	workflowExecutionID string
	taskID              string
	workerID            string
	attempt             int
	retryPolicy         domain.RetryPolicy
}

func New(databaseURL string, logger *slog.Logger) (*Reconciler, error) {
	if strings.TrimSpace(databaseURL) == "" {
		return nil, errors.New("database url must not be empty")
	}
	if logger == nil {
		logger = slog.Default()
	}

	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)

	if err := db.PingContext(context.Background()); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}

	return &Reconciler{
		db:                db,
		logger:            logger,
		pollInterval:      5 * time.Second,
		heartbeatInterval: 30 * time.Second,
	}, nil
}

func (r *Reconciler) Close() error {
	if r == nil || r.db == nil {
		return nil
	}
	return r.db.Close()
}

func (r *Reconciler) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		if err := r.reconcile(ctx); err != nil {
			r.logger.Error("workflow reconciliation failed", "error", err)
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (r *Reconciler) reconcile(ctx context.Context) error {
	if err := r.promoteRetryableTasks(ctx); err != nil {
		return err
	}
	timedOut, err := r.findTimedOutTasks(ctx)
	if err != nil {
		return err
	}
	for _, task := range timedOut {
		if err := r.failTimedOutTask(ctx, task); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reconciler) findTimedOutTasks(ctx context.Context) ([]timedOutTask, error) {
	rows, err := r.db.QueryContext(
		ctx,
		`SELECT te.id, te.workflow_execution_id, wn.task_id, COALESCE(te.worker_id, ''), te.attempt, wn.retry_policy
		 FROM task_executions te
		 JOIN workflow_nodes wn ON wn.id = te.node_id
		 WHERE te.status = $1
		   AND wn.timeout_seconds > 0
		   AND te.started_at IS NOT NULL
		   AND te.started_at + (wn.timeout_seconds * INTERVAL '1 second') < now()
		 ORDER BY te.started_at ASC, te.id ASC`,
		string(domain.TaskStatusRunning),
	)
	if err != nil {
		return nil, fmt.Errorf("find timed out tasks: %w", err)
	}
	defer rows.Close()

	var out []timedOutTask
	for rows.Next() {
		var task timedOutTask
		var retryRaw []byte
		if err := rows.Scan(&task.taskExecutionID, &task.workflowExecutionID, &task.taskID, &task.workerID, &task.attempt, &retryRaw); err != nil {
			return nil, fmt.Errorf("scan timed out task: %w", err)
		}
		_ = json.Unmarshal(retryRaw, &task.retryPolicy)
		out = append(out, task)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate timed out tasks: %w", err)
	}
	return out, nil
}

func (r *Reconciler) failTimedOutTask(ctx context.Context, task timedOutTask) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin timeout transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	if task.workerID != "" {
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE workers
			 SET active_tasks = GREATEST(active_tasks - 1, 0),
			     last_heartbeat = now()
			 WHERE id = $1`,
			task.workerID,
		); err != nil {
			return fmt.Errorf("decrement worker load after timeout: %w", err)
		}
	}

	if task.attempt < task.retryPolicy.MaxAttempts {
		delay := domain.NextRetryDelay(task.retryPolicy, task.attempt)
		nextAttemptAt := now.Add(delay)
		res, err := tx.ExecContext(
			ctx,
			`UPDATE task_executions
			 SET status = $2,
			     error = $3,
			     completed_at = $4,
			     heartbeat_at = $4,
			     next_attempt_at = $5,
			     worker_id = ''
			 WHERE id = $1
			   AND status = $6`,
			task.taskExecutionID, string(domain.TaskStatusRetryWaiting), "task timed out", now, nextAttemptAt, string(domain.TaskStatusRunning),
		)
		if err != nil {
			return fmt.Errorf("schedule retry for timed out task: %w", err)
		}
		if rows, err := res.RowsAffected(); err == nil && rows == 0 {
			return nil
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
			 VALUES ($1, $2, $3, $4)`,
			task.workflowExecutionID, task.taskExecutionID, "TASK_RETRY_SCHEDULED", mustJSON(map[string]any{
				"task_id":         task.taskID,
				"attempt":         task.attempt,
				"retry_delay_sec": int(delay.Seconds()),
				"next_attempt_at": nextAttemptAt,
			}),
		); err != nil {
			return fmt.Errorf("insert retry scheduled event: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit timeout retry transaction: %w", err)
		}
		r.logger.Warn("task timed out and scheduled for retry", "workflow_execution_id", task.workflowExecutionID, "task_execution_id", task.taskExecutionID, "task_id", task.taskID, "attempt", task.attempt, "next_attempt_at", nextAttemptAt)
		return nil
	}

	res, err := tx.ExecContext(
		ctx,
		`UPDATE task_executions
		 SET status = $2,
		     error = $3,
		     completed_at = $4,
		     heartbeat_at = $4,
		     next_attempt_at = NULL,
		     worker_id = ''
		 WHERE id = $1
		   AND status = $5`,
		task.taskExecutionID, string(domain.TaskStatusFailed), "task timed out", now, string(domain.TaskStatusRunning),
	)
	if err != nil {
		return fmt.Errorf("mark task failed after timeout: %w", err)
	}
	if rows, err := res.RowsAffected(); err == nil && rows == 0 {
		return nil
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO dead_letters (task_execution_id, workflow_execution_id, payload, attempts, final_error, first_attempt_at, last_attempt_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		task.taskExecutionID, task.workflowExecutionID, mustJSON(map[string]any{
			"task_id":   task.taskID,
			"worker_id": task.workerID,
			"reason":    "timeout",
		}), task.attempt, "task timed out", now, now,
	); err != nil {
		return fmt.Errorf("insert dead letter: %w", err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
		 VALUES ($1, $2, $3, $4)`,
		task.workflowExecutionID, task.taskExecutionID, "TASK_TIMED_OUT", mustJSON(map[string]any{
			"task_id": task.taskID,
		}),
	); err != nil {
		return fmt.Errorf("insert timeout event: %w", err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE workflow_executions
		 SET status = $2,
		     completed_at = $3
		 WHERE id = $1
		   AND status = $4`,
		task.workflowExecutionID, string(domain.WorkflowStatusFailed), now, string(domain.WorkflowStatusRunning),
	); err != nil {
		return fmt.Errorf("mark workflow failed: %w", err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
		 VALUES ($1, NULL, $2, $3)`,
		task.workflowExecutionID, "WORKFLOW_FAILED", mustJSON(map[string]any{"reason": "task timeout"}),
	); err != nil {
		return fmt.Errorf("insert workflow failed event: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit timeout transaction: %w", err)
	}
	r.logger.Warn("task timed out", "workflow_execution_id", task.workflowExecutionID, "task_execution_id", task.taskExecutionID, "task_id", task.taskID)
	return nil
}

func (r *Reconciler) promoteRetryableTasks(ctx context.Context) error {
	rows, err := r.db.QueryContext(
		ctx,
		`SELECT te.id, te.workflow_execution_id, wn.task_id
		 FROM task_executions te
		 JOIN workflow_nodes wn ON wn.id = te.node_id
		 JOIN workflow_executions we ON we.id = te.workflow_execution_id
		 WHERE te.status = $1
		   AND te.next_attempt_at IS NOT NULL
		   AND te.next_attempt_at <= now()
		   AND we.status = $2
		 ORDER BY te.next_attempt_at ASC, te.id ASC`,
		string(domain.TaskStatusRetryWaiting), string(domain.WorkflowStatusRunning),
	)
	if err != nil {
		return fmt.Errorf("load retryable tasks: %w", err)
	}
	defer rows.Close()

	type retryTask struct {
		taskExecutionID     string
		workflowExecutionID string
		taskID              string
	}
	var due []retryTask
	for rows.Next() {
		var task retryTask
		if err := rows.Scan(&task.taskExecutionID, &task.workflowExecutionID, &task.taskID); err != nil {
			return fmt.Errorf("scan retryable task: %w", err)
		}
		due = append(due, task)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate retryable tasks: %w", err)
	}

	for _, task := range due {
		tx, err := r.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("begin retry promotion transaction: %w", err)
		}

		res, err := tx.ExecContext(
			ctx,
			`UPDATE task_executions
			 SET status = $2,
			     next_attempt_at = NULL
			 WHERE id = $1
			   AND status = $3`,
			task.taskExecutionID, string(domain.TaskStatusReady), string(domain.TaskStatusRetryWaiting),
		)
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("promote retry task %s: %w", task.taskExecutionID, err)
		}
		if rows, err := res.RowsAffected(); err == nil && rows == 0 {
			_ = tx.Rollback()
			continue
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
			 VALUES ($1, $2, $3, $4)`,
			task.workflowExecutionID, task.taskExecutionID, "TASK_READY", mustJSON(map[string]any{
				"task_id": task.taskID,
				"reason":  "retry_due",
			}),
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("insert retry readiness event: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit retry promotion transaction: %w", err)
		}
		r.logger.Info("retry task promoted", "workflow_execution_id", task.workflowExecutionID, "task_execution_id", task.taskExecutionID, "task_id", task.taskID)
	}
	return nil
}

func mustJSON(value any) []byte {
	data, _ := json.Marshal(value)
	return data
}
