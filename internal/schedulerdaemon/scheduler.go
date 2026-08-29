package schedulerdaemon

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
	"atlasflow/internal/messaging"
)

type Scheduler struct {
	db           *sql.DB
	bus          *messaging.JetStreamClient
	logger       *slog.Logger
	pollInterval time.Duration
}

type readyTask struct {
	taskExecutionID    string
	workflowExecutionID string
	taskID            string
	taskType          string
	priority          string
}

type availableWorker struct {
	id       string
	capacity int
}

func New(databaseURL, natsURL string, logger *slog.Logger) (*Scheduler, error) {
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

	var bus *messaging.JetStreamClient
	if strings.TrimSpace(natsURL) != "" {
		bus, err = messaging.Connect(context.Background(), messaging.JetStreamConfig{URL: natsURL})
		if err != nil {
			_ = db.Close()
			return nil, err
		}
	}

	return &Scheduler{
		db:           db,
		bus:          bus,
		logger:       logger,
		pollInterval: 1 * time.Second,
	}, nil
}

func (s *Scheduler) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	if s.bus != nil {
		s.bus.Close()
	}
	return s.db.Close()
}

func (s *Scheduler) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()

	for {
		if err := s.assignBatch(ctx); err != nil {
			s.logger.Error("scheduler assignment failed", "error", err)
		}

		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (s *Scheduler) assignBatch(ctx context.Context) error {
	for {
		assigned, err := s.assignOne(ctx)
		if err != nil {
			return err
		}
		if !assigned {
			return nil
		}
	}
}

func (s *Scheduler) assignOne(ctx context.Context) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin assignment transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	worker, ok, err := s.selectWorker(ctx, tx)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}

	task, ok, err := s.selectTask(ctx, tx)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}

	if _, err := tx.ExecContext(
		ctx,
		`UPDATE task_executions
		 SET status = $2,
		     worker_id = $3
		 WHERE id = $1
		   AND status = $4`,
		task.taskExecutionID, string(domain.TaskStatusAssigned), worker.id, string(domain.TaskStatusReady),
	); err != nil {
		return false, fmt.Errorf("assign task %s: %w", task.taskExecutionID, err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`UPDATE workers
		 SET active_tasks = active_tasks + 1,
		     last_heartbeat = now()
		 WHERE id = $1`,
		worker.id,
	); err != nil {
		return false, fmt.Errorf("increment worker load: %w", err)
	}
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO workflow_events (workflow_execution_id, task_execution_id, event_type, metadata)
		 VALUES ($1, $2, $3, $4)`,
		task.workflowExecutionID, task.taskExecutionID, "TASK_ASSIGNED", mustJSON(map[string]any{
			"task_id":   task.taskID,
			"task_type": task.taskType,
			"worker_id": worker.id,
		}),
	); err != nil {
		return false, fmt.Errorf("insert task assigned event: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit assignment transaction: %w", err)
	}

	if s.bus != nil {
		if err := s.bus.PublishEnvelope(ctx, messaging.MustEnvelope(
			messaging.TaskAssignmentSubject(worker.id),
			messaging.EventTypeTaskAssigned,
			map[string]any{
				"task_execution_id":    task.taskExecutionID,
				"workflow_execution_id": task.workflowExecutionID,
				"task_id":              task.taskID,
				"task_type":            task.taskType,
				"worker_id":            worker.id,
				"priority":             task.priority,
			},
		)); err != nil {
			s.logger.Warn("task assignment notification failed", "error", err, "task_execution_id", task.taskExecutionID, "worker_id", worker.id)
		}
	}
	s.logger.Info("assigned task", "task_execution_id", task.taskExecutionID, "task_id", task.taskID, "worker_id", worker.id)
	return true, nil
}

func (s *Scheduler) selectWorker(ctx context.Context, q queryer) (availableWorker, bool, error) {
	row := q.QueryRowContext(
		ctx,
		`SELECT id, capacity
		 FROM workers
		 WHERE status = $1
		   AND active_tasks < capacity
		 ORDER BY active_tasks ASC, last_heartbeat DESC, id ASC
		 LIMIT 1
		 FOR UPDATE SKIP LOCKED`,
		"READY",
	)
	var worker availableWorker
	if err := row.Scan(&worker.id, &worker.capacity); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return availableWorker{}, false, nil
		}
		return availableWorker{}, false, fmt.Errorf("select worker: %w", err)
	}
	return worker, true, nil
}

func (s *Scheduler) selectTask(ctx context.Context, q queryer) (readyTask, bool, error) {
	row := q.QueryRowContext(
		ctx,
		`SELECT te.id, te.workflow_execution_id, wn.task_id, wn.task_type, wn.priority
		 FROM task_executions te
		 JOIN workflow_nodes wn ON wn.id = te.node_id
		 JOIN workflow_executions we ON we.id = te.workflow_execution_id
		 WHERE te.status = $1
		   AND we.status = $2
		 ORDER BY CASE wn.priority
		     WHEN 'HIGH' THEN 0
		     WHEN 'NORMAL' THEN 1
		     WHEN 'LOW' THEN 2
		     ELSE 3
		   END ASC,
		   te.created_at ASC,
		   te.id ASC
		 LIMIT 1
		 FOR UPDATE SKIP LOCKED`,
		string(domain.TaskStatusReady), string(domain.WorkflowStatusRunning),
	)
	var task readyTask
	if err := row.Scan(&task.taskExecutionID, &task.workflowExecutionID, &task.taskID, &task.taskType, &task.priority); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return readyTask{}, false, nil
		}
		return readyTask{}, false, fmt.Errorf("select task: %w", err)
	}
	return task, true, nil
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func mustJSON(value any) []byte {
	data, _ := json.Marshal(value)
	return data
}
