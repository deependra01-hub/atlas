package messaging

import "atlasflow/internal/domain"

const (
	SubjectTasksHigh   = "atlas.tasks.high"
	SubjectTasksNormal = "atlas.tasks.normal"
	SubjectTasksLow    = "atlas.tasks.low"
	SubjectTaskAssignments = "atlas.tasks.assigned"

	SubjectTaskStarted  = "atlas.task.started"
	SubjectTaskCompleted = "atlas.task.completed"
	SubjectTaskFailed   = "atlas.task.failed"
	SubjectTaskRetry    = "atlas.task.retry"

	SubjectWorkerRegistered = "atlas.worker.registered"
	SubjectWorkerFailed     = "atlas.worker.failed"

	SubjectWorkflowEvents   = "atlas.workflow.events"
	SubjectWorkflowDeadLetter = "atlas.workflow.deadletter"
)

func TaskAssignmentSubject(workerID string) string {
	if workerID == "" {
		return SubjectTaskAssignments
	}
	return SubjectTaskAssignments + "." + workerID
}

func TaskQueueSubject(priority domain.TaskPriority) string {
	switch priority {
	case domain.TaskPriorityHigh:
		return SubjectTasksHigh
	case domain.TaskPriorityLow:
		return SubjectTasksLow
	default:
		return SubjectTasksNormal
	}
}
