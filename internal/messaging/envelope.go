package messaging

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type EventType string

const (
	EventTypeWorkflowCreated   EventType = "WORKFLOW_CREATED"
	EventTypeWorkflowStarted   EventType = "WORKFLOW_STARTED"
	EventTypeWorkflowCompleted EventType = "WORKFLOW_COMPLETED"
	EventTypeWorkflowFailed    EventType = "WORKFLOW_FAILED"
	EventTypeWorkflowCancelled EventType = "WORKFLOW_CANCELLED"
	EventTypeTaskReady         EventType = "TASK_READY"
	EventTypeTaskQueued        EventType = "TASK_QUEUED"
	EventTypeTaskAssigned      EventType = "TASK_ASSIGNED"
	EventTypeTaskStarted       EventType = "TASK_STARTED"
	EventTypeTaskSucceeded     EventType = "TASK_SUCCEEDED"
	EventTypeTaskFailed        EventType = "TASK_FAILED"
	EventTypeTaskRetryScheduled EventType = "TASK_RETRY_SCHEDULED"
	EventTypeTaskTimedOut      EventType = "TASK_TIMED_OUT"
	EventTypeWorkerRegistered  EventType = "WORKER_REGISTERED"
	EventTypeWorkerDead        EventType = "WORKER_DEAD"
	EventTypeTaskRecovered     EventType = "TASK_RECOVERED"
)

type Envelope struct {
	ID                  string          `json:"id"`
	Subject             string          `json:"subject"`
	EventType           EventType       `json:"event_type"`
	WorkflowExecutionID string          `json:"workflow_execution_id,omitempty"`
	TaskExecutionID     string          `json:"task_execution_id,omitempty"`
	WorkerID            string          `json:"worker_id,omitempty"`
	Attempt             int             `json:"attempt,omitempty"`
	TraceID             string          `json:"trace_id,omitempty"`
	Timestamp           time.Time       `json:"timestamp"`
	Payload             json.RawMessage `json:"payload,omitempty"`
}

func NewEnvelope(subject string, eventType EventType, payload any) (Envelope, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, fmt.Errorf("marshal envelope payload: %w", err)
	}
	if len(body) == 0 {
		return Envelope{}, errors.New("payload must not be empty")
	}
	return Envelope{
		ID:        newID(),
		Subject:   subject,
		EventType: eventType,
		Timestamp: time.Now().UTC(),
		Payload:   body,
	}, nil
}

func MustEnvelope(subject string, eventType EventType, payload any) Envelope {
	env, err := NewEnvelope(subject, eventType, payload)
	if err != nil {
		panic(err)
	}
	return env
}

func (e Envelope) Bytes() ([]byte, error) {
	return json.Marshal(e)
}

func DecodeEnvelope(data []byte) (Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return Envelope{}, fmt.Errorf("decode envelope: %w", err)
	}
	if env.ID == "" || env.Subject == "" || env.EventType == "" {
		return Envelope{}, errors.New("envelope is missing required fields")
	}
	return env, nil
}

