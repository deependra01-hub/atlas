package messaging

import (
	"context"
	"testing"

	"atlasflow/internal/domain"
)

func TestTaskQueueSubject(t *testing.T) {
	if got := TaskQueueSubject(domain.TaskPriorityHigh); got != SubjectTasksHigh {
		t.Fatalf("unexpected high priority subject: %s", got)
	}
	if got := TaskQueueSubject(domain.TaskPriorityLow); got != SubjectTasksLow {
		t.Fatalf("unexpected low priority subject: %s", got)
	}
	if got := TaskQueueSubject(domain.TaskPriorityNormal); got != SubjectTasksNormal {
		t.Fatalf("unexpected normal priority subject: %s", got)
	}
}

func TestTaskAssignmentSubject(t *testing.T) {
	if got := TaskAssignmentSubject("worker-1"); got != SubjectTaskAssignments+".worker-1" {
		t.Fatalf("unexpected assignment subject: %s", got)
	}
	if got := TaskAssignmentSubject(""); got != SubjectTaskAssignments {
		t.Fatalf("unexpected empty-worker assignment subject: %s", got)
	}
}

func TestEnvelopeRoundTrip(t *testing.T) {
	env, err := NewEnvelope(SubjectWorkflowEvents, EventTypeWorkflowStarted, map[string]any{
		"workflow_execution_id": "we-1",
	})
	if err != nil {
		t.Fatalf("NewEnvelope() returned error: %v", err)
	}
	data, err := env.Bytes()
	if err != nil {
		t.Fatalf("Bytes() returned error: %v", err)
	}
	decoded, err := DecodeEnvelope(data)
	if err != nil {
		t.Fatalf("DecodeEnvelope() returned error: %v", err)
	}
	if decoded.Subject != env.Subject || decoded.EventType != env.EventType {
		t.Fatalf("unexpected round-trip envelope: %#v", decoded)
	}
}

func TestMemoryPublisherRecordsMessages(t *testing.T) {
	pub := NewMemoryPublisher()
	if err := pub.Publish(context.Background(), SubjectWorkflowEvents, []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("Publish() returned error: %v", err)
	}
	msgs := pub.Messages(SubjectWorkflowEvents)
	if len(msgs) != 1 {
		t.Fatalf("unexpected message count: %d", len(msgs))
	}
}
