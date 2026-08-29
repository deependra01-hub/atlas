# AtlasFlow Messaging

AtlasFlow uses NATS JetStream as the durable event and task backbone.

## Subject conventions

```text
atlas.tasks.high
atlas.tasks.normal
atlas.tasks.low
atlas.tasks.assigned.{worker_id}
atlas.task.started
atlas.task.completed
atlas.task.failed
atlas.task.retry
atlas.worker.registered
atlas.worker.failed
atlas.workflow.events
atlas.workflow.deadletter
```

## Message envelope

All durable events are wrapped in a structured JSON envelope with:

- unique event ID
- subject
- event type
- workflow execution ID
- task execution ID
- worker ID
- attempt number
- trace ID
- timestamp
- payload

This gives the engine and scheduler enough context to implement idempotent updates and recovery decisions without relying on implicit message semantics.

## Delivery model

- Delivery is at-least-once.
- Consumers must acknowledge explicitly.
- Duplicate deliveries are expected and should be handled through durable state checks.
- Retry and dead-letter events are separate subjects instead of hidden side effects.
- Worker failures can emit `TASK_RETRY_SCHEDULED` or `TASK_FAILED` events depending on retry policy.
- Reconciler-driven retries publish readiness events when a timed-out task becomes runnable again.
- Exhausted retries are persisted in `dead_letters` and mirrored with workflow failure events.
- Scheduler emits worker-specific assignment notifications on `atlas.tasks.assigned.{worker_id}`.
- Workers use those notifications as wake-up signals and still verify state in CockroachDB before processing.

## JetStream stream

The local stack creates a single `ATLASFLOW` stream bound to the subject set above, including worker-specific assignment subjects under `atlas.tasks.assigned.*`.
