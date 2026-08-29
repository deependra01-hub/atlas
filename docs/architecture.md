# AtlasFlow Architecture

AtlasFlow is a distributed workflow orchestration platform built to demonstrate core backend and systems engineering concerns:

- explicit workflow DAG validation
- durable workflow and task state
- at-least-once task delivery
- worker coordination with etcd leases
- durable event transport with NATS JetStream
- transactional persistence in CockroachDB
- structured logs, metrics, and distributed tracing

This document defines the target design and the Phase 1 foundation that is now scaffolded in the repository.

## 1. Proposed Service Boundaries

```mermaid
flowchart LR
  Client["Client / SDK"] --> API["API Service"]
  API --> Engine["Workflow Engine"]
  Engine --> DB[("CockroachDB")]
  Engine --> ETCD[("etcd")]
  Engine --> NATS[("NATS JetStream")]
  Scheduler["Scheduler"] --> NATS
  Worker["Worker"] --> NATS
  Worker --> ETCD
  API --> Trace["OpenTelemetry / Jaeger"]
  Engine --> Trace
  Scheduler --> Trace
  Worker --> Trace
```

### API Service

- Exposes REST endpoints for workflow registration, execution start, cancellation, history, and worker/system inspection.
- Validates input and persists control-plane requests through the repository layer, with the workflow engine and gRPC contracts planned for deeper orchestration phases.
- Streams execution updates to clients.

### Workflow Engine

- Owns workflow definitions, workflow execution state, task execution state, and event history.
- Evaluates DAG dependencies and advances tasks between states.
- Persists all durable state in CockroachDB.
- Emits workflow and task events to NATS JetStream.

### Scheduler

- Receives runnable tasks and chooses an eligible worker using a pluggable strategy.
- Enforces priorities, resource compatibility, and backpressure.
- Publishes task assignments and recovery decisions.
- Emits worker-specific JetStream wake-up notifications after durable task assignment.

### Worker

- Registers itself with etcd using a lease-backed identity.
- Uses JetStream assignment notifications to wake up, claims assigned tasks from CockroachDB, executes them with bounded concurrency, and reports task completion or failure.
- Drains gracefully on shutdown.

## 2. Repository Structure

Target layout:

```text
atlasflow/
  cmd/
    api/
    workflow-engine/
    scheduler/
    worker/
  internal/
    app/
    config/
    domain/
    logging/
    storage/
  proto/
    workflow.proto
    scheduler.proto
    worker.proto
  migrations/
  docs/
  docker-compose.yml
  Dockerfile
  Makefile
  README.md
  .env.example
```

The current repository has been scaffolded to match this shape, and the scheduler/worker/database loop now implements a first durable slice of the execution path, including timeout recovery and retry promotion.

## 3. Database Schema

CockroachDB is the durable source of truth.

### Core tables

- `workflow_definitions`
- `workflow_nodes`
- `workflow_executions`
- `task_executions`
- `workflow_events`
- `workers`
- `dead_letters`

### Design notes

- Workflow definitions are versioned.
- Execution tables store state transitions and timestamps, not just current status.
- Task execution rows are the concurrency-safe unit for idempotent updates.
- `task_executions.next_attempt_at` marks when a retry becomes runnable again.
- Event history is append-only.
- Dead-letter records preserve the original payload and failure metadata for recovery or inspection.

### Initial migration shape

The Phase 1 migration seeds the schema for the entities above, and the bootstrap runner applies it automatically during Compose startup even though higher-level orchestration logic is only partially wired up.

## 4. NATS JetStream Subjects

Planned subject taxonomy:

```text
atlas.tasks.high
atlas.tasks.normal
atlas.tasks.low
atlas.task.started
atlas.task.completed
atlas.task.failed
atlas.task.retry
atlas.worker.registered
atlas.worker.failed
atlas.workflow.events
atlas.workflow.deadletter
```

### Messaging rules

- Task delivery is at-least-once.
- Consumers use explicit acknowledgements.
- Delivery attempts are tracked.
- Duplicate events must be ignored by durable state transitions.
- Retry scheduling and dead-lettering are emitted as explicit workflow events rather than hidden side effects.

## 5. gRPC Contracts

The internal control plane will use gRPC for low-latency service-to-service calls.

### WorkflowService

- `CreateWorkflow`
- `GetWorkflow`
- `StartWorkflow`
- `GetExecution`
- `CancelExecution`

### SchedulerService

- `ScheduleTask`
- `GetSchedulerStatus`

### WorkerService

- `RegisterWorker`
- `Heartbeat`
- `ExecuteTask`
- `CancelTask`

The proto files in `proto/` are scaffolding for these contracts and will be expanded as the execution engine lands.

## 6. etcd Key Structure

etcd is used for coordination, not durable workflow storage.

```text
/atlasflow/workers/{worker_id}
/atlasflow/workers/{worker_id}/heartbeat
/atlasflow/workers/{worker_id}/capacity
/atlasflow/scheduler/leader
/atlasflow/executions/{execution_id}/locks
/atlasflow/recovery/{task_execution_id}
```

### Coordination responsibilities

- worker identity and lease tracking
- worker liveness
- optional leader election for the scheduler
- temporary recovery locks

## 7. Workflow State Machine

```mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> RUNNING
  RUNNING --> COMPLETED
  RUNNING --> FAILED
  RUNNING --> CANCELLED
  PENDING --> CANCELLED
  FAILED --> CANCELLED
  RUNNING --> PAUSED
  PAUSED --> RUNNING
```

### Notes

- Workflow state changes are persisted.
- Terminal states are `COMPLETED`, `FAILED`, and `CANCELLED`.
- Recovery after restart is driven from durable state, not memory.

## 8. Task State Machine

```mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> READY
  READY --> QUEUED
  QUEUED --> ASSIGNED
  ASSIGNED --> RUNNING
  RUNNING --> SUCCEEDED
  RUNNING --> FAILED
  FAILED --> RETRY_WAITING
  RETRY_WAITING --> READY
  RUNNING --> TIMED_OUT
  PENDING --> CANCELLED
  READY --> CANCELLED
  QUEUED --> CANCELLED
  ASSIGNED --> CANCELLED
  RUNNING --> CANCELLED
  RETRY_WAITING --> CANCELLED
```

### Notes

- `RUNNING` tasks are guarded by execution IDs and state checks to prevent duplicate completion writes.
- `FAILED` and `TIMED_OUT` can move to `RETRY_WAITING` when retry policy permits.
- `TIMED_OUT` behaves like a failure outcome with timeout-specific metadata.

## 9. Basic Execution Lifecycle

1. Client submits a workflow definition.
2. API validates the DAG and persists the definition.
3. Client starts a workflow execution.
4. Workflow engine creates task executions for root nodes.
5. Root tasks transition to `READY`.
6. Scheduler selects workers, persists the assignment, and emits a JetStream wake-up notification.
7. Worker wakes up, claims its assigned task from CockroachDB, and executes it.
8. Worker emits task completion, retry scheduling, or final failure and the database state advances.
9. Workflow engine reconciliation keeps long-running and timed-out executions consistent, including retry scheduling and dead-letter persistence.
10. Dependent nodes become `READY` when all prerequisites complete.
11. Workflow finishes when all tasks succeed or the workflow is cancelled, failed, or exhausted by retry policy.

## 10. Phase 1 Implementation Plan

Phase 1 is the foundation that is now in progress:

1. initialize the Go module
2. scaffold the repository structure
3. add shared configuration loading
4. add structured logging
5. create health-checkable service entrypoints
6. add Docker Compose dependencies for CockroachDB, NATS JetStream, etcd, and Jaeger
7. add automatic CockroachDB schema bootstrap
8. wire a first scheduler/worker execution loop
9. define proto contracts and domain state constants
10. document the target architecture before layering the orchestration logic

The next phases will add DAG evaluation, persistence, gRPC service implementations, JetStream dispatch, worker execution, recovery, and observability.
