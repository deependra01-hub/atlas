# AtlasFlow

AtlasFlow is a distributed workflow orchestration platform built as a backend and systems-engineering portfolio project.

It demonstrates how to model workflow state durably, coordinate workers, recover from timeouts, and keep execution history inspectable through SQL instead of hidden in memory.

## What it does

- defines workflows as DAGs of dependent tasks
- persists workflow definitions, executions, task state, and events in CockroachDB
- assigns ready work to workers through a scheduler
- uses NATS JetStream for durable notifications and wake-ups
- recovers timed-out work with retry scheduling
- records exhausted failures in dead-letter tables for later inspection
- exposes a REST API for creating workflows and inspecting execution state

## Project Status

AtlasFlow is currently in the Phase 1 foundation stage.

Implemented so far:

- Go module and service scaffolding
- shared configuration loading and structured logging
- health-checkable service entrypoints
- automatic CockroachDB bootstrap and migrations
- API, workflow engine, scheduler, and worker entrypoints
- durable task assignment and worker wake-up notifications
- retry scheduling and dead-letter handling
- architecture and messaging documentation

## Architecture

The service split is intentionally simple:

- `cmd/api` exposes the public REST surface
- `cmd/workflow-engine` reconciles execution state and recovery
- `cmd/scheduler` assigns runnable work to available workers
- `cmd/worker` claims assigned tasks and executes them

Supporting packages live under:

- `internal/api`
- `internal/app`
- `internal/bootstrap`
- `internal/config`
- `internal/domain`
- `internal/messaging`
- `internal/schedulerdaemon`
- `internal/storage`
- `internal/workflow`
- `internal/workflowengine`
- `internal/workerdaemon`

## Requirements

- Go 1.22+
- CockroachDB 24.x if you want the durable backend
- NATS JetStream
- etcd
- Docker Desktop is the easiest way to run the full stack locally

If Docker is not available, you can still run the API in memory mode with no database configured.

## Quick Start

### Full stack with Docker Compose

```powershell
docker compose up --build
```

This starts CockroachDB, NATS JetStream, etcd, Jaeger, migrations, API, workflow engine, scheduler, and worker services.

Useful URLs:

- API: http://localhost:8080
- Workflow engine: http://localhost:8081
- Scheduler: http://localhost:8082
- Worker 1: http://localhost:8083
- Worker 2: http://localhost:8084
- Jaeger: http://localhost:16686

### API-only without Docker

If Go is installed and you just want to exercise the HTTP API in memory mode:

```powershell
go run .\cmd\api
```

Then check:

```powershell
Invoke-WebRequest http://localhost:8080/health/live
Invoke-WebRequest http://localhost:8080/health/ready
```

## Testing and Development

```powershell
go test ./...
go test -race ./...
go build ./cmd/...
```

If you prefer Make:

```powershell
make test
make build
make compose-up
```

## API Surface

The API is documented in [docs/api.md](docs/api.md).

Main endpoints:

- `POST /api/v1/workflows`
- `GET /api/v1/workflows`
- `GET /api/v1/workflows/{workflowID}`
- `POST /api/v1/workflows/{workflowID}/executions`
- `GET /api/v1/executions/{executionID}`
- `GET /api/v1/executions/{executionID}/tasks`
- `GET /api/v1/executions/{executionID}/events`
- `POST /api/v1/executions/{executionID}/cancel`
- `GET /api/v1/workers`
- `GET /api/v1/system/health`
- `GET /health/live`
- `GET /health/ready`

## Messaging and Data Model

- JetStream subjects: [docs/messaging.md](docs/messaging.md)
- CockroachDB schema: [docs/database.md](docs/database.md)
- Architecture overview: [docs/architecture.md](docs/architecture.md)

Core durable tables:

- `workflow_definitions`
- `workflow_nodes`
- `workflow_executions`
- `task_executions`
- `workflow_events`
- `workers`
- `dead_letters`

## Repository Layout

```text
atlasflow/
  cmd/
    api/
    workflow-engine/
    scheduler/
    worker/
    migrate/
  docs/
  internal/
  migrations/
  proto/
```

## Implementation Notes

- CockroachDB is the source of truth for workflow and task state.
- The scheduler publishes worker-specific wake-up notifications after assignment.
- The worker claims its own assigned tasks from the database before executing.
- The workflow reconciler promotes retryable tasks and marks exhausted failures as dead letters.
- Retry policy is validated when workflows are defined and applied again during execution recovery.

## How to Run the Full System Later

Once Docker is available, the recommended local flow is:

1. start the stack with `docker compose up --build`
2. create a workflow through the API
3. start an execution
4. watch the scheduler and worker logs
5. inspect the execution history and dead letters in CockroachDB

## License

See [LICENSE](LICENSE).
