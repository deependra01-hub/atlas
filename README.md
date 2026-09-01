# AtlasFlow

AtlasFlow is a Go-based workflow orchestration platform with a REST API, durable execution state, a scheduler, and worker processes. It is built to keep workflow history inspectable in SQL instead of hidden in memory.

## What it does

- defines workflows as DAGs of dependent tasks
- persists workflows, executions, task state, and events in CockroachDB
- assigns runnable work to workers through a scheduler
- uses NATS JetStream for durable wake-up notifications
- retries timed-out work and records exhausted failures for inspection

## Repository Layout

```text
atlas/
├── cmd/
├── docs/
├── internal/
├── migrations/
├── proto/
├── docker-compose.yml
└── README.md
```

## Services

- `cmd/api` exposes the REST API
- `cmd/workflow-engine` reconciles execution state and recovery
- `cmd/scheduler` assigns work to available workers
- `cmd/worker` claims and executes tasks

## Requirements

- Go 1.22+
- CockroachDB 24.x
- NATS JetStream
- etcd
- Docker Desktop for the full local stack

If you do not want to run the full stack, the API can also run in memory mode without a database.

## Quick Start

### Full stack

```powershell
docker compose up --build
```

Useful URLs:

- API: http://localhost:8080
- Workflow engine: http://localhost:8081
- Scheduler: http://localhost:8082
- Worker 1: http://localhost:8083
- Worker 2: http://localhost:8084
- Jaeger: http://localhost:16686

### API only

```powershell
go run .\cmd\api
```

Then check the health endpoints:

```powershell
Invoke-WebRequest http://localhost:8080/health/live
Invoke-WebRequest http://localhost:8080/health/ready
```

## Testing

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

Common endpoints:

- `POST /api/v1/workflows`
- `GET /api/v1/workflows`
- `GET /api/v1/workflows/{workflowID}`
- `POST /api/v1/workflows/{workflowID}/executions`
- `GET /api/v1/executions/{executionID}`
- `GET /api/v1/executions/{executionID}/tasks`
- `GET /api/v1/executions/{executionID}/events`
- `POST /api/v1/executions/{executionID}/cancel`
- `GET /api/v1/workers`
- `GET /health/live`
- `GET /health/ready`

## Data Model and Messaging

- JetStream subjects: [docs/messaging.md](docs/messaging.md)
- CockroachDB schema: [docs/database.md](docs/database.md)
- Architecture overview: [docs/architecture.md](docs/architecture.md)

Core tables:

- `workflow_definitions`
- `workflow_nodes`
- `workflow_executions`
- `task_executions`
- `workflow_events`
- `workers`
- `dead_letters`

## Notes

- CockroachDB is the source of truth for workflow state.
- The scheduler publishes wake-up notifications after assignment.
- Workers claim their own tasks before executing them.
- Retry policy is validated when workflows are defined and again during recovery.
- Dead-letter rows are kept for tasks that exhaust retries.
