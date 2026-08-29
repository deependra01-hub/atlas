# AtlasFlow Database

CockroachDB is the durable source of truth for AtlasFlow workflow definitions, workflow executions, task executions, workflow events, worker metadata, and dead letters.

## Why CockroachDB

- SQL transactions fit the engine's state-transition requirements.
- Distributed consistency is more important than single-node simplicity.
- The workflow engine needs atomic updates for duplicate-event handling and recovery.
- The schema can be queried directly for history and debugging without an extra storage system.

## Core tables

- `workflow_definitions`
- `workflow_nodes`
- `workflow_executions`
- `task_executions`
- `workflow_events`
- `workers`
- `dead_letters`

## Schema notes

- `workflow_nodes.position` preserves DAG order during reconstruction.
- `workflow_nodes.dependency_ids` stores dependency lists as JSON for portability.
- `task_executions.created_at` is used for deterministic ordering.
- `task_executions.next_attempt_at` marks retry scheduling for timed-out tasks.
- `workflow_events` is append-only and includes nullable task references.
- Indexes support lookup by workflow definition, workflow execution, worker status, and event history.

## Repository layer

The Cockroach repository in `internal/storage/cockroach` performs transactional operations for:

- creating workflow definitions
- loading workflow definitions with node reconstruction
- starting workflow executions
- loading execution state
- listing task executions and events
- cancelling running executions

The API service now switches to CockroachDB automatically when `DATABASE_URL` is present. For local Compose runs, the `migrate` service applies the schema before the application services start.
The worker runtime now uses the same schema directly to claim ready tasks, mark them complete, and unlock dependent work. The workflow reconciler uses the same tables to promote retryable tasks and record dead letters when retry policy is exhausted.

## Bootstrap flow

- the bootstrap runner creates the target database if it does not already exist
- migrations are applied in filename order from `migrations/*.up.sql`
- applied versions are tracked in `schema_migrations`
- reruns skip already-applied migrations and are safe for repeated startup attempts

## Transaction model

- definition creation runs in a single transaction
- execution creation writes the execution row, task rows, and initial events atomically
- cancellation updates execution and task rows together
- duplicate handling must rely on affected rows or status checks, not blind overwrites
