CREATE TABLE IF NOT EXISTS workflow_definitions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name STRING NOT NULL,
    version INT NOT NULL,
    description STRING NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (name, version)
);

CREATE TABLE IF NOT EXISTS workflow_nodes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_id UUID NOT NULL REFERENCES workflow_definitions (id) ON DELETE CASCADE,
    position INT NOT NULL,
    task_id STRING NOT NULL,
    task_type STRING NOT NULL,
    dependency_ids JSONB NOT NULL DEFAULT '[]'::JSONB,
    timeout_seconds INT NOT NULL DEFAULT 0,
    retry_policy JSONB NOT NULL DEFAULT '{}'::JSONB,
    priority STRING NOT NULL DEFAULT 'NORMAL',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (workflow_id, task_id),
    UNIQUE (workflow_id, position)
);

CREATE TABLE IF NOT EXISTS workflow_executions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_definition_id UUID NOT NULL REFERENCES workflow_definitions (id) ON DELETE RESTRICT,
    status STRING NOT NULL,
    input JSONB NOT NULL DEFAULT '{}'::JSONB,
    output JSONB NOT NULL DEFAULT '{}'::JSONB,
    started_at TIMESTAMPTZ NULL,
    completed_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS task_executions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_execution_id UUID NOT NULL REFERENCES workflow_executions (id) ON DELETE CASCADE,
    node_id UUID NOT NULL REFERENCES workflow_nodes (id) ON DELETE RESTRICT,
    worker_id STRING NOT NULL DEFAULT '',
    attempt INT NOT NULL DEFAULT 1,
    status STRING NOT NULL,
    input JSONB NOT NULL DEFAULT '{}'::JSONB,
    output JSONB NOT NULL DEFAULT '{}'::JSONB,
    error STRING NOT NULL DEFAULT '',
    started_at TIMESTAMPTZ NULL,
    completed_at TIMESTAMPTZ NULL,
    heartbeat_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS workflow_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    workflow_execution_id UUID NOT NULL REFERENCES workflow_executions (id) ON DELETE CASCADE,
    task_execution_id UUID NULL REFERENCES task_executions (id) ON DELETE SET NULL,
    event_type STRING NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS workers (
    id STRING PRIMARY KEY,
    hostname STRING NOT NULL,
    status STRING NOT NULL,
    capacity INT NOT NULL,
    active_tasks INT NOT NULL DEFAULT 0,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dead_letters (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    task_execution_id UUID NOT NULL,
    workflow_execution_id UUID NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::JSONB,
    attempts INT NOT NULL DEFAULT 0,
    final_error STRING NOT NULL DEFAULT '',
    first_attempt_at TIMESTAMPTZ NULL,
    last_attempt_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_workflow_executions_definition_id ON workflow_executions (workflow_definition_id);
CREATE INDEX IF NOT EXISTS idx_task_executions_workflow_execution_id ON task_executions (workflow_execution_id);
CREATE INDEX IF NOT EXISTS idx_workflow_events_execution_id ON workflow_events (workflow_execution_id);
CREATE INDEX IF NOT EXISTS idx_dead_letters_workflow_execution_id ON dead_letters (workflow_execution_id);
CREATE INDEX IF NOT EXISTS idx_workers_status ON workers (status);
