ALTER TABLE task_executions
    ADD COLUMN IF NOT EXISTS next_attempt_at TIMESTAMPTZ NULL;
