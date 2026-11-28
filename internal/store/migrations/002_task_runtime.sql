ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS runtime TEXT NOT NULL DEFAULT 'docker'
        CHECK (runtime IN ('docker', 'local'));

DROP INDEX IF EXISTS idx_tasks_ready_dispatch;

CREATE INDEX IF NOT EXISTS idx_tasks_ready_dispatch
    ON tasks (runtime, available_at ASC, created_at ASC, id ASC)
    WHERE state = 'ready';
