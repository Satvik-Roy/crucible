CREATE TABLE IF NOT EXISTS runs (
    id UUID PRIMARY KEY,
    name TEXT NOT NULL,
    idempotency_key TEXT,
    request_hash TEXT,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'cancelled')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_runs_idempotency_key
    ON runs (idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_runs_created_at
    ON runs (created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS tasks (
    id UUID PRIMARY KEY,
    run_id UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    task_key TEXT NOT NULL,
    name TEXT NOT NULL,
    image TEXT NOT NULL,
    command TEXT[] NOT NULL DEFAULT '{}',
    env JSONB NOT NULL DEFAULT '{}'::jsonb,
    cpu_millicores INTEGER NOT NULL,
    memory_mb INTEGER NOT NULL,
    pids_limit INTEGER NOT NULL,
    timeout_seconds INTEGER NOT NULL,
    network_disabled BOOLEAN NOT NULL DEFAULT TRUE,
    state TEXT NOT NULL
        CHECK (state IN ('pending', 'ready', 'running', 'succeeded', 'failed', 'dead_letter')),
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 1,
    lease_epoch BIGINT NOT NULL DEFAULT 0,
    worker_id TEXT,
    lease_expires_at TIMESTAMPTZ,
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    exit_code INTEGER,
    error_message TEXT,
    output_truncated BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, task_key)
);

CREATE INDEX IF NOT EXISTS idx_tasks_run_id
    ON tasks (run_id);

CREATE INDEX IF NOT EXISTS idx_tasks_ready_dispatch
    ON tasks (available_at ASC, created_at ASC, id ASC)
    WHERE state = 'ready';

CREATE INDEX IF NOT EXISTS idx_tasks_running_lease
    ON tasks (lease_expires_at ASC, id ASC)
    WHERE state = 'running';

CREATE TABLE IF NOT EXISTS task_edges (
    run_id UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    parent_task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    child_task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    PRIMARY KEY (parent_task_id, child_task_id),
    CHECK (parent_task_id <> child_task_id)
);

CREATE INDEX IF NOT EXISTS idx_task_edges_child
    ON task_edges (child_task_id, parent_task_id);

CREATE INDEX IF NOT EXISTS idx_task_edges_run_id
    ON task_edges (run_id);

CREATE TABLE IF NOT EXISTS task_logs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id UUID NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL,
    stream TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'system')),
    chunk TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_task_logs_cursor
    ON task_logs (task_id, id ASC);

CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY,
    hostname TEXT NOT NULL DEFAULT '',
    runtime TEXT NOT NULL DEFAULT 'docker',
    status TEXT NOT NULL DEFAULT 'active'
        CHECK (status IN ('active', 'draining', 'offline')),
    concurrency INTEGER NOT NULL DEFAULT 1,
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
