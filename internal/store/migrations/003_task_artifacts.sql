CREATE TABLE IF NOT EXISTS task_artifacts (
    task_id UUID PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    run_id UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    task_key TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt >= 1),
    lease_epoch BIGINT NOT NULL CHECK (lease_epoch >= 1),
    sha256_hex TEXT NOT NULL CHECK (char_length(sha256_hex) = 64),
    size_bytes INTEGER NOT NULL CHECK (size_bytes >= 1 AND size_bytes <= 65536),
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_task_artifacts_run_id
    ON task_artifacts (run_id);
