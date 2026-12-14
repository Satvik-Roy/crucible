ALTER TABLE runs
    DROP CONSTRAINT IF EXISTS runs_status_check;

ALTER TABLE runs
    ADD CONSTRAINT runs_status_check
        CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'cancelled'));

ALTER TABLE tasks
    DROP CONSTRAINT IF EXISTS tasks_state_check;

ALTER TABLE tasks
    ADD CONSTRAINT tasks_state_check
        CHECK (state IN ('pending', 'ready', 'running', 'succeeded', 'failed', 'dead_letter', 'cancelled'));
