package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/Satvik-Roy/crucible/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ReplayDeadLetterTask atomically resets a dead_letter task to ready, clears stale execution fields
// (including output_truncated = FALSE), increments lease_epoch, bumps max_attempts when attempt >= max_attempts,
// locks the parent run row FOR UPDATE before resetting downstream failed descendants to pending,
// sets the parent run back to running with finished_at = NULL, and emits pg_notify('crucible_tasks', ”).
func (s *Store) ReplayDeadLetterTask(ctx context.Context, taskID uuid.UUID) (*domain.Task, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin replay dead-letter task tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var runID uuid.UUID
	err = tx.QueryRow(ctx, `SELECT run_id FROM tasks WHERE id = $1`, taskID).Scan(&runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lookup run_id for task %s: %w", taskID, err)
	}

	// Acquire parent run lock BEFORE locking tasks so strict global runs -> tasks order holds.
	var runStatus string
	err = tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1 FOR UPDATE`, runID).Scan(&runStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock parent run %s for replay: %w", runID, err)
	}
	if runStatus == domain.RunStatusCancelled {
		return nil, fmt.Errorf("%w: cannot replay task %s in cancelled run %s",
			domain.ErrInvalidTransition, taskID, runID)
	}

	var state string
	var attempt, maxAttempts int32
	err = tx.QueryRow(ctx, `
		SELECT state, attempt, max_attempts
		FROM tasks
		WHERE id = $1
		FOR UPDATE
	`, taskID).Scan(&state, &attempt, &maxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock dead-letter task %s: %w", taskID, err)
	}
	if state != domain.TaskStatusDeadLetter {
		return nil, fmt.Errorf("%w: task %s is in state %q, expected %q",
			domain.ErrInvalidTransition, taskID, state, domain.TaskStatusDeadLetter)
	}

	newMaxAttempts := maxAttempts
	if attempt >= maxAttempts {
		newMaxAttempts = attempt + 1
	}

	task, err := scanTask(tx.QueryRow(ctx, `
		UPDATE tasks
		SET state = 'ready',
		    worker_id = NULL,
		    lease_expires_at = NULL,
		    claimed_at = NULL,
		    container_started_at = NULL,
		    exit_code = NULL,
		    error_message = NULL,
		    finished_at = NULL,
		    output_truncated = FALSE,
		    available_at = NOW(),
		    max_attempts = $2,
		    lease_epoch = lease_epoch + 1,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING id, run_id, task_key, name, runtime, image, command, env,
		          cpu_millicores, memory_mb, pids_limit, timeout_seconds,
		          network_disabled, state, attempt, max_attempts, lease_epoch,
		          worker_id, lease_expires_at, available_at, claimed_at,
		          container_started_at, exit_code, error_message, output_truncated,
		          created_at, started_at, finished_at, updated_at
	`, taskID, newMaxAttempts))
	if err != nil {
		return nil, fmt.Errorf("reset dead-letter task %s: %w", taskID, err)
	}

	descRows, err := tx.Query(ctx, `
		WITH RECURSIVE descendants AS (
			SELECT child_task_id AS id
			FROM task_edges
			WHERE parent_task_id = $1
			UNION
			SELECT e.child_task_id AS id
			FROM task_edges e
			JOIN descendants d ON e.parent_task_id = d.id
		)
		SELECT t.id
		FROM tasks t
		JOIN descendants d ON d.id = t.id
		WHERE t.state = 'failed'
		ORDER BY t.id ASC
		FOR UPDATE OF t
	`, taskID)
	if err != nil {
		return nil, fmt.Errorf("lock failed descendants of task %s: %w", taskID, err)
	}

	descendantIDs := make([]uuid.UUID, 0)
	for descRows.Next() {
		var id uuid.UUID
		if err := descRows.Scan(&id); err != nil {
			descRows.Close()
			return nil, fmt.Errorf("scan failed descendant id: %w", err)
		}
		descendantIDs = append(descendantIDs, id)
	}
	if err := descRows.Err(); err != nil {
		descRows.Close()
		return nil, fmt.Errorf("iterate failed descendant ids: %w", err)
	}
	descRows.Close()

	if len(descendantIDs) > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET state = 'pending',
			    worker_id = NULL,
			    lease_expires_at = NULL,
			    claimed_at = NULL,
			    container_started_at = NULL,
			    exit_code = NULL,
			    error_message = NULL,
			    finished_at = NULL,
			    output_truncated = FALSE,
			    updated_at = NOW()
			WHERE id = ANY($1)
		`, descendantIDs); err != nil {
			return nil, fmt.Errorf("reset failed descendants to pending: %w", err)
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE runs
		SET status = 'running',
		    finished_at = NULL,
		    updated_at = NOW()
		WHERE id = $1
	`, runID); err != nil {
		return nil, fmt.Errorf("set parent run %s running: %w", runID, err)
	}

	if err := notifyTasksReadyTx(ctx, tx); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit replay dead-letter task tx: %w", err)
	}

	return &task, nil
}
