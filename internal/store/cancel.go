package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/Satvik-Roy/crucible/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// CancelRun atomically cancels a pending or running run and all its non-terminal tasks under strict
// global lock ordering (runs FOR UPDATE -> tasks ORDER BY id ASC FOR UPDATE), increments lease_epoch
// on every cancelled task to fence in-flight workers, and emits pg_notify('crucible_cancel', runID).
// Calling CancelRun on an already cancelled run succeeds idempotently with AlreadyCancelled=true.
// Calling CancelRun on a succeeded or failed run returns domain.ErrInvalidTransition.
func (s *Store) CancelRun(ctx context.Context, runID uuid.UUID) (*domain.CancelRunResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin cancel run tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var status string
	err = tx.QueryRow(ctx, `
		SELECT status
		FROM runs
		WHERE id = $1
		FOR UPDATE
	`, runID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock run %s for cancel: %w", runID, err)
	}

	if status == domain.RunStatusCancelled {
		return &domain.CancelRunResult{
			RunID:            runID,
			CancelledTasks:   0,
			AlreadyCancelled: true,
		}, nil
	}
	if status == domain.RunStatusSucceeded || status == domain.RunStatusFailed {
		return nil, fmt.Errorf("%w: cannot cancel run %s in terminal status %q",
			domain.ErrInvalidTransition, runID, status)
	}

	rows, err := tx.Query(ctx, `
		SELECT id
		FROM tasks
		WHERE run_id = $1
		  AND state IN ('pending', 'ready', 'running')
		ORDER BY id ASC
		FOR UPDATE
	`, runID)
	if err != nil {
		return nil, fmt.Errorf("lock non-terminal tasks for run %s: %w", runID, err)
	}

	taskIDs := make([]uuid.UUID, 0)
	for rows.Next() {
		var tid uuid.UUID
		if err := rows.Scan(&tid); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan task id for cancel run %s: %w", runID, err)
		}
		taskIDs = append(taskIDs, tid)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate tasks for cancel run %s: %w", runID, err)
	}
	rows.Close()

	if len(taskIDs) > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET state = 'cancelled',
			    worker_id = NULL,
			    lease_expires_at = NULL,
			    lease_epoch = lease_epoch + 1,
			    error_message = 'cancelled by operator',
			    finished_at = GREATEST(clock_timestamp(), COALESCE(container_started_at, claimed_at, clock_timestamp())),
			    updated_at = NOW()
			WHERE id = ANY($1)
		`, taskIDs); err != nil {
			return nil, fmt.Errorf("mark tasks cancelled for run %s: %w", runID, err)
		}
	}

	if _, err := tx.Exec(ctx, `
		UPDATE runs
		SET status = 'cancelled',
		    finished_at = NOW(),
		    updated_at = NOW()
		WHERE id = $1
	`, runID); err != nil {
		return nil, fmt.Errorf("mark run %s cancelled: %w", runID, err)
	}

	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, cancelNotifyChannel, runID.String()); err != nil {
		return nil, fmt.Errorf("pg_notify %s for run %s: %w", cancelNotifyChannel, runID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit cancel run tx: %w", err)
	}

	return &domain.CancelRunResult{
		RunID:            runID,
		CancelledTasks:   len(taskIDs),
		AlreadyCancelled: false,
	}, nil
}
