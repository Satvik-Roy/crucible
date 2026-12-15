package store

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/Satvik-Roy/crucible/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type expiredTask struct {
	id          uuid.UUID
	attempt     int32
	maxAttempts int32
}

// ReapExpiredLeases finds up to batchSize candidate expired running tasks without locking,
// groups them by sorted unique run_ids, and per run locks the parent run with FOR UPDATE SKIP LOCKED
// before re-checking and updating expired running tasks in ORDER BY id ASC FOR UPDATE.
func (s *Store) ReapExpiredLeases(ctx context.Context, batchSize int) (int, error) {
	if batchSize <= 0 {
		batchSize = 100
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, run_id
		FROM tasks
		WHERE state = 'running'
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at <= NOW()
		ORDER BY id ASC
		LIMIT $1
	`, batchSize)
	if err != nil {
		return 0, fmt.Errorf("query candidate expired task leases: %w", err)
	}

	candidatesByRun := make(map[uuid.UUID][]uuid.UUID)
	runIDs := make([]uuid.UUID, 0)
	for rows.Next() {
		var taskID, runID uuid.UUID
		if err := rows.Scan(&taskID, &runID); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan candidate expired task: %w", err)
		}
		if _, exists := candidatesByRun[runID]; !exists {
			runIDs = append(runIDs, runID)
		}
		candidatesByRun[runID] = append(candidatesByRun[runID], taskID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate candidate expired tasks: %w", err)
	}
	rows.Close()

	if len(runIDs) == 0 {
		return 0, nil
	}

	sort.Slice(runIDs, func(i, j int) bool {
		return runIDs[i].String() < runIDs[j].String()
	})

	totalReaped := 0
	for _, runID := range runIDs {
		reaped, err := s.reapRunExpiredLeases(ctx, runID, candidatesByRun[runID])
		if err != nil {
			return totalReaped, err
		}
		totalReaped += reaped
	}
	return totalReaped, nil
}

func (s *Store) reapRunExpiredLeases(ctx context.Context, runID uuid.UUID, candidateTaskIDs []uuid.UUID) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin reap run %s leases tx: %w", runID, err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	// Lock parent run first with SKIP LOCKED so concurrent CancelRun / completion transactions
	// never block or deadlock the reaper.
	var runStatus string
	err = tx.QueryRow(ctx, `
		SELECT status
		FROM runs
		WHERE id = $1
		FOR UPDATE SKIP LOCKED
	`, runID).Scan(&runStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("lock run %s for reap: %w", runID, err)
	}
	if runStatus == domain.RunStatusCancelled {
		return 0, nil
	}

	rows, err := tx.Query(ctx, `
		SELECT id, attempt, max_attempts
		FROM tasks
		WHERE run_id = $1
		  AND id = ANY($2)
		  AND state = 'running'
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at <= NOW()
		ORDER BY id ASC
		FOR UPDATE
	`, runID, candidateTaskIDs)
	if err != nil {
		return 0, fmt.Errorf("lock expired tasks for run %s: %w", runID, err)
	}

	expired := make([]expiredTask, 0)
	for rows.Next() {
		var et expiredTask
		if err := rows.Scan(&et.id, &et.attempt, &et.maxAttempts); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan expired task for run %s: %w", runID, err)
		}
		expired = append(expired, et)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate expired tasks for run %s: %w", runID, err)
	}
	rows.Close()

	if len(expired) == 0 {
		return 0, nil
	}

	deadLetterIDs := make([]uuid.UUID, 0)
	retriedCount := 0

	for _, et := range expired {
		if et.attempt < et.maxAttempts {
			backoffMs := s.backoffMillis(et.attempt)
			if _, err := tx.Exec(ctx, `
				UPDATE tasks
				SET state = 'ready',
				    worker_id = NULL,
				    lease_expires_at = NULL,
				    claimed_at = NULL,
				    container_started_at = NULL,
				    lease_epoch = lease_epoch + 1,
				    available_at = NOW() + ($2 * INTERVAL '1 millisecond'),
				    error_message = 'lease expired',
				    updated_at = NOW()
				WHERE id = $1
			`, et.id, backoffMs); err != nil {
				return 0, fmt.Errorf("reap retryable task %s: %w", et.id, err)
			}
			retriedCount++
		} else {
			if _, err := tx.Exec(ctx, `
				UPDATE tasks
				SET state = 'dead_letter',
				    worker_id = NULL,
				    lease_expires_at = NULL,
				    lease_epoch = lease_epoch + 1,
				    error_message = 'lease expired',
				    finished_at = GREATEST(clock_timestamp(), COALESCE(container_started_at, claimed_at, clock_timestamp())),
				    updated_at = NOW()
				WHERE id = $1
			`, et.id); err != nil {
				return 0, fmt.Errorf("reap exhausted task %s: %w", et.id, err)
			}
			deadLetterIDs = append(deadLetterIDs, et.id)
		}
	}

	if len(deadLetterIDs) > 0 {
		if err := cascadeFailedDescendantsTx(ctx, tx, deadLetterIDs, "upstream task lease expired and dead-lettered"); err != nil {
			return 0, err
		}
	}

	if err := evaluateAndUpdateRunStatusTx(ctx, tx, runID); err != nil {
		return 0, err
	}

	if retriedCount > 0 {
		if err := notifyTasksReadyTx(ctx, tx); err != nil {
			return 0, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit reap run %s leases tx: %w", runID, err)
	}

	return len(expired), nil
}
