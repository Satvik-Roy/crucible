package store

import (
	"context"
	"fmt"
	"sort"

	"github.com/google/uuid"
)

type expiredTask struct {
	id          uuid.UUID
	runID       uuid.UUID
	attempt     int32
	maxAttempts int32
}

// ReapExpiredLeases finds up to batchSize running tasks whose leases have expired using FOR UPDATE SKIP LOCKED,
// increments lease_epoch on every reaped task, transitions retryable tasks to ready with exponential backoff
// (emitting pg_notify) or exhausted tasks to dead_letter with downstream failed cascade, and updates parent run status under FOR UPDATE lock.
func (s *Store) ReapExpiredLeases(ctx context.Context, batchSize int) (int, error) {
	if batchSize <= 0 {
		batchSize = 100
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin reap expired leases tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	rows, err := tx.Query(ctx, `
		SELECT id, run_id, attempt, max_attempts
		FROM tasks
		WHERE state = 'running'
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at <= NOW()
		ORDER BY id ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, batchSize)
	if err != nil {
		return 0, fmt.Errorf("query expired task leases: %w", err)
	}

	expired := make([]expiredTask, 0)
	for rows.Next() {
		var et expiredTask
		if err := rows.Scan(&et.id, &et.runID, &et.attempt, &et.maxAttempts); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan expired task: %w", err)
		}
		expired = append(expired, et)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate expired tasks: %w", err)
	}
	rows.Close()

	if len(expired) == 0 {
		return 0, nil
	}

	deadLetterIDs := make([]uuid.UUID, 0)
	runSet := make(map[uuid.UUID]struct{})
	retriedCount := 0

	for _, et := range expired {
		runSet[et.runID] = struct{}{}
		if et.attempt < et.maxAttempts {
			backoffMs := s.backoffMillis(et.attempt)
			if _, err := tx.Exec(ctx, `
				UPDATE tasks
				SET state = 'ready',
				    worker_id = NULL,
				    lease_expires_at = NULL,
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
				    finished_at = NOW(),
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

	runIDs := make([]uuid.UUID, 0, len(runSet))
	for runID := range runSet {
		runIDs = append(runIDs, runID)
	}
	sort.Slice(runIDs, func(i, j int) bool {
		return runIDs[i].String() < runIDs[j].String()
	})

	for _, runID := range runIDs {
		if err := evaluateAndUpdateRunStatusTx(ctx, tx, runID); err != nil {
			return 0, err
		}
	}

	if retriedCount > 0 {
		if err := notifyTasksReadyTx(ctx, tx); err != nil {
			return 0, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit reap expired leases tx: %w", err)
	}

	return len(expired), nil
}
