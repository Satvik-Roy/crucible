package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/Satvik-Roy/crucible/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// AppendLogChunk inserts a bounded output chunk for a task attempt under lease-epoch fencing
// and returns its generated monotonic log ID. Returns domain.ErrLeaseLost if the task is no
// longer running under (workerID, leaseEpoch).
func (s *Store) AppendLogChunk(
	ctx context.Context,
	taskID uuid.UUID,
	workerID string,
	leaseEpoch int64,
	attempt int32,
	stream, chunk string,
) (int64, error) {
	switch stream {
	case domain.LogStreamStdout, domain.LogStreamStderr, domain.LogStreamSystem:
	default:
		return 0, fmt.Errorf("%w: invalid log stream %q", domain.ErrInvalidTransition, stream)
	}
	if workerID == "" || leaseEpoch <= 0 {
		return 0, domain.ErrLeaseLost
	}

	var logID int64
	err := s.pool.QueryRow(ctx, `
		WITH valid_lease AS (
			SELECT id
			FROM tasks
			WHERE id = $1
			  AND state = 'running'
			  AND worker_id = $2
			  AND lease_epoch = $3
			FOR SHARE
		)
		INSERT INTO task_logs (task_id, attempt, stream, chunk)
		SELECT vl.id, $4, $5, $6
		FROM valid_lease vl
		RETURNING id
	`, taskID, workerID, leaseEpoch, attempt, stream, chunk).Scan(&logID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, domain.ErrLeaseLost
	}
	if err != nil {
		return 0, fmt.Errorf("append log chunk for task %s: %w", taskID, err)
	}
	return logID, nil
}

// MarkTaskOutputTruncated marks output_truncated = TRUE for a running task under fencing validation.
// Returns domain.ErrLeaseLost if the task is no longer running under (workerID, leaseEpoch).
func (s *Store) MarkTaskOutputTruncated(ctx context.Context, taskID uuid.UUID, workerID string, leaseEpoch int64) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET output_truncated = TRUE,
		    updated_at = NOW()
		WHERE id = $1
		  AND state = 'running'
		  AND worker_id = $2
		  AND lease_epoch = $3
	`, taskID, workerID, leaseEpoch)
	if err != nil {
		return fmt.Errorf("mark task %s output truncated: %w", taskID, err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}

// ListTaskLogs returns task log chunks strictly after afterID ordered ascending by id.
func (s *Store) ListTaskLogs(ctx context.Context, taskID uuid.UUID, afterID int64, limit int) ([]domain.TaskLog, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, task_id, attempt, stream, chunk, created_at
		FROM task_logs
		WHERE task_id = $1
		  AND id > $2
		ORDER BY id ASC
		LIMIT $3
	`, taskID, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("list logs for task %s: %w", taskID, err)
	}
	defer rows.Close()

	logs := make([]domain.TaskLog, 0)
	for rows.Next() {
		var entry domain.TaskLog
		if err := rows.Scan(&entry.ID, &entry.TaskID, &entry.Attempt, &entry.Stream, &entry.Chunk, &entry.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan task log: %w", err)
		}
		logs = append(logs, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate task logs: %w", err)
	}

	return logs, nil
}
