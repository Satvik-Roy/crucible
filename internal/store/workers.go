package store

import (
	"context"
	"fmt"
	"time"

	"github.com/Satvik-Roy/crucible/internal/domain"
)

// UpsertWorkerHeartbeat registers or updates a worker node's metadata, status, and heartbeat timestamp.
func (s *Store) UpsertWorkerHeartbeat(ctx context.Context, w domain.Worker) error {
	if w.ID == "" {
		return fmt.Errorf("%w: worker id is required", domain.ErrInvalidTransition)
	}
	status := w.Status
	if status == "" {
		status = domain.WorkerStatusActive
	}
	rt := w.Runtime
	if rt == "" {
		rt = domain.RuntimeModeDocker
	}
	concurrency := w.Concurrency
	if concurrency < 1 {
		concurrency = 1
	}

	if _, err := s.pool.Exec(ctx, `
		INSERT INTO workers (id, hostname, runtime, status, concurrency, last_heartbeat_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, NOW(), NOW())
		ON CONFLICT (id) DO UPDATE
		SET hostname = EXCLUDED.hostname,
		    runtime = EXCLUDED.runtime,
		    status = EXCLUDED.status,
		    concurrency = EXCLUDED.concurrency,
		    last_heartbeat_at = NOW(),
		    updated_at = NOW()
	`, w.ID, w.Hostname, rt, status, concurrency); err != nil {
		return fmt.Errorf("upsert worker heartbeat %s: %w", w.ID, err)
	}
	return nil
}

// ListActiveWorkers returns active workers whose last heartbeat is within staleAfter (or all active workers if staleAfter <= 0).
func (s *Store) ListActiveWorkers(ctx context.Context, staleAfter time.Duration) ([]domain.Worker, error) {
	staleMs := staleAfter.Milliseconds()
	if staleMs < 0 {
		staleMs = 0
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, hostname, runtime, status, concurrency, last_heartbeat_at, created_at, updated_at
		FROM workers
		WHERE status = 'active'
		  AND ($1 = 0 OR last_heartbeat_at >= NOW() - ($1 * INTERVAL '1 millisecond'))
		ORDER BY id ASC
	`, staleMs)
	if err != nil {
		return nil, fmt.Errorf("list active workers: %w", err)
	}
	defer rows.Close()

	workers := make([]domain.Worker, 0)
	for rows.Next() {
		var w domain.Worker
		if err := rows.Scan(
			&w.ID, &w.Hostname, &w.Runtime, &w.Status, &w.Concurrency,
			&w.LastHeartbeatAt, &w.CreatedAt, &w.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan worker: %w", err)
		}
		workers = append(workers, w)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate active workers: %w", err)
	}
	return workers, nil
}

// DeleteWorker removes a worker record by ID, returning domain.ErrNotFound if it does not exist.
func (s *Store) DeleteWorker(ctx context.Context, workerID string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM workers WHERE id = $1`, workerID)
	if err != nil {
		return fmt.Errorf("delete worker %s: %w", workerID, err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return nil
}
