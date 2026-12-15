package store

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"time"

	"github.com/Satvik-Roy/crucible/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ClaimNextTask atomically claims the next available ready task matching allowedRuntimes using FOR UPDATE SKIP LOCKED,
// increments lease_epoch and attempt, sets a millisecond lease TTL, and marks pending parent runs as running
// without blocking on contended runs locks (avoiding lock-order inversions with CancelRun).
// Returns domain.ErrNotFound when no ready task is currently available.
func (s *Store) ClaimNextTask(ctx context.Context, workerID string, leaseTTL time.Duration, allowedRuntimes []domain.Runtime) (*domain.Task, error) {
	if workerID == "" {
		return nil, fmt.Errorf("%w: workerID is required", domain.ErrInvalidTransition)
	}
	if len(allowedRuntimes) == 0 {
		return nil, fmt.Errorf("%w: allowedRuntimes must not be empty", domain.ErrInvalidTransition)
	}
	runtimes := make([]string, len(allowedRuntimes))
	for i, rt := range allowedRuntimes {
		runtimes[i] = string(rt)
	}

	ttlMs := leaseTTL.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = 1
	}

	const maxClaimRetries = 16
	for retry := 0; retry < maxClaimRetries; retry++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		task, retryClaim, err := s.tryClaimNextTask(ctx, workerID, ttlMs, runtimes)
		if err != nil {
			return nil, err
		}
		if retryClaim {
			runtime.Gosched()
			continue
		}
		return task, nil
	}

	return nil, domain.ErrNotFound
}

func (s *Store) tryClaimNextTask(ctx context.Context, workerID string, ttlMs int64, runtimes []string) (*domain.Task, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin claim task tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	task, err := scanTask(tx.QueryRow(ctx, `
		WITH next_task AS (
			SELECT t.id
			FROM tasks t
			JOIN runs r ON r.id = t.run_id
			WHERE t.state = 'ready'
			  AND t.available_at <= NOW()
			  AND t.runtime = ANY($3)
			  AND r.status IN ('pending', 'running')
			ORDER BY t.available_at ASC, t.created_at ASC, t.id ASC
			LIMIT 1
			FOR UPDATE OF t SKIP LOCKED
		)
		UPDATE tasks t
		SET state = 'running',
		    worker_id = $1,
		    lease_epoch = t.lease_epoch + 1,
		    attempt = t.attempt + 1,
		    lease_expires_at = NOW() + ($2 * INTERVAL '1 millisecond'),
		    claimed_at = GREATEST(clock_timestamp(), t.available_at),
		    container_started_at = NULL,
		    started_at = COALESCE(t.started_at, NOW()),
		    updated_at = NOW()
		FROM next_task nt
		WHERE t.id = nt.id
		RETURNING t.id, t.run_id, t.task_key, t.name, t.runtime, t.image, t.command, t.env,
		          t.cpu_millicores, t.memory_mb, t.pids_limit, t.timeout_seconds,
		          t.network_disabled, t.state, t.attempt, t.max_attempts, t.lease_epoch,
		          t.worker_id, t.lease_expires_at, t.available_at, t.claimed_at,
		          t.container_started_at, t.exit_code, t.error_message, t.output_truncated,
		          t.created_at, t.started_at, t.finished_at, t.updated_at
	`, workerID, ttlMs, runtimes))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, domain.ErrNotFound
	}
	if err != nil {
		return nil, false, fmt.Errorf("claim next task: %w", err)
	}

	var runStatus string
	if err := tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1`, task.RunID).Scan(&runStatus); err != nil {
		return nil, false, fmt.Errorf("read run %s status for claim: %w", task.RunID, err)
	}

	switch runStatus {
	case domain.RunStatusPending:
		// Lock runs ONLY with SKIP LOCKED so a concurrent CancelRun holding runs FOR UPDATE
		// never deadlocks with our lock on tasks(t.id).
		tag, err := tx.Exec(ctx, `
			UPDATE runs
			SET status = 'running',
			    started_at = COALESCE(started_at, NOW()),
			    updated_at = NOW()
			WHERE id = (
				SELECT id
				FROM runs
				WHERE id = $1
				  AND status = 'pending'
				FOR UPDATE SKIP LOCKED
			)
		`, task.RunID)
		if err != nil {
			return nil, false, fmt.Errorf("mark run %s running: %w", task.RunID, err)
		}
		if tag.RowsAffected() == 0 {
			return nil, true, nil
		}
	case domain.RunStatusRunning:
		// Fast path: parent run is already running, so no runs row lock is needed.
	default:
		// Parent run was cancelled or finalized concurrently; abort claim and retry.
		return nil, true, nil
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit claim task tx: %w", err)
	}

	return &task, false, nil
}

// IsTaskLeaseActive performs a non-locking point check verifying the task is still running under
// the expected worker/leaseEpoch and its parent run has not been cancelled.
func (s *Store) IsTaskLeaseActive(ctx context.Context, taskID uuid.UUID, workerID string, leaseEpoch int64) (bool, error) {
	var active bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM tasks t
			JOIN runs r ON r.id = t.run_id
			WHERE t.id = $1
			  AND t.state = 'running'
			  AND t.worker_id = $2
			  AND t.lease_epoch = $3
			  AND r.status <> 'cancelled'
		)
	`, taskID, workerID, leaseEpoch).Scan(&active)
	if err != nil {
		return false, fmt.Errorf("check task %s lease active: %w", taskID, err)
	}
	return active, nil
}

// MarkTaskContainerStarted records container_started_at = NOW() (clamped >= claimed_at)
// under strict lease fencing. Returns domain.ErrLeaseLost if the lease is no longer active.
func (s *Store) MarkTaskContainerStarted(ctx context.Context, taskID uuid.UUID, workerID string, leaseEpoch int64) error {
	if workerID == "" || leaseEpoch <= 0 {
		return domain.ErrLeaseLost
	}

	tag, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET container_started_at = GREATEST(clock_timestamp(), COALESCE(claimed_at, clock_timestamp())),
		    updated_at = NOW()
		WHERE id = $1
		  AND state = 'running'
		  AND worker_id = $2
		  AND lease_epoch = $3
	`, taskID, workerID, leaseEpoch)
	if err != nil {
		return fmt.Errorf("mark container started for task %s: %w", taskID, err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}

// RenewLease extends the lease TTL for a running task if and only if (id, state='running', worker_id, lease_epoch) match.
// Returns domain.ErrLeaseLost if the lease was lost or fenced.
func (s *Store) RenewLease(ctx context.Context, taskID uuid.UUID, workerID string, leaseEpoch int64, leaseTTL time.Duration) (time.Time, error) {
	ttlMs := leaseTTL.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = 1
	}

	var expiresAt time.Time
	err := s.pool.QueryRow(ctx, `
		UPDATE tasks
		SET lease_expires_at = NOW() + ($4 * INTERVAL '1 millisecond'),
		    updated_at = NOW()
		WHERE id = $1
		  AND state = 'running'
		  AND worker_id = $2
		  AND lease_epoch = $3
		RETURNING lease_expires_at
	`, taskID, workerID, leaseEpoch, ttlMs).Scan(&expiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, domain.ErrLeaseLost
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("renew lease for task %s: %w", taskID, err)
	}

	return expiresAt, nil
}

// CompleteTaskSucceeded locks the parent run FOR UPDATE first (strict global runs -> tasks -> task_artifacts
// lock hierarchy), updates the task if still running under (workerID, leaseEpoch), promotes eligible pending
// diamond-DAG children in ORDER BY id ASC FOR UPDATE, atomically persists an optional content-addressed artifact,
// emits pg_notify('crucible_tasks', ”) when children transition to ready, and evaluates parent run completion.
func (s *Store) CompleteTaskSucceeded(
	ctx context.Context,
	taskID uuid.UUID,
	workerID string,
	leaseEpoch int64,
	exitCode int32,
	artifact *domain.ArtifactSubmission,
) error {
	if artifact != nil {
		if artifact.SizeBytes < 1 || artifact.SizeBytes > domain.MaxArtifactBytes || len(artifact.SHA256Hex) != 64 {
			return fmt.Errorf("%w: artifact metadata out of bounds", domain.ErrInvalidArtifact)
		}
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin complete task succeeded tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var runID uuid.UUID
	err = tx.QueryRow(ctx, `SELECT run_id FROM tasks WHERE id = $1`, taskID).Scan(&runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("lookup run_id for task %s: %w", taskID, err)
	}

	var runStatus string
	err = tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1 FOR UPDATE`, runID).Scan(&runStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("lock run %s for update: %w", runID, err)
	}
	if runStatus == domain.RunStatusCancelled {
		return domain.ErrLeaseLost
	}

	var taskKey string
	var attempt int32
	err = tx.QueryRow(ctx, `
		UPDATE tasks
		SET state = 'succeeded',
		    exit_code = $4,
		    error_message = NULL,
		    lease_expires_at = NULL,
		    finished_at = GREATEST(clock_timestamp(), COALESCE(container_started_at, claimed_at, clock_timestamp())),
		    updated_at = NOW()
		WHERE id = $1
		  AND state = 'running'
		  AND worker_id = $2
		  AND lease_epoch = $3
		RETURNING task_key, attempt
	`, taskID, workerID, leaseEpoch, exitCode).Scan(&taskKey, &attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("complete task %s succeeded: %w", taskID, err)
	}

	childRows, err := tx.Query(ctx, `
		SELECT t.id
		FROM tasks t
		JOIN task_edges e ON e.child_task_id = t.id
		WHERE e.parent_task_id = $1
		  AND t.state = 'pending'
		ORDER BY t.id ASC
		FOR UPDATE OF t
	`, taskID)
	if err != nil {
		return fmt.Errorf("lock pending children of task %s: %w", taskID, err)
	}

	childIDs := make([]uuid.UUID, 0)
	for childRows.Next() {
		var childID uuid.UUID
		if err := childRows.Scan(&childID); err != nil {
			childRows.Close()
			return fmt.Errorf("scan child id of task %s: %w", taskID, err)
		}
		childIDs = append(childIDs, childID)
	}
	if err := childRows.Err(); err != nil {
		childRows.Close()
		return fmt.Errorf("iterate children of task %s: %w", taskID, err)
	}
	childRows.Close()

	promoted := false
	if len(childIDs) > 0 {
		tag, err := tx.Exec(ctx, `
			UPDATE tasks t
			SET state = 'ready',
			    available_at = NOW(),
			    updated_at = NOW()
			WHERE t.id = ANY($1)
			  AND t.state = 'pending'
			  AND NOT EXISTS (
				  SELECT 1
				  FROM task_edges pe
				  JOIN tasks pt ON pt.id = pe.parent_task_id
				  WHERE pe.child_task_id = t.id
				    AND pt.state <> 'succeeded'
			  )
		`, childIDs)
		if err != nil {
			return fmt.Errorf("promote ready children of task %s: %w", taskID, err)
		}
		promoted = tag.RowsAffected() > 0
	}

	if artifact != nil {
		if _, err := tx.Exec(ctx, `
			INSERT INTO task_artifacts (
				task_id, run_id, task_key, attempt, lease_epoch,
				sha256_hex, size_bytes, payload
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
			ON CONFLICT (task_id) DO UPDATE
			SET attempt = EXCLUDED.attempt,
			    lease_epoch = EXCLUDED.lease_epoch,
			    sha256_hex = EXCLUDED.sha256_hex,
			    size_bytes = EXCLUDED.size_bytes,
			    payload = EXCLUDED.payload,
			    created_at = NOW()
		`, taskID, runID, taskKey, attempt, leaseEpoch, artifact.SHA256Hex, artifact.SizeBytes, string(artifact.Payload)); err != nil {
			return fmt.Errorf("persist artifact for task %s: %w", taskID, err)
		}
	}

	if err := evaluateAndUpdateRunStatusTx(ctx, tx, runID); err != nil {
		return err
	}

	if promoted {
		if err := notifyTasksReadyTx(ctx, tx); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit complete task succeeded tx: %w", err)
	}
	return nil
}

// CompleteTaskFailed locks the parent run FOR UPDATE first (strict global runs -> tasks lock hierarchy),
// transitions a fenced running task either back to ready with exponential backoff or to dead_letter with a
// recursive ORDER BY id ASC FOR UPDATE failed cascade to pending descendants, emits pg_notify('crucible_tasks', ”)
// when retried, and evaluates parent run status.
func (s *Store) CompleteTaskFailed(ctx context.Context, taskID uuid.UUID, workerID string, leaseEpoch int64, exitCode *int32, errMsg string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin complete task failed tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var runID uuid.UUID
	err = tx.QueryRow(ctx, `SELECT run_id FROM tasks WHERE id = $1`, taskID).Scan(&runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("lookup run_id for failing task %s: %w", taskID, err)
	}

	var runStatus string
	err = tx.QueryRow(ctx, `SELECT status FROM runs WHERE id = $1 FOR UPDATE`, runID).Scan(&runStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("lock run %s for update: %w", runID, err)
	}
	if runStatus == domain.RunStatusCancelled {
		return domain.ErrLeaseLost
	}

	var attempt, maxAttempts int32
	err = tx.QueryRow(ctx, `
		SELECT attempt, max_attempts
		FROM tasks
		WHERE id = $1
		  AND state = 'running'
		  AND worker_id = $2
		  AND lease_epoch = $3
		FOR UPDATE
	`, taskID, workerID, leaseEpoch).Scan(&attempt, &maxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("lock failing task %s: %w", taskID, err)
	}

	retried := attempt < maxAttempts
	if retried {
		backoffMs := s.backoffMillis(attempt)
		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET state = 'ready',
			    worker_id = NULL,
			    lease_expires_at = NULL,
			    claimed_at = NULL,
			    container_started_at = NULL,
			    available_at = NOW() + ($2 * INTERVAL '1 millisecond'),
			    exit_code = $3,
			    error_message = $4,
			    updated_at = NOW()
			WHERE id = $1
		`, taskID, backoffMs, exitCode, errMsg); err != nil {
			return fmt.Errorf("requeue failed task %s: %w", taskID, err)
		}
	} else {
		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET state = 'dead_letter',
			    worker_id = NULL,
			    lease_expires_at = NULL,
			    exit_code = $2,
			    error_message = $3,
			    finished_at = GREATEST(clock_timestamp(), COALESCE(container_started_at, claimed_at, clock_timestamp())),
			    updated_at = NOW()
			WHERE id = $1
		`, taskID, exitCode, errMsg); err != nil {
			return fmt.Errorf("dead-letter task %s: %w", taskID, err)
		}

		if err := cascadeFailedDescendantsTx(ctx, tx, []uuid.UUID{taskID},
			fmt.Sprintf("upstream task %s dead-lettered", taskID)); err != nil {
			return err
		}
	}

	if err := evaluateAndUpdateRunStatusTx(ctx, tx, runID); err != nil {
		return err
	}

	if retried {
		if err := notifyTasksReadyTx(ctx, tx); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit complete task failed tx: %w", err)
	}
	return nil
}

func cascadeFailedDescendantsTx(ctx context.Context, tx pgx.Tx, deadLetterIDs []uuid.UUID, reason string) error {
	if len(deadLetterIDs) == 0 {
		return nil
	}

	rows, err := tx.Query(ctx, `
		WITH RECURSIVE descendants AS (
			SELECT child_task_id AS id
			FROM task_edges
			WHERE parent_task_id = ANY($1)
			UNION
			SELECT e.child_task_id AS id
			FROM task_edges e
			JOIN descendants d ON e.parent_task_id = d.id
		)
		SELECT t.id
		FROM tasks t
		JOIN descendants d ON d.id = t.id
		WHERE t.state = 'pending'
		ORDER BY t.id ASC
		FOR UPDATE OF t
	`, deadLetterIDs)
	if err != nil {
		return fmt.Errorf("lock pending descendants for cascade: %w", err)
	}

	descendantIDs := make([]uuid.UUID, 0)
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return fmt.Errorf("scan descendant task id: %w", err)
		}
		descendantIDs = append(descendantIDs, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate descendant task ids: %w", err)
	}
	rows.Close()

	if len(descendantIDs) > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET state = 'failed',
			    error_message = $2,
			    finished_at = NOW(),
			    updated_at = NOW()
			WHERE id = ANY($1)
		`, descendantIDs, reason); err != nil {
			return fmt.Errorf("cascade failed to descendants: %w", err)
		}
	}
	return nil
}
