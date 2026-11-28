// Package store implements PostgreSQL persistence, fenced task dispatch, lease reaping, replay, and log cursors.
package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"crucible/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultBaseRetryBackoff = 50 * time.Millisecond
	defaultMaxRetryBackoff  = 5 * time.Second
	tasksNotifyChannel      = "crucible_tasks"
)

// Store wraps a PostgreSQL connection pool and provides transactional Crucible state-machine operations.
type Store struct {
	pool             *pgxpool.Pool
	baseRetryBackoff time.Duration
	maxRetryBackoff  time.Duration
}

// Option configures Store behavior.
type Option func(*Store)

// WithRetryBackoff sets the base and maximum exponential retry backoff durations.
func WithRetryBackoff(base, maxBackoff time.Duration) Option {
	return func(s *Store) {
		if base >= 0 {
			s.baseRetryBackoff = base
		}
		if maxBackoff >= 0 {
			s.maxRetryBackoff = maxBackoff
		}
	}
}

// New constructs a Store backed by the given pgxpool.Pool.
func New(pool *pgxpool.Pool, opts ...Option) *Store {
	s := &Store{
		pool:             pool,
		baseRetryBackoff: defaultBaseRetryBackoff,
		maxRetryBackoff:  defaultMaxRetryBackoff,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.maxRetryBackoff < s.baseRetryBackoff {
		s.maxRetryBackoff = s.baseRetryBackoff
	}
	return s
}

// Close closes the underlying PostgreSQL connection pool.
func (s *Store) Close() {
	s.pool.Close()
}

// Ping verifies database connectivity.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}
	return nil
}

// CreateRun validates the DAG specification and atomically persists the run, tasks, and edges.
// When IdempotencyKey is provided, duplicate calls with matching payloads return the existing run,
// while mismatched payloads return domain.ErrConflict.
func (s *Store) CreateRun(ctx context.Context, req domain.CreateRunRequest) (*domain.Run, error) {
	dag, err := domain.ValidateCreateRunRequest(req)
	if err != nil {
		return nil, err
	}

	reqHash, err := hashCreateRunRequest(req)
	if err != nil {
		return nil, fmt.Errorf("hash create run request: %w", err)
	}

	idemKey := strings.TrimSpace(req.IdempotencyKey)
	var idemKeyPtr *string
	if idemKey != "" {
		idemKeyPtr = &idemKey
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin create run tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	runID := uuid.New()
	if idemKeyPtr != nil {
		var insertedID uuid.UUID
		err = tx.QueryRow(ctx, `
			INSERT INTO runs (id, name, idempotency_key, request_hash, status)
			VALUES ($1, $2, $3, $4, 'pending')
			ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
			RETURNING id
		`, runID, strings.TrimSpace(req.Name), *idemKeyPtr, reqHash).Scan(&insertedID)
		if errors.Is(err, pgx.ErrNoRows) {
			_ = tx.Rollback(ctx)
			return s.getExistingIdempotentRun(ctx, *idemKeyPtr, reqHash)
		}
		if err != nil {
			return nil, fmt.Errorf("insert run with idempotency key: %w", err)
		}
	} else {
		_, err = tx.Exec(ctx, `
			INSERT INTO runs (id, name, status)
			VALUES ($1, $2, 'pending')
		`, runID, strings.TrimSpace(req.Name))
		if err != nil {
			return nil, fmt.Errorf("insert run: %w", err)
		}
	}

	keyToID := make(map[string]uuid.UUID, len(req.Tasks))
	for _, spec := range req.Tasks {
		taskID := uuid.New()
		keyToID[spec.Key] = taskID

		state := domain.TaskStatusPending
		if dag.RootKeys[spec.Key] {
			state = domain.TaskStatusReady
		}

		name := strings.TrimSpace(spec.Name)
		if name == "" {
			name = spec.Key
		}

		rt := spec.Runtime
		if rt == "" {
			rt = domain.RuntimeDocker
		}

		cmd := spec.Command
		if cmd == nil {
			cmd = []string{}
		}

		envMap := spec.Env
		if envMap == nil {
			envMap = map[string]string{}
		}
		envJSON, err := json.Marshal(envMap)
		if err != nil {
			return nil, fmt.Errorf("marshal task %q env: %w", spec.Key, err)
		}

		networkDisabled := true
		if spec.NetworkDisabled != nil {
			networkDisabled = *spec.NetworkDisabled
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO tasks (
				id, run_id, task_key, name, runtime, image, command, env,
				cpu_millicores, memory_mb, pids_limit, timeout_seconds,
				network_disabled, state, max_attempts
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
		`, taskID, runID, spec.Key, name, string(rt), spec.Image, cmd, envJSON,
			spec.CPUMillicores, spec.MemoryMB, spec.PIDsLimit, spec.TimeoutSeconds,
			networkDisabled, state, spec.MaxAttempts)
		if err != nil {
			return nil, fmt.Errorf("insert task %q: %w", spec.Key, err)
		}
	}

	for _, edge := range dag.Edges {
		parentID := keyToID[edge.ParentKey]
		childID := keyToID[edge.ChildKey]
		if _, err := tx.Exec(ctx, `
			INSERT INTO task_edges (run_id, parent_task_id, child_task_id)
			VALUES ($1, $2, $3)
		`, runID, parentID, childID); err != nil {
			return nil, fmt.Errorf("insert edge %s->%s: %w", edge.ParentKey, edge.ChildKey, err)
		}
	}

	run, err := getRunWithQueries(ctx, tx, runID)
	if err != nil {
		return nil, err
	}

	if err := notifyTasksReadyTx(ctx, tx); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit create run tx: %w", err)
	}

	return run, nil
}

func (s *Store) getExistingIdempotentRun(ctx context.Context, idemKey, reqHash string) (*domain.Run, error) {
	var existingID uuid.UUID
	var existingHash *string
	err := s.pool.QueryRow(ctx, `
		SELECT id, request_hash
		FROM runs
		WHERE idempotency_key = $1
	`, idemKey).Scan(&existingID, &existingHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lookup idempotent run: %w", err)
	}
	if existingHash == nil || *existingHash != reqHash {
		return nil, fmt.Errorf("%w: idempotency key already used with a different payload", domain.ErrConflict)
	}
	return s.GetRun(ctx, existingID)
}

// GetRun returns a Run with its tasks and DAG edges, or domain.ErrNotFound if absent.
func (s *Store) GetRun(ctx context.Context, runID uuid.UUID) (*domain.Run, error) {
	return getRunWithQueries(ctx, s.pool, runID)
}

// ListRuns returns runs ordered from newest to oldest.
func (s *Store) ListRuns(ctx context.Context, limit, offset int) ([]domain.Run, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	if offset < 0 {
		offset = 0
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, name, idempotency_key, status, created_at, started_at, finished_at, updated_at
		FROM runs
		ORDER BY created_at DESC, id DESC
		LIMIT $1 OFFSET $2
	`, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	defer rows.Close()

	runs := make([]domain.Run, 0)
	for rows.Next() {
		var r domain.Run
		if err := rows.Scan(
			&r.ID, &r.Name, &r.IdempotencyKey, &r.Status,
			&r.CreatedAt, &r.StartedAt, &r.FinishedAt, &r.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}
		runs = append(runs, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate runs: %w", err)
	}
	return runs, nil
}

type queryable interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func getRunWithQueries(ctx context.Context, q queryable, runID uuid.UUID) (*domain.Run, error) {
	var r domain.Run
	err := q.QueryRow(ctx, `
		SELECT id, name, idempotency_key, status, created_at, started_at, finished_at, updated_at
		FROM runs
		WHERE id = $1
	`, runID).Scan(
		&r.ID, &r.Name, &r.IdempotencyKey, &r.Status,
		&r.CreatedAt, &r.StartedAt, &r.FinishedAt, &r.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get run %s: %w", runID, err)
	}

	taskRows, err := q.Query(ctx, `
		SELECT id, run_id, task_key, name, runtime, image, command, env,
		       cpu_millicores, memory_mb, pids_limit, timeout_seconds,
		       network_disabled, state, attempt, max_attempts, lease_epoch,
		       worker_id, lease_expires_at, available_at, exit_code,
		       error_message, output_truncated, created_at, started_at,
		       finished_at, updated_at
		FROM tasks
		WHERE run_id = $1
		ORDER BY created_at ASC, task_key ASC
	`, runID)
	if err != nil {
		return nil, fmt.Errorf("query tasks for run %s: %w", runID, err)
	}
	defer taskRows.Close()

	tasks := make([]domain.Task, 0)
	for taskRows.Next() {
		task, err := scanTask(taskRows)
		if err != nil {
			return nil, fmt.Errorf("scan task for run %s: %w", runID, err)
		}
		tasks = append(tasks, task)
	}
	if err := taskRows.Err(); err != nil {
		return nil, fmt.Errorf("iterate tasks for run %s: %w", runID, err)
	}
	r.Tasks = tasks

	edgeRows, err := q.Query(ctx, `
		SELECT run_id, parent_task_id, child_task_id
		FROM task_edges
		WHERE run_id = $1
		ORDER BY parent_task_id ASC, child_task_id ASC
	`, runID)
	if err != nil {
		return nil, fmt.Errorf("query edges for run %s: %w", runID, err)
	}
	defer edgeRows.Close()

	edges := make([]domain.TaskEdge, 0)
	for edgeRows.Next() {
		var e domain.TaskEdge
		if err := edgeRows.Scan(&e.RunID, &e.ParentTaskID, &e.ChildTaskID); err != nil {
			return nil, fmt.Errorf("scan edge for run %s: %w", runID, err)
		}
		edges = append(edges, e)
	}
	if err := edgeRows.Err(); err != nil {
		return nil, fmt.Errorf("iterate edges for run %s: %w", runID, err)
	}
	r.Edges = edges

	return &r, nil
}

func scanTask(row pgx.Row) (domain.Task, error) {
	var t domain.Task
	var rt string
	var envBytes []byte
	err := row.Scan(
		&t.ID, &t.RunID, &t.TaskKey, &t.Name, &rt, &t.Image, &t.Command, &envBytes,
		&t.CPUMillicores, &t.MemoryMB, &t.PIDsLimit, &t.TimeoutSeconds,
		&t.NetworkDisabled, &t.State, &t.Attempt, &t.MaxAttempts, &t.LeaseEpoch,
		&t.WorkerID, &t.LeaseExpiresAt, &t.AvailableAt, &t.ExitCode,
		&t.ErrorMessage, &t.OutputTruncated, &t.CreatedAt, &t.StartedAt,
		&t.FinishedAt, &t.UpdatedAt,
	)
	if err != nil {
		return domain.Task{}, err
	}
	t.Runtime = domain.Runtime(rt)
	if len(envBytes) > 0 {
		if err := json.Unmarshal(envBytes, &t.Env); err != nil {
			return domain.Task{}, fmt.Errorf("unmarshal task env: %w", err)
		}
	}
	if t.Command == nil {
		t.Command = []string{}
	}
	if t.Env == nil {
		t.Env = map[string]string{}
	}
	return t, nil
}

func notifyTasksReadyTx(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, '')`, tasksNotifyChannel); err != nil {
		return fmt.Errorf("pg_notify %s: %w", tasksNotifyChannel, err)
	}
	return nil
}

func (s *Store) backoffMillis(attempt int32) int64 {
	if s.baseRetryBackoff <= 0 {
		return 0
	}
	baseMs := s.baseRetryBackoff.Milliseconds()
	if baseMs < 1 {
		baseMs = 1
	}
	maxMs := s.maxRetryBackoff.Milliseconds()
	if maxMs < baseMs {
		maxMs = baseMs
	}

	shift := int32(0)
	if attempt > 1 {
		shift = attempt - 1
	}
	if shift > 30 {
		return maxMs
	}
	delay := baseMs * (int64(1) << shift)
	if delay <= 0 || delay > maxMs {
		return maxMs
	}
	return delay
}

func evaluateAndUpdateRunStatusTx(ctx context.Context, tx pgx.Tx, runID uuid.UUID) error {
	var lockedRunID uuid.UUID
	if err := tx.QueryRow(ctx, `SELECT id FROM runs WHERE id = $1 FOR UPDATE`, runID).Scan(&lockedRunID); err != nil {
		return fmt.Errorf("lock run %s for update: %w", runID, err)
	}

	var nonTerminalCount int64
	var failedCount int64
	if err := tx.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE state IN ('pending', 'ready', 'running')),
			COUNT(*) FILTER (WHERE state IN ('failed', 'dead_letter'))
		FROM tasks
		WHERE run_id = $1
	`, runID).Scan(&nonTerminalCount, &failedCount); err != nil {
		return fmt.Errorf("evaluate run %s task states: %w", runID, err)
	}

	if nonTerminalCount == 0 {
		status := domain.RunStatusSucceeded
		if failedCount > 0 {
			status = domain.RunStatusFailed
		}
		if _, err := tx.Exec(ctx, `
			UPDATE runs
			SET status = $2,
			    finished_at = COALESCE(finished_at, NOW()),
			    updated_at = NOW()
			WHERE id = $1
		`, runID, status); err != nil {
			return fmt.Errorf("update run %s terminal status: %w", runID, err)
		}
	}

	return nil
}

func hashCreateRunRequest(req domain.CreateRunRequest) (string, error) {
	normalized := struct {
		Name  string            `json:"name"`
		Tasks []domain.TaskSpec `json:"tasks"`
	}{
		Name:  strings.TrimSpace(req.Name),
		Tasks: req.Tasks,
	}
	raw, err := json.Marshal(normalized)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}
