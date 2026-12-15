package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Satvik-Roy/crucible/internal/domain"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// CanonicalizeArtifact validates raw JSON bytes, canonicalizes key ordering and formatting,
// enforces [1, MaxArtifactBytes] bounds, and computes the content-addressed SHA-256 hex digest.
func CanonicalizeArtifact(raw []byte) (domain.ArtifactSubmission, error) {
	return domain.CanonicalizeArtifact(raw)
}

// GetParentArtifacts returns content-addressed artifacts committed by direct upstream parents
// joined strictly on task_edges.child_task_id = childTaskID ordered by parent task_key ASC.
func (s *Store) GetParentArtifacts(ctx context.Context, childTaskID uuid.UUID) ([]domain.TaskArtifact, error) {
	return getParentArtifactsWithQueries(ctx, s.pool, childTaskID)
}

func getParentArtifactsWithQueries(ctx context.Context, q queryable, childTaskID uuid.UUID) ([]domain.TaskArtifact, error) {
	rows, err := q.Query(ctx, `
		SELECT a.task_id, a.run_id, a.task_key, a.attempt, a.lease_epoch,
		       a.sha256_hex, a.size_bytes, a.payload, a.created_at
		FROM task_edges e
		JOIN task_artifacts a ON a.task_id = e.parent_task_id
		WHERE e.child_task_id = $1
		ORDER BY a.task_key ASC
	`, childTaskID)
	if err != nil {
		return nil, fmt.Errorf("query parent artifacts for task %s: %w", childTaskID, err)
	}
	defer rows.Close()

	artifacts := make([]domain.TaskArtifact, 0)
	for rows.Next() {
		art, err := scanTaskArtifact(rows)
		if err != nil {
			return nil, fmt.Errorf("scan parent artifact for task %s: %w", childTaskID, err)
		}
		artifacts = append(artifacts, art)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate parent artifacts for task %s: %w", childTaskID, err)
	}
	return artifacts, nil
}

// GetRunArtifacts returns all persisted task artifacts belonging to runID ordered chronologically.
func (s *Store) GetRunArtifacts(ctx context.Context, runID uuid.UUID) ([]domain.TaskArtifact, error) {
	return getRunArtifactsWithQueries(ctx, s.pool, runID)
}

func getRunArtifactsWithQueries(ctx context.Context, q queryable, runID uuid.UUID) ([]domain.TaskArtifact, error) {
	rows, err := q.Query(ctx, `
		SELECT task_id, run_id, task_key, attempt, lease_epoch,
		       sha256_hex, size_bytes, payload, created_at
		FROM task_artifacts
		WHERE run_id = $1
		ORDER BY created_at ASC, task_key ASC
	`, runID)
	if err != nil {
		return nil, fmt.Errorf("query artifacts for run %s: %w", runID, err)
	}
	defer rows.Close()

	artifacts := make([]domain.TaskArtifact, 0)
	for rows.Next() {
		art, err := scanTaskArtifact(rows)
		if err != nil {
			return nil, fmt.Errorf("scan artifact for run %s: %w", runID, err)
		}
		artifacts = append(artifacts, art)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate artifacts for run %s: %w", runID, err)
	}
	return artifacts, nil
}

// GetTaskArtifactDetail returns a task's persisted artifact alongside metadata of direct-parent
// artifacts passed into it. Returns domain.ErrNotFound if the task does not exist or has neither
// a committed artifact nor consumed parent artifacts.
func (s *Store) GetTaskArtifactDetail(ctx context.Context, taskID uuid.UUID) (*domain.TaskArtifactDetail, error) {
	var resolvedTaskID uuid.UUID
	var taskKey string
	err := s.pool.QueryRow(ctx, `
		SELECT id, task_key
		FROM tasks
		WHERE id = $1
	`, taskID).Scan(&resolvedTaskID, &taskKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lookup task %s for artifact detail: %w", taskID, err)
	}

	var artifactPtr *domain.TaskArtifact
	art, err := scanTaskArtifact(s.pool.QueryRow(ctx, `
		SELECT task_id, run_id, task_key, attempt, lease_epoch,
		       sha256_hex, size_bytes, payload, created_at
		FROM task_artifacts
		WHERE task_id = $1
	`, taskID))
	if err == nil {
		artifactPtr = &art
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("query artifact for task %s: %w", taskID, err)
	}

	parents, err := getParentArtifactsWithQueries(ctx, s.pool, taskID)
	if err != nil {
		return nil, err
	}

	if artifactPtr == nil && len(parents) == 0 {
		return nil, domain.ErrNotFound
	}

	consumed := make([]domain.ConsumedArtifactMeta, 0, len(parents))
	for _, p := range parents {
		consumed = append(consumed, domain.ConsumedArtifactMeta{
			ParentTaskID:  p.TaskID,
			ParentTaskKey: p.TaskKey,
			Attempt:       p.Attempt,
			LeaseEpoch:    p.LeaseEpoch,
			SHA256Hex:     p.SHA256Hex,
			SizeBytes:     p.SizeBytes,
		})
	}

	return &domain.TaskArtifactDetail{
		TaskID:         resolvedTaskID,
		TaskKey:        taskKey,
		Artifact:       artifactPtr,
		ConsumedInputs: consumed,
	}, nil
}

func scanTaskArtifact(row pgx.Row) (domain.TaskArtifact, error) {
	var art domain.TaskArtifact
	var rawPayload []byte
	err := row.Scan(
		&art.TaskID,
		&art.RunID,
		&art.TaskKey,
		&art.Attempt,
		&art.LeaseEpoch,
		&art.SHA256Hex,
		&art.SizeBytes,
		&rawPayload,
		&art.CreatedAt,
	)
	if err != nil {
		return domain.TaskArtifact{}, err
	}
	art.Payload = json.RawMessage(rawPayload)
	return art, nil
}
