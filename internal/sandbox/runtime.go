// Package sandbox provides isolated task execution runtimes (Docker and local process groups)
// and bounded Postgres-safe log streaming.
package sandbox

import (
	"context"
	"time"

	"crucible/internal/domain"
)

// ExecutionResult captures the outcome of a single sandboxed task attempt.
type ExecutionResult struct {
	ExitCode          int32
	TimedOut          bool
	OOMKilled         bool
	Canceled          bool
	OutputTruncated   bool
	Duration          time.Duration
	ErrorMessage      string
	ExtractedArtifact *domain.ArtifactSubmission
	ArtifactError     error
}

// Runtime executes a task inside an isolated sandbox and cleans up orphaned workloads.
type Runtime interface {
	Name() domain.Runtime
	Execute(ctx context.Context, task domain.Task, extraEnv map[string]string, sink *BoundedLogSink) (ExecutionResult, error)
	CleanupOrphans(ctx context.Context, workerID string) (int, error)
}
