// Package sandbox provides isolated task execution runtimes (Docker and local process groups)
// and bounded Postgres-safe log streaming.
package sandbox

import (
	"context"
	"time"

	"github.com/Satvik-Roy/crucible/internal/domain"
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

// ExecuteOption configures optional hooks on Runtime.Execute.
type ExecuteOption func(*executeOptions)

type executeOptions struct {
	onContainerStarted func()
}

// WithOnContainerStarted registers a synchronous callback invoked right after the container or process starts.
func WithOnContainerStarted(fn func()) ExecuteOption {
	return func(o *executeOptions) {
		o.onContainerStarted = fn
	}
}

func applyExecuteOptions(opts []ExecuteOption) executeOptions {
	var cfg executeOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// Runtime executes a task inside an isolated sandbox and cleans up orphaned workloads.
type Runtime interface {
	Name() domain.Runtime
	Execute(ctx context.Context, task domain.Task, extraEnv map[string]string, sink *BoundedLogSink, opts ...ExecuteOption) (ExecutionResult, error)
	CleanupOrphans(ctx context.Context, workerID string) (int, error)
}
