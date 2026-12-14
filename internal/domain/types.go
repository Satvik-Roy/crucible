// Package domain defines core Crucible types, state constants, sentinel errors, and DAG validation.
package domain

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Runtime identifies the sandbox runtime used to execute a task.
type Runtime string

// Supported task execution runtimes and worker runtime modes.
const (
	RuntimeDocker     Runtime = "docker"
	RuntimeLocal      Runtime = "local"
	RuntimeModeDocker string  = "docker"
	RuntimeModeLocal  string  = "local"
	RuntimeModeBoth   string  = "both"
)

// Bounded artifact handoff byte caps.
const (
	MaxArtifactBytes    = 65536
	MaxChildInputsBytes = 98304
)

// Run status constants.
const (
	RunStatusPending   = "pending"
	RunStatusRunning   = "running"
	RunStatusSucceeded = "succeeded"
	RunStatusFailed    = "failed"
	RunStatusCancelled = "cancelled"
)

// Task state constants.
const (
	TaskStatusPending    = "pending"
	TaskStatusReady      = "ready"
	TaskStatusRunning    = "running"
	TaskStatusSucceeded  = "succeeded"
	TaskStatusFailed     = "failed"
	TaskStatusDeadLetter = "dead_letter"
	TaskStateCancelled   = "cancelled"
)

// Worker status constants.
const (
	WorkerStatusActive   = "active"
	WorkerStatusDraining = "draining"
	WorkerStatusOffline  = "offline"
)

// Task log stream constants.
const (
	LogStreamStdout = "stdout"
	LogStreamStderr = "stderr"
	LogStreamSystem = "system"
)

// Sentinel errors returned by domain and store operations.
var (
	ErrNotFound          = errors.New("not found")
	ErrLeaseLost         = errors.New("lease lost")
	ErrInvalidDAG        = errors.New("invalid DAG")
	ErrInvalidTransition = errors.New("invalid state transition")
	ErrConflict          = errors.New("conflict")
	ErrArtifactTooLarge  = errors.New("artifact exceeds maximum allowed size")
	ErrInvalidArtifact   = errors.New("invalid artifact JSON payload")
	ErrDuplicateArtifact = errors.New("duplicate artifact marker emitted")
	ErrInputsTooLarge    = errors.New("parent inputs exceed maximum allowed size")
)

// RunTaskSummary aggregates per-state task counts for a Run.
type RunTaskSummary struct {
	Total      int `json:"total"`
	Pending    int `json:"pending"`
	Ready      int `json:"ready"`
	Running    int `json:"running"`
	Succeeded  int `json:"succeeded"`
	Failed     int `json:"failed"`
	DeadLetter int `json:"dead_letter"`
	Cancelled  int `json:"cancelled"`
}

// CancelRunResult summarizes the outcome of cancelling a Run.
type CancelRunResult struct {
	RunID            uuid.UUID `json:"run_id"`
	CancelledTasks   int       `json:"cancelled_tasks"`
	AlreadyCancelled bool      `json:"already_cancelled"`
}

// Run represents a DAG execution run.
type Run struct {
	ID             uuid.UUID       `json:"id"`
	Name           string          `json:"name"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	Status         string          `json:"status"`
	CreatedAt      time.Time       `json:"created_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
	UpdatedAt      time.Time       `json:"updated_at"`
	TaskSummary    *RunTaskSummary `json:"task_summary,omitempty"`
	Tasks          []Task          `json:"tasks,omitempty"`
	Edges          []TaskEdge      `json:"edges,omitempty"`
	Artifacts      []TaskArtifact  `json:"artifacts,omitempty"`
}

// TaskArtifact represents a persisted, content-addressed JSON output artifact for a task.
type TaskArtifact struct {
	TaskID     uuid.UUID       `json:"task_id"`
	RunID      uuid.UUID       `json:"run_id"`
	TaskKey    string          `json:"task_key"`
	Attempt    int32           `json:"attempt"`
	LeaseEpoch int64           `json:"lease_epoch"`
	SHA256Hex  string          `json:"sha256_hex"`
	SizeBytes  int             `json:"size_bytes"`
	Payload    json.RawMessage `json:"payload"`
	CreatedAt  time.Time       `json:"created_at"`
}

// ArtifactSubmission holds a validated, canonicalized JSON artifact ready for fenced persistence.
type ArtifactSubmission struct {
	SHA256Hex string          `json:"sha256_hex"`
	SizeBytes int             `json:"size_bytes"`
	Payload   json.RawMessage `json:"payload"`
}

// ConsumedArtifactMeta records provenance metadata for an upstream parent artifact passed to a child task.
type ConsumedArtifactMeta struct {
	ParentTaskID  uuid.UUID `json:"parent_task_id"`
	ParentTaskKey string    `json:"parent_task_key"`
	Attempt       int32     `json:"attempt"`
	LeaseEpoch    int64     `json:"lease_epoch"`
	SHA256Hex     string    `json:"sha256_hex"`
	SizeBytes     int       `json:"size_bytes"`
}

// TaskArtifactDetail describes a task's persisted artifact alongside direct-parent provenance inputs.
type TaskArtifactDetail struct {
	TaskID         uuid.UUID              `json:"task_id"`
	TaskKey        string                 `json:"task_key"`
	Artifact       *TaskArtifact          `json:"artifact,omitempty"`
	ConsumedInputs []ConsumedArtifactMeta `json:"consumed_inputs"`
}

// SystemMetrics summarizes cluster-wide run, task, worker, and reaper telemetry.
type SystemMetrics struct {
	RunsByStatus      map[string]int64 `json:"runs_by_status"`
	TasksByState      map[string]int64 `json:"tasks_by_state"`
	ActiveWorkers     int64            `json:"active_workers"`
	ReapedLeasesTotal int64            `json:"reaped_leases_total"`
	ReaperErrorsTotal int64            `json:"reaper_errors_total"`
	ChaosEnabled      bool             `json:"chaos_enabled"`
}

// TaskTiming decomposes a task attempt's lifecycle durations into non-negative milliseconds.
type TaskTiming struct {
	QueueWaitMs   *int64 `json:"queue_wait_ms,omitempty"`
	SandboxBootMs *int64 `json:"sandbox_boot_ms,omitempty"`
	ExecutionMs   *int64 `json:"execution_ms,omitempty"`
	TotalMs       *int64 `json:"total_ms,omitempty"`
}

// TaskDiagnostic represents a deterministic classification of a task failure, warning, or recovery event.
type TaskDiagnostic struct {
	Code     string `json:"code"`
	Title    string `json:"title"`
	Summary  string `json:"summary"`
	Severity string `json:"severity"`
}

// Task represents an individual unit of work within a Run DAG.
type Task struct {
	ID                 uuid.UUID         `json:"id"`
	RunID              uuid.UUID         `json:"run_id"`
	TaskKey            string            `json:"task_key"`
	Name               string            `json:"name"`
	Runtime            Runtime           `json:"runtime"`
	Image              string            `json:"image"`
	Command            []string          `json:"command"`
	Env                map[string]string `json:"env,omitempty"`
	CPUMillicores      int32             `json:"cpu_millicores"`
	MemoryMB           int32             `json:"memory_mb"`
	PIDsLimit          int32             `json:"pids_limit"`
	TimeoutSeconds     int32             `json:"timeout_seconds"`
	NetworkDisabled    bool              `json:"network_disabled"`
	State              string            `json:"state"`
	Attempt            int32             `json:"attempt"`
	MaxAttempts        int32             `json:"max_attempts"`
	LeaseEpoch         int64             `json:"lease_epoch"`
	WorkerID           *string           `json:"worker_id,omitempty"`
	LeaseExpiresAt     *time.Time        `json:"lease_expires_at,omitempty"`
	AvailableAt        time.Time         `json:"available_at"`
	ClaimedAt          *time.Time        `json:"claimed_at,omitempty"`
	ContainerStartedAt *time.Time        `json:"container_started_at,omitempty"`
	ExitCode           *int32            `json:"exit_code,omitempty"`
	ErrorMessage       *string           `json:"error_message,omitempty"`
	OutputTruncated    bool              `json:"output_truncated"`
	CreatedAt          time.Time         `json:"created_at"`
	StartedAt          *time.Time        `json:"started_at,omitempty"`
	FinishedAt         *time.Time        `json:"finished_at,omitempty"`
	UpdatedAt          time.Time         `json:"updated_at"`
	Timing             *TaskTiming       `json:"timing,omitempty"`
	Diagnostic         *TaskDiagnostic   `json:"diagnostic,omitempty"`
}

// TaskEdge represents a directed dependency from ParentTaskID to ChildTaskID.
type TaskEdge struct {
	RunID        uuid.UUID `json:"run_id"`
	ParentTaskID uuid.UUID `json:"parent_task_id"`
	ChildTaskID  uuid.UUID `json:"child_task_id"`
}

// TaskLog represents a single persisted output chunk for a task attempt.
type TaskLog struct {
	ID        int64     `json:"id"`
	TaskID    uuid.UUID `json:"task_id"`
	Attempt   int32     `json:"attempt"`
	Stream    string    `json:"stream"`
	Chunk     string    `json:"chunk"`
	CreatedAt time.Time `json:"created_at"`
}

// Worker represents a registered execution worker node.
type Worker struct {
	ID              string    `json:"id"`
	Hostname        string    `json:"hostname"`
	Runtime         string    `json:"runtime"`
	Status          string    `json:"status"`
	Concurrency     int32     `json:"concurrency"`
	LastHeartbeatAt time.Time `json:"last_heartbeat_at"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// CreateRunRequest describes a new run and its task DAG specification.
type CreateRunRequest struct {
	Name           string     `json:"name"`
	IdempotencyKey string     `json:"idempotency_key,omitempty"`
	Tasks          []TaskSpec `json:"tasks"`
}

// TaskSpec describes a single task node in a CreateRunRequest.
type TaskSpec struct {
	Key             string            `json:"key"`
	Name            string            `json:"name"`
	Runtime         Runtime           `json:"runtime,omitempty"`
	Image           string            `json:"image"`
	Command         []string          `json:"command"`
	Env             map[string]string `json:"env,omitempty"`
	DependsOn       []string          `json:"depends_on,omitempty"`
	CPUMillicores   int32             `json:"cpu_millicores"`
	MemoryMB        int32             `json:"memory_mb"`
	PIDsLimit       int32             `json:"pids_limit"`
	TimeoutSeconds  int32             `json:"timeout_seconds"`
	MaxAttempts     int32             `json:"max_attempts"`
	NetworkDisabled *bool             `json:"network_disabled,omitempty"`
}

// ValidatedEdge is a directed edge between normalized task keys.
type ValidatedEdge struct {
	ParentKey string
	ChildKey  string
}

// ValidatedDAG holds the verified topological structure and root tasks of a CreateRunRequest.
type ValidatedDAG struct {
	RootKeys         map[string]bool
	TopologicalOrder []string
	Edges            []ValidatedEdge
}
