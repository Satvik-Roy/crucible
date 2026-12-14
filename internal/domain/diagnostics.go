package domain

import (
	"fmt"
	"strings"
	"time"
)

// ComputeTaskTiming computes non-negative millisecond phase latencies for a task's current/latest attempt.
// Returns nil when the task has not been claimed yet (or was reset back to ready/pending).
func ComputeTaskTiming(task Task) *TaskTiming {
	if task.ClaimedAt == nil {
		return nil
	}

	timing := &TaskTiming{}
	queueWait := nonNegativeMillis(task.ClaimedAt.Sub(task.AvailableAt))
	timing.QueueWaitMs = &queueWait

	if task.ContainerStartedAt != nil {
		boot := nonNegativeMillis(task.ContainerStartedAt.Sub(*task.ClaimedAt))
		timing.SandboxBootMs = &boot

		if task.FinishedAt != nil {
			exec := nonNegativeMillis(task.FinishedAt.Sub(*task.ContainerStartedAt))
			timing.ExecutionMs = &exec
		}
	}

	if task.FinishedAt != nil {
		total := nonNegativeMillis(task.FinishedAt.Sub(task.AvailableAt))
		timing.TotalMs = &total
	}

	return timing
}

// ClassifyTaskDiagnostic deterministically maps task execution outcomes, resource kills,
// cancellation, truncation, artifact errors, and failover epochs into an operator-facing diagnostic.
func ClassifyTaskDiagnostic(task Task) *TaskDiagnostic {
	rawErr := ""
	if task.ErrorMessage != nil {
		rawErr = strings.TrimSpace(*task.ErrorMessage)
	}
	errLower := strings.ToLower(rawErr)

	if task.State == TaskStateCancelled || errLower == "cancelled by operator" {
		return &TaskDiagnostic{
			Code:     "RUN_CANCELLED",
			Title:    "Cancelled by Operator",
			Summary:  "Task execution was cancelled by an operator via POST /v1/runs/{id}/cancel.",
			Severity: "warning",
		}
	}

	if task.State == TaskStatusFailed && strings.Contains(errLower, "upstream task") {
		return &TaskDiagnostic{
			Code:     "UPSTREAM_CASCADE_FAILED",
			Title:    "Blocked by Upstream Dead-Letter",
			Summary:  "Task never executed because an upstream dependency moved to dead_letter (" + rawErr + ").",
			Severity: "error",
		}
	}

	if task.State == TaskStatusSucceeded {
		if task.OutputTruncated {
			suffix := ""
			if int64(task.Attempt) < task.LeaseEpoch {
				suffix = fmt.Sprintf(" Recovered across worker failover at epoch %d.", task.LeaseEpoch)
			}
			return &TaskDiagnostic{
				Code:     "OUTPUT_TRUNCATED",
				Title:    "Succeeded (Log Output Truncated)",
				Summary:  "Task exited 0, but stdout/stderr exceeded MAX_LOG_BYTES_PER_ATTEMPT and excess bytes were safely drained." + suffix,
				Severity: "warning",
			}
		}
		if task.Attempt > 0 && int64(task.Attempt) < task.LeaseEpoch {
			return &TaskDiagnostic{
				Code:     "LEASE_FAILOVER_RECOVERED",
				Title:    "Recovered Across Worker Failover / Replay",
				Summary:  fmt.Sprintf("Task succeeded on attempt %d after recovering from a reaped lease or operator replay (lease_epoch=%d).", task.Attempt, task.LeaseEpoch),
				Severity: "info",
			}
		}
		return nil
	}

	if strings.Contains(errLower, "oom killed") {
		return &TaskDiagnostic{
			Code:  "OOM_KILLED",
			Title: "Memory Limit Exceeded (OOM 137)",
			Summary: fmt.Sprintf(
				"Container exceeded its %d MiB memory+swap cgroup ceiling and was SIGKILLed by the kernel (exit 137).",
				task.MemoryMB,
			),
			Severity: "error",
		}
	}

	if strings.Contains(errLower, "timed out after") || strings.Contains(errLower, "timeout") {
		return &TaskDiagnostic{
			Code:     "TIMEOUT_EXCEEDED",
			Title:    "Wall-Clock Timeout Exceeded",
			Summary:  fmt.Sprintf("Execution exceeded the %ds wall-clock timeout and was terminated cleanly.", task.TimeoutSeconds),
			Severity: "error",
		}
	}

	if task.ExitCode != nil && *task.ExitCode == 137 && task.State != TaskStatusSucceeded {
		return &TaskDiagnostic{
			Code:  "OOM_KILLED",
			Title: "Memory Limit Exceeded (OOM 137)",
			Summary: fmt.Sprintf(
				"Container was terminated with SIGKILL (exit 137), typically due to exceeding the %d MiB memory+swap ceiling.",
				task.MemoryMB,
			),
			Severity: "error",
		}
	}

	if strings.Contains(errLower, "pids") ||
		strings.Contains(errLower, "eagain") ||
		strings.Contains(errLower, "fork") ||
		strings.Contains(errLower, "resource temporarily unavailable") ||
		strings.Contains(errLower, "blockingioerror") {
		return &TaskDiagnostic{
			Code:     "PIDS_LIMIT_EXCEEDED",
			Title:    "Process / Fork Limit Enforced",
			Summary:  fmt.Sprintf("Sandbox hit its cgroup pids_limit (%d processes) or fork ceiling.", task.PIDsLimit),
			Severity: "error",
		}
	}

	if strings.Contains(errLower, "artifact") || strings.Contains(errLower, "parent inputs exceed") {
		return &TaskDiagnostic{
			Code:     "ARTIFACT_VIOLATION",
			Title:    "DAG Artifact Contract Violation",
			Summary:  fmt.Sprintf("Artifact validation failed: %s (limit <= 64 KiB JSON per task, <= 96 KiB combined child inputs).", rawErr),
			Severity: "error",
		}
	}

	if strings.Contains(errLower, "network") ||
		strings.Contains(errLower, "unreachable") ||
		strings.Contains(errLower, "connection refused") ||
		strings.Contains(errLower, "name resolution") {
		return &TaskDiagnostic{
			Code:     "NETWORK_BLOCKED",
			Title:    "Outbound Network Blocked / Unreachable",
			Summary:  fmt.Sprintf("Network access failed with network_disabled=%t (%s).", task.NetworkDisabled, rawErr),
			Severity: "error",
		}
	}

	if strings.Contains(errLower, "lease expired") {
		sev := "warning"
		if task.State == TaskStatusDeadLetter {
			sev = "error"
		}
		return &TaskDiagnostic{
			Code:     "LEASE_EXPIRED",
			Title:    "Worker Lease Expired (Failover Reap)",
			Summary:  fmt.Sprintf("Worker failed to renew lease; reaper fenced the stale epoch (attempt %d/%d, epoch %d).", task.Attempt, task.MaxAttempts, task.LeaseEpoch),
			Severity: sev,
		}
	}

	if task.OutputTruncated && (task.State == TaskStatusDeadLetter || task.State == TaskStatusFailed) {
		return &TaskDiagnostic{
			Code:     "OUTPUT_TRUNCATED",
			Title:    "Task Failed (Output Truncated)",
			Summary:  fmt.Sprintf("Task failed (%s) while exceeding the per-attempt log byte ceiling.", rawErr),
			Severity: "error",
		}
	}

	if rawErr != "" || task.State == TaskStatusDeadLetter || task.State == TaskStatusFailed {
		sev := "error"
		if task.State == TaskStatusReady || task.State == TaskStatusRunning {
			sev = "warning"
		}
		title := "Task Execution Failed"
		if task.ExitCode != nil {
			title = fmt.Sprintf("Process Exited With Status %d", *task.ExitCode)
		}
		summary := rawErr
		if summary == "" {
			summary = fmt.Sprintf("Task failed on attempt %d/%d.", task.Attempt, task.MaxAttempts)
		}
		return &TaskDiagnostic{
			Code:     "EXECUTION_FAILED",
			Title:    title,
			Summary:  summary,
			Severity: sev,
		}
	}

	return nil
}

func nonNegativeMillis(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return d.Milliseconds()
}
