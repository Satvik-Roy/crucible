package domain

import (
	"testing"
	"time"
)

func TestComputeTaskTiming(t *testing.T) {
	base := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	t.Run("unclaimed task returns nil", func(t *testing.T) {
		tk := Task{AvailableAt: base}
		if got := ComputeTaskTiming(tk); got != nil {
			t.Fatalf("expected nil timing for unclaimed task, got %+v", got)
		}
	})

	t.Run("in-progress claimed before container start", func(t *testing.T) {
		claimed := base.Add(25 * time.Millisecond)
		tk := Task{
			AvailableAt: base,
			ClaimedAt:   &claimed,
		}
		got := ComputeTaskTiming(tk)
		if got == nil || got.QueueWaitMs == nil || *got.QueueWaitMs != 25 {
			t.Fatalf("expected QueueWaitMs=25, got %+v", got)
		}
		if got.SandboxBootMs != nil || got.ExecutionMs != nil || got.TotalMs != nil {
			t.Fatalf("expected nil boot/exec/total while booting, got %+v", got)
		}
	})

	t.Run("full completed timing clamps negative skew", func(t *testing.T) {
		earlierClaim := base.Add(-10 * time.Millisecond)
		booted := earlierClaim.Add(85 * time.Millisecond)
		finished := booted.Add(410 * time.Millisecond)
		tk := Task{
			AvailableAt:        base,
			ClaimedAt:          &earlierClaim,
			ContainerStartedAt: &booted,
			FinishedAt:         &finished,
		}
		got := ComputeTaskTiming(tk)
		if got == nil {
			t.Fatalf("expected non-nil timing")
		}
		if got.QueueWaitMs == nil || *got.QueueWaitMs != 0 {
			t.Fatalf("expected clamped QueueWaitMs=0, got %v", got.QueueWaitMs)
		}
		if got.SandboxBootMs == nil || *got.SandboxBootMs != 85 {
			t.Fatalf("expected SandboxBootMs=85, got %v", got.SandboxBootMs)
		}
		if got.ExecutionMs == nil || *got.ExecutionMs != 410 {
			t.Fatalf("expected ExecutionMs=410, got %v", got.ExecutionMs)
		}
		if got.TotalMs == nil || *got.TotalMs != 485 {
			t.Fatalf("expected TotalMs=485, got %v", got.TotalMs)
		}
	})
}

func TestClassifyTaskDiagnostic(t *testing.T) {
	exit1 := int32(1)
	exit137 := int32(137)
	exit0 := int32(0)

	cases := []struct {
		name         string
		task         Task
		wantNil      bool
		wantCode     string
		wantSeverity string
	}{
		{
			name:    "clean succeeded returns nil",
			task:    Task{State: TaskStatusSucceeded, Attempt: 1, LeaseEpoch: 1, ExitCode: &exit0},
			wantNil: true,
		},
		{
			name: "oom exit 137",
			task: Task{
				State:        TaskStatusDeadLetter,
				MemoryMB:     32,
				ExitCode:     &exit137,
				ErrorMessage: ptrStr("container OOM killed (exit code 137)"),
			},
			wantCode:     "OOM_KILLED",
			wantSeverity: "error",
		},
		{
			name: "wall-clock timeout",
			task: Task{
				State:          TaskStatusDeadLetter,
				TimeoutSeconds: 2,
				ExitCode:       &exit137,
				ErrorMessage:   ptrStr("task timed out after 2s"),
			},
			wantCode:     "TIMEOUT_EXCEEDED",
			wantSeverity: "error",
		},
		{
			name: "pids limit eagain",
			task: Task{
				State:        TaskStatusDeadLetter,
				PIDsLimit:    16,
				ExitCode:     &exit1,
				ErrorMessage: ptrStr("BlockingIOError: [Errno 11] Resource temporarily unavailable (pids limit)"),
			},
			wantCode:     "PIDS_LIMIT_EXCEEDED",
			wantSeverity: "error",
		},
		{
			name: "artifact violation",
			task: Task{
				State:        TaskStatusDeadLetter,
				ExitCode:     &exit0,
				ErrorMessage: ptrStr("artifact exceeds maximum allowed size"),
			},
			wantCode:     "ARTIFACT_VIOLATION",
			wantSeverity: "error",
		},
		{
			name: "network failure",
			task: Task{
				State:           TaskStatusDeadLetter,
				NetworkDisabled: true,
				ExitCode:        &exit1,
				ErrorMessage:    ptrStr("OSError: [Errno 101] Network is unreachable"),
			},
			wantCode:     "NETWORK_BLOCKED",
			wantSeverity: "error",
		},
		{
			name: "operator cancellation",
			task: Task{
				State:        TaskStateCancelled,
				ErrorMessage: ptrStr("cancelled by operator"),
			},
			wantCode:     "RUN_CANCELLED",
			wantSeverity: "warning",
		},
		{
			name: "succeeded with output truncation",
			task: Task{
				State:           TaskStatusSucceeded,
				Attempt:         1,
				LeaseEpoch:      1,
				ExitCode:        &exit0,
				OutputTruncated: true,
			},
			wantCode:     "OUTPUT_TRUNCATED",
			wantSeverity: "warning",
		},
		{
			name: "succeeded across lease failover",
			task: Task{
				State:        TaskStatusSucceeded,
				Attempt:      2,
				LeaseEpoch:   3,
				ExitCode:     &exit0,
				ErrorMessage: ptrStr("lease expired"),
			},
			wantCode:     "LEASE_FAILOVER_RECOVERED",
			wantSeverity: "info",
		},
		{
			name: "retryable lease expired",
			task: Task{
				State:        TaskStatusReady,
				Attempt:      1,
				MaxAttempts:  3,
				LeaseEpoch:   2,
				ErrorMessage: ptrStr("lease expired"),
			},
			wantCode:     "LEASE_EXPIRED",
			wantSeverity: "warning",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyTaskDiagnostic(tc.task)
			if tc.wantNil {
				if got != nil {
					t.Fatalf("expected nil diagnostic, got %+v", got)
				}
				return
			}
			if got == nil {
				t.Fatalf("expected non-nil diagnostic %q", tc.wantCode)
			}
			if got.Code != tc.wantCode {
				t.Fatalf("Code = %q, want %q (diag=%+v)", got.Code, tc.wantCode, got)
			}
			if got.Severity != tc.wantSeverity {
				t.Fatalf("Severity = %q, want %q", got.Severity, tc.wantSeverity)
			}
			if got.Title == "" || got.Summary == "" {
				t.Fatalf("expected non-empty Title and Summary: %+v", got)
			}
		})
	}
}

func ptrStr(s string) *string {
	return &s
}
