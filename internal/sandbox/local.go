package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"syscall"
	"time"

	"crucible/internal/domain"
)

// LocalRuntime executes tasks directly on the worker host inside an isolated process group (Setpgid),
// streaming stdout/stderr into BoundedLogSink and killing the full process group on timeout or cancellation.
type LocalRuntime struct{}

// NewLocalRuntime constructs a LocalRuntime.
func NewLocalRuntime() *LocalRuntime {
	return &LocalRuntime{}
}

// Name returns domain.RuntimeLocal.
func (r *LocalRuntime) Name() domain.Runtime {
	return domain.RuntimeLocal
}

// Execute runs task.Command inside a dedicated process group and kills -pgid on timeout or cancellation.
func (r *LocalRuntime) Execute(ctx context.Context, task domain.Task, sink *BoundedLogSink) (ExecutionResult, error) {
	startTime := time.Now()
	if len(task.Command) == 0 {
		return ExecutionResult{
			ExitCode:     1,
			Duration:     time.Since(startTime),
			ErrorMessage: "command is required for local runtime",
		}, fmt.Errorf("%w: empty local command", domain.ErrInvalidDAG)
	}

	runCtx, runCancel := context.WithTimeout(ctx, time.Duration(task.TimeoutSeconds)*time.Second)
	defer runCancel()

	// #nosec G204 -- local runtime intentionally executes configured task command inside an isolated process group
	cmd := exec.Command(task.Command[0], task.Command[1:]...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Stdout = sink.StdoutWriter()
	cmd.Stderr = sink.StderrWriter()

	env := append([]string{}, os.Environ()...)
	extraKeys := make([]string, 0, len(task.Env))
	for k := range task.Env {
		extraKeys = append(extraKeys, k)
	}
	sort.Strings(extraKeys)
	for _, k := range extraKeys {
		env = append(env, k+"="+task.Env[k])
	}
	cmd.Env = env

	if err := cmd.Start(); err != nil {
		return ExecutionResult{
			ExitCode:     1,
			Duration:     time.Since(startTime),
			ErrorMessage: fmt.Sprintf("start local process: %v", err),
		}, fmt.Errorf("start local task %s: %w", task.ID, err)
	}

	pgid := cmd.Process.Pid
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- cmd.Wait()
	}()

	var timedOut bool
	var canceled bool
	var waitErr error

	select {
	case waitErr = <-waitDone:
	case <-runCtx.Done():
		if ctx.Err() != nil {
			canceled = true
		} else {
			timedOut = true
		}
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		waitErr = <-waitDone
	}

	res := ExecutionResult{
		TimedOut:        timedOut,
		Canceled:        canceled,
		OutputTruncated: sink.Truncated(),
		Duration:        time.Since(startTime),
	}

	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			res.ExitCode = int32(exitErr.ExitCode()) // #nosec G115 -- POSIX exit codes fit int32
		} else {
			res.ExitCode = 1
		}
	}

	switch {
	case res.TimedOut:
		res.ErrorMessage = fmt.Sprintf("local task timed out after %ds", task.TimeoutSeconds)
	case res.Canceled:
		res.ErrorMessage = "local task execution canceled"
	case waitErr != nil:
		res.ErrorMessage = fmt.Sprintf("local process exited with error: %v", waitErr)
	}

	return res, nil
}

// CleanupOrphans is a no-op for LocalRuntime because process groups are killed and reaped synchronously.
func (r *LocalRuntime) CleanupOrphans(_ context.Context, _ string) (int, error) {
	return 0, nil
}
