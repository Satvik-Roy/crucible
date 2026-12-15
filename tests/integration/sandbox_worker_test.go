package integration_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/sandbox"
	"github.com/Satvik-Roy/crucible/internal/store"
	"github.com/Satvik-Roy/crucible/internal/worker"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
	"github.com/google/uuid"
)

func setupWorkerTest(t *testing.T, concurrency int, maxLogBytes int64) (*store.Store, config.WorkerConfig, *sandbox.DockerRuntime, *client.Client) {
	t.Helper()

	s, _ := setupTestStore(t)
	dsn := os.Getenv("DATABASE_URL")

	workerID := "test-worker-" + uuid.NewString()[:8]
	dockerRT, err := sandbox.NewDockerRuntime(workerID, []string{"alpine:3.20", "python:3.12-alpine"})
	if err != nil {
		t.Fatalf("NewDockerRuntime failed: %v", err)
	}

	dockerCli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		_ = dockerRT.Close()
		t.Fatalf("create docker verify client: %v", err)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = dockerRT.CleanupOrphans(ctx, "")
		_ = dockerRT.Close()
		_ = dockerCli.Close()
	})

	cfg := config.WorkerConfig{
		DatabaseURL:           dsn,
		WorkerID:              workerID,
		WorkerConcurrency:     concurrency,
		WorkerRuntimeMode:     domain.RuntimeModeDocker,
		LeaseTTL:              10 * time.Second,
		HeartbeatInterval:     1 * time.Second,
		PollInterval:          100 * time.Millisecond,
		ShutdownGrace:         5 * time.Second,
		MaxLogBytesPerAttempt: maxLogBytes,
		LogFlushInterval:      50 * time.Millisecond,
		LogFlushBatchBytes:    4096,
		DockerAllowedImages:   []string{"alpine:3.20", "python:3.12-alpine"},
	}

	return s, cfg, dockerRT, dockerCli
}

func startTestWorkerPool(t *testing.T, s *store.Store, cfg config.WorkerConfig, dockerRT *sandbox.DockerRuntime) func() {
	t.Helper()

	runtimes := map[domain.Runtime]sandbox.Runtime{
		domain.RuntimeDocker: dockerRT,
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	pool, err := worker.NewPool(cfg, s, runtimes, logger)
	if err != nil {
		t.Fatalf("worker.NewPool failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- pool.Run(ctx)
	}()

	return func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("pool.Run exited with error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for worker pool shutdown")
		}
	}
}

func waitForRunTerminal(t *testing.T, s *store.Store, runID uuid.UUID, timeout time.Duration) *domain.Run {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		run, err := s.GetRun(ctx, runID)
		cancel()
		if err != nil {
			t.Fatalf("GetRun(%s) failed: %v", runID, err)
		}
		if run.Status == domain.RunStatusSucceeded || run.Status == domain.RunStatusFailed || run.Status == domain.RunStatusCancelled {
			return run
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for run %s to reach terminal state", runID)
	return nil
}

func assertZeroCrucibleContainers(t *testing.T, cli *client.Client) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctrs, err := cli.ContainerList(ctx, container.ListOptions{
		All:     true,
		Filters: filters.NewArgs(filters.Arg("label", "crucible.managed=true")),
	})
	if err != nil {
		t.Fatalf("ContainerList failed: %v", err)
	}
	if len(ctrs) != 0 {
		t.Fatalf("expected 0 leftover crucible.managed=true containers, found %d", len(ctrs))
	}
}

func TestDockerAdversarial_OOMBomb(t *testing.T) {
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 1, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	ctx := context.Background()
	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "oom-bomb",
		Tasks: []domain.TaskSpec{
			{
				Key:            "oom",
				Name:           "oom-bomb",
				Runtime:        domain.RuntimeDocker,
				Image:          "python:3.12-alpine",
				Command:        []string{"python3", "-c", "x = bytearray(64 * 1024 * 1024); print(len(x))"},
				CPUMillicores:  500,
				MemoryMB:       32,
				PIDsLimit:      32,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}

	finalRun := waitForRunTerminal(t, s, run.ID, 25*time.Second)
	if finalRun.Status != domain.RunStatusFailed {
		t.Fatalf("expected run failed on OOM, got %s", finalRun.Status)
	}
	tk := finalRun.Tasks[0]
	if tk.State != domain.TaskStatusDeadLetter {
		t.Fatalf("expected task dead_letter, got %s", tk.State)
	}
	if tk.ExitCode == nil || *tk.ExitCode != 137 {
		t.Fatalf("expected OOM exit code 137, got %v", tk.ExitCode)
	}
}

func TestDockerAdversarial_ForkBomb(t *testing.T) {
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 1, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	ctx := context.Background()
	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "fork-bomb",
		Tasks: []domain.TaskSpec{
			{
				Key:     "fork",
				Name:    "fork-bomb",
				Runtime: domain.RuntimeDocker,
				Image:   "python:3.12-alpine",
				Command: []string{
					"python3", "-c",
					"import os, time\nfor _ in range(64):\n    pid = os.fork()\n    if pid == 0:\n        time.sleep(5)\n        os._exit(0)\n",
				},
				CPUMillicores:  500,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 4,
				MaxAttempts:    1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}

	finalRun := waitForRunTerminal(t, s, run.ID, 15*time.Second)
	if finalRun.Status != domain.RunStatusFailed {
		t.Fatalf("expected run failed on fork bomb, got %s", finalRun.Status)
	}
	tk := finalRun.Tasks[0]
	if tk.State != domain.TaskStatusDeadLetter {
		t.Fatalf("expected task dead_letter, got %s", tk.State)
	}
}

func TestDockerAdversarial_StdoutFloodWithNULBytes(t *testing.T) {
	const maxLogBytes = 32768
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 1, maxLogBytes)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	ctx := context.Background()
	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "stdout-flood",
		Tasks: []domain.TaskSpec{
			{
				Key:            "flood",
				Name:           "stdout-flood",
				Runtime:        domain.RuntimeDocker,
				Image:          "python:3.12-alpine",
				Command:        []string{"python3", "-c", "import sys; sys.stdout.buffer.write(b'A\\x00' * (1024 * 1024)); sys.stdout.buffer.flush()"},
				CPUMillicores:  500,
				MemoryMB:       64,
				PIDsLimit:      32,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}

	finalRun := waitForRunTerminal(t, s, run.ID, 25*time.Second)
	if finalRun.Status != domain.RunStatusSucceeded {
		t.Fatalf("expected run succeeded, got %s (task err: %v)", finalRun.Status, finalRun.Tasks[0].ErrorMessage)
	}
	tk := finalRun.Tasks[0]
	if !tk.OutputTruncated {
		t.Fatalf("expected task.OutputTruncated=true after 2 MiB stdout flood")
	}

	logs, err := s.ListTaskLogs(ctx, tk.ID, 0, 1000)
	if err != nil {
		t.Fatalf("ListTaskLogs failed: %v", err)
	}
	if len(logs) == 0 {
		t.Fatalf("expected persisted logs")
	}

	var stdoutBytes int
	var hasTruncNotice bool
	for _, entry := range logs {
		if strings.ContainsRune(entry.Chunk, 0) {
			t.Fatalf("persisted log chunk contains NUL byte")
		}
		switch entry.Stream {
		case domain.LogStreamStdout:
			stdoutBytes += len(entry.Chunk)
		case domain.LogStreamSystem:
			if strings.Contains(entry.Chunk, "truncated") {
				hasTruncNotice = true
			}
		}
	}
	if stdoutBytes > maxLogBytes {
		t.Fatalf("persisted stdout bytes %d exceeded cap %d", stdoutBytes, maxLogBytes)
	}
	if !hasTruncNotice {
		t.Fatalf("expected system truncation notice in task_logs")
	}
}

func TestDockerAdversarial_NetworkExfiltrationBlocked(t *testing.T) {
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 1, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	networkDisabled := true
	ctx := context.Background()
	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "network-blocked",
		Tasks: []domain.TaskSpec{
			{
				Key:             "exfil",
				Name:            "network-exfil",
				Runtime:         domain.RuntimeDocker,
				Image:           "python:3.12-alpine",
				Command:         []string{"python3", "-c", "import socket; socket.create_connection(('1.1.1.1', 80), timeout=2)"},
				CPUMillicores:   250,
				MemoryMB:        64,
				PIDsLimit:       16,
				TimeoutSeconds:  10,
				MaxAttempts:     1,
				NetworkDisabled: &networkDisabled,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}

	finalRun := waitForRunTerminal(t, s, run.ID, 15*time.Second)
	if finalRun.Status != domain.RunStatusFailed {
		t.Fatalf("expected run failed when network_disabled=true, got %s", finalRun.Status)
	}
	tk := finalRun.Tasks[0]
	if tk.State != domain.TaskStatusDeadLetter {
		t.Fatalf("expected task dead_letter, got %s", tk.State)
	}
	if tk.ExitCode == nil || *tk.ExitCode == 0 {
		t.Fatalf("expected non-zero exit code when network blocked, got %v", tk.ExitCode)
	}
}

func TestDockerAdversarial_WallClockTimeout(t *testing.T) {
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 1, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	ctx := context.Background()
	start := time.Now()
	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "wall-clock-timeout",
		Tasks: []domain.TaskSpec{
			{
				Key:            "sleeper",
				Name:           "sleeper",
				Runtime:        domain.RuntimeDocker,
				Image:          "alpine:3.20",
				Command:        []string{"sh", "-c", "sleep 30"},
				CPUMillicores:  250,
				MemoryMB:       32,
				PIDsLimit:      16,
				TimeoutSeconds: 2,
				MaxAttempts:    1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}

	finalRun := waitForRunTerminal(t, s, run.ID, 15*time.Second)
	elapsed := time.Since(start)
	if elapsed > 8*time.Second {
		t.Fatalf("expected timeout kill in ~2-3s, took %s", elapsed)
	}
	if finalRun.Status != domain.RunStatusFailed {
		t.Fatalf("expected run failed on timeout, got %s", finalRun.Status)
	}
	tk := finalRun.Tasks[0]
	if tk.State != domain.TaskStatusDeadLetter {
		t.Fatalf("expected task dead_letter, got %s", tk.State)
	}
	if tk.ErrorMessage == nil || !strings.Contains(*tk.ErrorMessage, "timed out") {
		t.Fatalf("expected timeout error message, got %v", tk.ErrorMessage)
	}
}

func TestWorkerPoolE2E_PythonDiamondDAG(t *testing.T) {
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 2, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	pyTask := func(key string, deps ...string) domain.TaskSpec {
		return domain.TaskSpec{
			Key:            key,
			Name:           "py-" + key,
			Runtime:        domain.RuntimeDocker,
			Image:          "python:3.12-alpine",
			Command:        []string{"python3", "-c", fmt.Sprintf("print('hello from %s')", key)},
			DependsOn:      deps,
			CPUMillicores:  250,
			MemoryMB:       64,
			PIDsLimit:      32,
			TimeoutSeconds: 15,
			MaxAttempts:    1,
		}
	}

	ctx := context.Background()
	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "python-diamond-dag",
		Tasks: []domain.TaskSpec{
			pyTask("root"),
			pyTask("left", "root"),
			pyTask("right", "root"),
			pyTask("join", "left", "right"),
		},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}

	finalRun := waitForRunTerminal(t, s, run.ID, 30*time.Second)
	if finalRun.Status != domain.RunStatusSucceeded {
		t.Fatalf("expected diamond DAG run succeeded, got %s", finalRun.Status)
	}

	for _, tk := range finalRun.Tasks {
		if tk.State != domain.TaskStatusSucceeded {
			t.Fatalf("expected task %s succeeded, got %s", tk.TaskKey, tk.State)
		}
		logs, err := s.ListTaskLogs(ctx, tk.ID, 0, 100)
		if err != nil {
			t.Fatalf("ListTaskLogs(%s) failed: %v", tk.TaskKey, err)
		}
		var combined strings.Builder
		for _, entry := range logs {
			combined.WriteString(entry.Chunk)
		}
		expectedMsg := "hello from " + tk.TaskKey
		if !strings.Contains(combined.String(), expectedMsg) {
			t.Fatalf("expected task %s logs to contain %q, got %q", tk.TaskKey, expectedMsg, combined.String())
		}
	}
}

func TestLocalRuntime_ProcessGroupKillSubshellOnTimeout(t *testing.T) {
	rt := sandbox.NewLocalRuntime()
	pidFile := filepath.Join(t.TempDir(), "subshell.pid")

	sink := sandbox.NewBoundedLogSink(16384, 20*time.Millisecond, 1024, nil)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sink.Close(ctx)
	}()

	task := domain.Task{
		ID:             uuid.New(),
		RunID:          uuid.New(),
		TaskKey:        "local-pgid-timeout",
		Runtime:        domain.RuntimeLocal,
		Command:        []string{"sh", "-c", fmt.Sprintf("sleep 25 & echo $! > %q; wait", pidFile)},
		TimeoutSeconds: 1,
	}

	res, err := rt.Execute(context.Background(), task, nil, sink)
	if err != nil {
		t.Fatalf("LocalRuntime.Execute returned unexpected error: %v", err)
	}
	if !res.TimedOut {
		t.Fatalf("expected res.TimedOut=true, got %+v", res)
	}

	rawPID, readErr := os.ReadFile(pidFile)
	if readErr != nil {
		t.Fatalf("failed to read child subshell pid file: %v", readErr)
	}
	childPID, convErr := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if convErr != nil {
		t.Fatalf("parse child pid %q: %v", string(rawPID), convErr)
	}

	// Verify the spawned child process is dead (reaped or ESRCH after -pgid SIGKILL).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		killErr := syscall.Kill(childPID, 0)
		if killErr == syscall.ESRCH {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("child subshell pid %d is still alive after LocalRuntime timeout kill", childPID)
}

func TestDockerCleanupOrphans_WorkerIsolationNoFratricide(t *testing.T) {
	dockerCli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatalf("create docker client: %v", err)
	}
	defer func() {
		_ = dockerCli.Close()
	}()

	w1ID := "fratricide-w1-" + uuid.NewString()[:8]
	w2ID := "fratricide-w2-" + uuid.NewString()[:8]

	rtW1, err := sandbox.NewDockerRuntime(w1ID, []string{"alpine:3.20"})
	if err != nil {
		t.Fatalf("NewDockerRuntime(w1): %v", err)
	}
	defer func() {
		_ = rtW1.Close()
	}()

	rtW2, err := sandbox.NewDockerRuntime(w2ID, []string{"alpine:3.20"})
	if err != nil {
		t.Fatalf("NewDockerRuntime(w2): %v", err)
	}
	defer func() {
		_ = rtW2.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Create and start an active container owned by worker-1.
	w1Resp, err := dockerCli.ContainerCreate(ctx, &container.Config{
		Image: "alpine:3.20",
		Cmd:   []string{"sh", "-c", "sleep 30"},
		Labels: map[string]string{
			"crucible.managed":   "true",
			"crucible.worker_id": w1ID,
		},
	}, &container.HostConfig{AutoRemove: false}, nil, nil, "")
	if err != nil {
		t.Fatalf("create worker-1 container: %v", err)
	}
	w1CtrID := w1Resp.ID
	defer func() {
		rmCtx, rmCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer rmCancel()
		_ = dockerCli.ContainerRemove(rmCtx, w1CtrID, container.RemoveOptions{Force: true})
	}()
	if err := dockerCli.ContainerStart(ctx, w1CtrID, container.StartOptions{}); err != nil {
		t.Fatalf("start worker-1 container: %v", err)
	}

	// Create an orphan container owned by worker-2.
	w2Resp, err := dockerCli.ContainerCreate(ctx, &container.Config{
		Image: "alpine:3.20",
		Cmd:   []string{"true"},
		Labels: map[string]string{
			"crucible.managed":   "true",
			"crucible.worker_id": w2ID,
		},
	}, &container.HostConfig{AutoRemove: false}, nil, nil, "")
	if err != nil {
		t.Fatalf("create worker-2 container: %v", err)
	}
	w2CtrID := w2Resp.ID
	defer func() {
		rmCtx, rmCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer rmCancel()
		_ = dockerCli.ContainerRemove(rmCtx, w2CtrID, container.RemoveOptions{Force: true})
	}()

	// CleanupOrphans for worker-2 MUST remove worker-2's container and NEVER touch worker-1's live container.
	removedW2, err := rtW2.CleanupOrphans(ctx, w2ID)
	if err != nil {
		t.Fatalf("CleanupOrphans(w2ID): %v", err)
	}
	if removedW2 != 1 {
		t.Fatalf("expected 1 container removed for worker-2, got %d", removedW2)
	}

	// Empty workerID on rtW2 defaults to rtW2's own workerID and still must not touch worker-1.
	removedW2Default, err := rtW2.CleanupOrphans(ctx, "")
	if err != nil {
		t.Fatalf("CleanupOrphans(empty): %v", err)
	}
	if removedW2Default != 0 {
		t.Fatalf("expected 0 containers removed on second worker-2 sweep, got %d", removedW2Default)
	}

	// Verify worker-1's container is still running!
	inspectW1, err := dockerCli.ContainerInspect(ctx, w1CtrID)
	if err != nil {
		t.Fatalf("expected worker-1 container %s to remain alive, inspect failed: %v", w1CtrID, err)
	}
	if inspectW1.State == nil || !inspectW1.State.Running {
		t.Fatalf("expected worker-1 container %s to still be running, got state=%+v", w1CtrID, inspectW1.State)
	}

	// Clean up worker-1 container via rtW1.CleanupOrphans.
	removedW1, err := rtW1.CleanupOrphans(ctx, w1ID)
	if err != nil {
		t.Fatalf("CleanupOrphans(w1ID): %v", err)
	}
	if removedW1 != 1 {
		t.Fatalf("expected 1 container removed for worker-1, got %d", removedW1)
	}
}
