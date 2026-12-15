package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Satvik-Roy/crucible/internal/api"
	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/sandbox"
	"github.com/Satvik-Roy/crucible/internal/worker"

	"github.com/google/uuid"
)

func TestTiming_RealDockerExecutionPhaseTimestamps(t *testing.T) {
	s, _, ts := setupTestAPIServer(t)
	_, cfg, dockerRT, dockerCli := setupWorkerWithExistingStore(t, s, 2, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	req := domain.CreateRunRequest{
		Name: "real-docker-timing",
		Tasks: []domain.TaskSpec{
			{
				Key:            "root",
				Name:           "Root Sleep 50ms",
				Runtime:        domain.RuntimeDocker,
				Image:          "alpine:3.20",
				Command:        []string{"sh", "-c", "sleep 0.05 && echo ok"},
				CPUMillicores:  250,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
			{
				Key:            "child",
				Name:           "Child Sleep 50ms",
				Runtime:        domain.RuntimeDocker,
				Image:          "alpine:3.20",
				DependsOn:      []string{"root"},
				Command:        []string{"sh", "-c", "sleep 0.05 && echo child"},
				CPUMillicores:  250,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
		},
	}

	status, body := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs", req, nil)
	if status != http.StatusCreated {
		t.Fatalf("POST /v1/runs expected 201, got %d: %s", status, string(body))
	}
	var created domain.Run
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatalf("decode created run: %v", err)
	}

	_ = waitForRunTerminal(t, s, created.ID, 30*time.Second)

	getStatus, getBody := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/runs/"+created.ID.String(), nil, nil)
	if getStatus != http.StatusOK {
		t.Fatalf("GET /v1/runs/{id} expected 200, got %d: %s", getStatus, string(getBody))
	}
	var fetched domain.Run
	if err := json.Unmarshal(getBody, &fetched); err != nil {
		t.Fatalf("decode fetched run: %v", err)
	}
	if fetched.Status != domain.RunStatusSucceeded || len(fetched.Tasks) != 2 {
		t.Fatalf("expected 2 succeeded tasks, got status=%s tasks=%d", fetched.Status, len(fetched.Tasks))
	}

	for _, tk := range fetched.Tasks {
		if tk.ClaimedAt == nil || tk.ContainerStartedAt == nil || tk.FinishedAt == nil {
			t.Fatalf("task %s missing lifecycle timestamps: claimed=%v started=%v finished=%v",
				tk.TaskKey, tk.ClaimedAt, tk.ContainerStartedAt, tk.FinishedAt)
		}
		if tk.ClaimedAt.Before(tk.AvailableAt) {
			t.Fatalf("task %s claimed_at (%v) < available_at (%v)", tk.TaskKey, tk.ClaimedAt, tk.AvailableAt)
		}
		if tk.ContainerStartedAt.Before(*tk.ClaimedAt) {
			t.Fatalf("task %s container_started_at (%v) < claimed_at (%v)", tk.TaskKey, tk.ContainerStartedAt, tk.ClaimedAt)
		}
		if tk.FinishedAt.Before(*tk.ContainerStartedAt) {
			t.Fatalf("task %s finished_at (%v) < container_started_at (%v)", tk.TaskKey, tk.FinishedAt, tk.ContainerStartedAt)
		}
		if tk.Timing == nil || tk.Timing.QueueWaitMs == nil || tk.Timing.SandboxBootMs == nil ||
			tk.Timing.ExecutionMs == nil || tk.Timing.TotalMs == nil {
			t.Fatalf("task %s missing computed Timing breakdown: %+v", tk.TaskKey, tk.Timing)
		}
		if *tk.Timing.SandboxBootMs <= 0 {
			t.Fatalf("task %s expected positive Docker SandboxBootMs > 0, got %d", tk.TaskKey, *tk.Timing.SandboxBootMs)
		}
		if tk.Diagnostic != nil {
			t.Fatalf("expected clean succeeded task %s to have nil Diagnostic, got %+v", tk.TaskKey, tk.Diagnostic)
		}
	}
}

func TestTiming_MarkContainerStartedFencing(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name:  "timing-fencing",
		Tasks: []domain.TaskSpec{makeTaskSpec("boot-fenced", 2)},
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	claimed1, err := s.ClaimNextTask(ctx, "worker-1", 40*time.Millisecond, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("ClaimNextTask 1: %v", err)
	}
	if claimed1.ClaimedAt == nil || claimed1.ContainerStartedAt != nil {
		t.Fatalf("expected ClaimedAt set and ContainerStartedAt nil on claim: %+v", claimed1)
	}

	if err := s.MarkTaskContainerStarted(ctx, claimed1.ID, "worker-1", claimed1.LeaseEpoch); err != nil {
		t.Fatalf("MarkTaskContainerStarted 1: %v", err)
	}
	afterBoot1, err := s.GetTask(ctx, run.Tasks[0].ID)
	if err != nil || afterBoot1.ContainerStartedAt == nil {
		t.Fatalf("expected ContainerStartedAt persisted after boot 1, err=%v", err)
	}

	// Expire & reap lease -> bumps lease_epoch and clears timing columns back to nil.
	time.Sleep(70 * time.Millisecond)
	reaped, err := s.ReapExpiredLeases(ctx, 50)
	if err != nil || reaped != 1 {
		t.Fatalf("ReapExpiredLeases got reaped=%d err=%v", reaped, err)
	}

	afterReap, err := s.GetTask(ctx, claimed1.ID)
	if err != nil {
		t.Fatalf("GetTask after reap: %v", err)
	}
	if afterReap.ClaimedAt != nil || afterReap.ContainerStartedAt != nil {
		t.Fatalf("expected timing columns reset on retry reap, got claimed=%v started=%v",
			afterReap.ClaimedAt, afterReap.ContainerStartedAt)
	}

	// Stale epoch must be rejected with ErrLeaseLost.
	if err := s.MarkTaskContainerStarted(ctx, claimed1.ID, "worker-1", claimed1.LeaseEpoch); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on stale MarkTaskContainerStarted, got %v", err)
	}

	time.Sleep(25 * time.Millisecond)
	claimed2, err := s.ClaimNextTask(ctx, "worker-2", 5*time.Second, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("ClaimNextTask 2: %v", err)
	}
	if claimed2.ContainerStartedAt != nil || claimed2.ClaimedAt == nil {
		t.Fatalf("expected fresh claim 2 to clear ContainerStartedAt, got %+v", claimed2)
	}
	if err := s.MarkTaskContainerStarted(ctx, claimed2.ID, "worker-2", claimed2.LeaseEpoch); err != nil {
		t.Fatalf("MarkTaskContainerStarted 2: %v", err)
	}
}

func TestChaosAPI_SecurityGateAndTargetedCrashDelivery(t *testing.T) {
	// 1. Default API server (ENABLE_CHAOS_API=false) MUST reject chaos crash with 403 Forbidden.
	_, _, disabledTS := setupTestAPIServer(t)
	mStatus, mBody := doJSONRequest(t, http.MethodGet, disabledTS.URL+"/metrics", nil, nil)
	if mStatus != http.StatusOK {
		t.Fatalf("GET /metrics failed: %d", mStatus)
	}
	var disabledMetrics domain.SystemMetrics
	if err := json.Unmarshal(mBody, &disabledMetrics); err != nil {
		t.Fatalf("decode disabled metrics: %v", err)
	}
	if disabledMetrics.ChaosEnabled {
		t.Fatalf("expected ChaosEnabled=false by default")
	}

	forbidStatus, _ := doJSONRequest(t, http.MethodPost, disabledTS.URL+"/v1/chaos/workers/any-worker/crash", nil, nil)
	if forbidStatus != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden when EnableChaosAPI=false, got %d", forbidStatus)
	}

	// 2. Chaos-enabled API server + 2 listening worker pools (injecable OnChaosCrash, no os.Exit).
	s, _ := setupTestStore(t)
	ctx := context.Background()
	dsn := os.Getenv("DATABASE_URL")

	apiCfg := config.APIConfig{
		APIAddr:              ":0",
		ReaperInterval:       50 * time.Millisecond,
		ReaperBatchSize:      25,
		ReaperBaseBackoff:    10 * time.Millisecond,
		SSEPollInterval:      30 * time.Millisecond,
		SSEHeartbeatInterval: 1 * time.Second,
		EnableChaosAPI:       true,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reaper := api.NewReaperLoop(s, apiCfg.ReaperInterval, apiCfg.ReaperBatchSize, logger)
	srv := api.NewServer(apiCfg, s, reaper, logger)
	enabledTS := httptest.NewServer(srv.Handler())
	defer enabledTS.Close()

	var enabledMetrics domain.SystemMetrics
	_, emBody := doJSONRequest(t, http.MethodGet, enabledTS.URL+"/metrics", nil, nil)
	if err := json.Unmarshal(emBody, &enabledMetrics); err != nil || !enabledMetrics.ChaosEnabled {
		t.Fatalf("expected ChaosEnabled=true, got %+v err=%v", enabledMetrics, err)
	}

	missStatus, _ := doJSONRequest(t, http.MethodPost, enabledTS.URL+"/v1/chaos/workers/missing-worker/crash", nil, nil)
	if missStatus != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown worker crash trigger, got %d", missStatus)
	}

	workerA := "chaos-api-a-" + uuid.NewString()[:8]
	workerB := "chaos-api-b-" + uuid.NewString()[:8]

	var crashCountA atomic.Int32
	var crashCountB atomic.Int32

	makeChaosPool := func(id string, counter *atomic.Int32) func() {
		cfg := config.WorkerConfig{
			DatabaseURL:           dsn,
			WorkerID:              id,
			WorkerConcurrency:     1,
			WorkerRuntimeMode:     domain.RuntimeModeLocal,
			LeaseTTL:              5 * time.Second,
			HeartbeatInterval:     1 * time.Second,
			PollInterval:          100 * time.Millisecond,
			ShutdownGrace:         5 * time.Second,
			MaxLogBytesPerAttempt: config.DefaultMaxLogBytesPerAttempt,
			LogFlushInterval:      50 * time.Millisecond,
			LogFlushBatchBytes:    4096,
			EnableChaosAPI:        true,
		}
		p, err := worker.NewPool(cfg, s, map[domain.Runtime]sandbox.Runtime{
			domain.RuntimeLocal: sandbox.NewLocalRuntime(),
		}, logger)
		if err != nil {
			t.Fatalf("NewPool %s: %v", id, err)
		}
		p.OnChaosCrash = func() {
			counter.Add(1)
		}

		pCtx, pCancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- p.Run(pCtx)
		}()
		return func() {
			pCancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("pool %s Run error: %v", id, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("pool %s shutdown timeout", id)
			}
		}
	}

	stopA := makeChaosPool(workerA, &crashCountA)
	stopB := makeChaosPool(workerB, &crashCountB)
	defer func() {
		stopA()
		stopB()
	}()

	// Wait for both workers to register & initialize LISTEN crucible_chaos.
	waitDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(waitDeadline) {
		ws, wErr := s.ListActiveWorkers(ctx, 10*time.Second)
		if wErr == nil && len(ws) >= 2 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)

	crashStatus, crashBody := doJSONRequest(t, http.MethodPost, enabledTS.URL+"/v1/chaos/workers/"+workerA+"/crash", nil, nil)
	if crashStatus != http.StatusAccepted {
		t.Fatalf("POST /v1/chaos/workers/{id}/crash expected 202 Accepted, got %d: %s", crashStatus, string(crashBody))
	}

	crashDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(crashDeadline) {
		if crashCountA.Load() >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)

	if crashCountA.Load() != 1 {
		t.Fatalf("expected workerA OnChaosCrash called exactly once, got %d", crashCountA.Load())
	}
	if crashCountB.Load() != 0 {
		t.Fatalf("expected workerB OnChaosCrash NOT called (0), got %d", crashCountB.Load())
	}
}

func TestDiagnostics_RealOOMAndCancelledTasks(t *testing.T) {
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 2, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	ctx := context.Background()

	// 1. Real OOM 137 diagnostic classification.
	oomRun, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "diag-oom-137",
		Tasks: []domain.TaskSpec{
			{
				Key:            "oom_bomb",
				Name:           "OOM Bomb",
				Runtime:        domain.RuntimeDocker,
				Image:          "python:3.12-alpine",
				Command:        []string{"python3", "-c", "x = bytearray(64 * 1024 * 1024); print(len(x))"},
				CPUMillicores:  500,
				MemoryMB:       32,
				PIDsLimit:      16,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun OOM: %v", err)
	}
	finalOOM := waitForRunTerminal(t, s, oomRun.ID, 30*time.Second)
	if finalOOM.Status != domain.RunStatusFailed {
		t.Fatalf("expected OOM run failed, got %s", finalOOM.Status)
	}
	oomTask := finalOOM.Tasks[0]
	if oomTask.Diagnostic == nil || oomTask.Diagnostic.Code != "OOM_KILLED" || oomTask.Diagnostic.Severity != "error" {
		t.Fatalf("expected OOM_KILLED error diagnostic, got %+v (exit=%v err=%v)",
			oomTask.Diagnostic, oomTask.ExitCode, oomTask.ErrorMessage)
	}

	// 2. Real CancelRun diagnostic classification.
	cancelRun, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "diag-cancelled",
		Tasks: []domain.TaskSpec{
			{
				Key:            "slow_task",
				Name:           "Slow Cancel Target",
				Runtime:        domain.RuntimeDocker,
				Image:          "alpine:3.20",
				Command:        []string{"sh", "-c", "sleep 20"},
				CPUMillicores:  250,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 25,
				MaxAttempts:    1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun cancel: %v", err)
	}
	taskID := cancelRun.Tasks[0].ID
	waitRunDeadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(waitRunDeadline) {
		tk, gErr := s.GetTask(ctx, taskID)
		if gErr == nil && tk.State == domain.TaskStatusRunning {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if _, err := s.CancelRun(ctx, cancelRun.ID); err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	cancelledTask, err := s.GetTask(ctx, taskID)
	if err != nil {
		t.Fatalf("GetTask cancelled: %v", err)
	}
	if cancelledTask.Diagnostic == nil || cancelledTask.Diagnostic.Code != "RUN_CANCELLED" || cancelledTask.Diagnostic.Severity != "warning" {
		t.Fatalf("expected RUN_CANCELLED warning diagnostic, got %+v", cancelledTask.Diagnostic)
	}
}
