package integration_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/sandbox"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/google/uuid"
)

func TestCancelRun_IdempotencyAndConflict(t *testing.T) {
	s, _, ts := setupTestAPIServer(t)
	ctx := context.Background()

	// 400 on malformed UUID and 404 on unknown run UUID.
	badStatus, _ := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs/not-a-uuid/cancel", nil, nil)
	if badStatus != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid UUID, got %d", badStatus)
	}
	missStatus, _ := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs/"+uuid.NewString()+"/cancel", nil, nil)
	if missStatus != http.StatusNotFound {
		t.Fatalf("expected 404 on missing run, got %d", missStatus)
	}

	// Create pending 2-node DAG and cancel immediately.
	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "cancel-idempotency",
		Tasks: []domain.TaskSpec{
			makeTaskSpec("root", 1),
			makeTaskSpec("child", 1, "root"),
		},
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	status1, body1 := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs/"+run.ID.String()+"/cancel", nil, nil)
	if status1 != http.StatusOK {
		t.Fatalf("first cancel expected 200, got %d: %s", status1, string(body1))
	}
	var res1 domain.CancelRunResult
	if err := json.Unmarshal(body1, &res1); err != nil {
		t.Fatalf("decode first cancel result: %v", err)
	}
	if res1.RunID != run.ID || res1.CancelledTasks != 2 || res1.AlreadyCancelled {
		t.Fatalf("unexpected first cancel result: %+v", res1)
	}

	// Second cancel on already-cancelled run succeeds idempotently.
	status2, body2 := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs/"+run.ID.String()+"/cancel", nil, nil)
	if status2 != http.StatusOK {
		t.Fatalf("second cancel expected 200, got %d: %s", status2, string(body2))
	}
	var res2 domain.CancelRunResult
	if err := json.Unmarshal(body2, &res2); err != nil {
		t.Fatalf("decode second cancel result: %v", err)
	}
	if res2.RunID != run.ID || res2.CancelledTasks != 0 || !res2.AlreadyCancelled {
		t.Fatalf("unexpected second cancel result: %+v", res2)
	}

	gotRun, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if gotRun.Status != domain.RunStatusCancelled || gotRun.FinishedAt == nil {
		t.Fatalf("expected run status cancelled with finished_at set, got status=%s finished_at=%v", gotRun.Status, gotRun.FinishedAt)
	}
	if gotRun.TaskSummary == nil || gotRun.TaskSummary.Cancelled != 2 {
		t.Fatalf("expected TaskSummary.Cancelled=2, got %+v", gotRun.TaskSummary)
	}
	for _, tk := range gotRun.Tasks {
		if tk.State != domain.TaskStateCancelled || tk.LeaseEpoch != 1 || tk.WorkerID != nil || tk.LeaseExpiresAt != nil {
			t.Fatalf("unexpected cancelled task state: %+v", tk)
		}
		if tk.ErrorMessage == nil || *tk.ErrorMessage != "cancelled by operator" {
			t.Fatalf("expected cancelled error_message, got %v", tk.ErrorMessage)
		}
	}

	// Cancelled ready tasks must never be claimable.
	if _, err := s.ClaimNextTask(ctx, "worker-after-cancel", 5*time.Second, dockerOnlyRuntimes); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("expected ErrNotFound claiming after run cancellation, got %v", err)
	}

	// Succeeded and failed terminal runs MUST return 409 Conflict on cancel.
	succRun, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name:  "succeeded-no-cancel",
		Tasks: []domain.TaskSpec{makeTaskSpec("only", 1)},
	})
	if err != nil {
		t.Fatalf("CreateRun succeeded: %v", err)
	}
	claimedSucc, err := s.ClaimNextTask(ctx, "w-succ", 5*time.Second, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("ClaimNextTask succeeded: %v", err)
	}
	if err := s.CompleteTaskSucceeded(ctx, claimedSucc.ID, "w-succ", claimedSucc.LeaseEpoch, 0, nil); err != nil {
		t.Fatalf("CompleteTaskSucceeded: %v", err)
	}
	succCancelStatus, _ := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs/"+succRun.ID.String()+"/cancel", nil, nil)
	if succCancelStatus != http.StatusConflict {
		t.Fatalf("expected 409 cancelling succeeded run, got %d", succCancelStatus)
	}

	failRun, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name:  "failed-no-cancel",
		Tasks: []domain.TaskSpec{makeTaskSpec("only", 1)},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}
	claimedFail, err := s.ClaimNextTask(ctx, "w-fail", 5*time.Second, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("ClaimNextTask failed: %v", err)
	}
	exitTwo := int32(2)
	if err := s.CompleteTaskFailed(ctx, claimedFail.ID, "w-fail", claimedFail.LeaseEpoch, &exitTwo, "boom"); err != nil {
		t.Fatalf("CompleteTaskFailed: %v", err)
	}
	failCancelStatus, _ := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs/"+failRun.ID.String()+"/cancel", nil, nil)
	if failCancelStatus != http.StatusConflict {
		t.Fatalf("expected 409 cancelling failed run, got %d", failCancelStatus)
	}
}

func TestCancelRun_LiveCrossWorkerPreemptionAndSSE(t *testing.T) {
	s, _, ts := setupTestAPIServer(t)
	ctx := context.Background()

	// Spin up 2 separate workers with long heartbeat intervals (10s) so preemption MUST happen
	// via multiplexed LISTEN crucible_cancel (< 1000ms), never by waiting for heartbeat ErrLeaseLost.
	workerA := "cancel-worker-a-" + uuid.NewString()[:8]
	workerB := "cancel-worker-b-" + uuid.NewString()[:8]

	dockerRTA, err := sandbox.NewDockerRuntime(workerA, []string{"alpine:3.20", "python:3.12-alpine"})
	if err != nil {
		t.Fatalf("NewDockerRuntime A: %v", err)
	}
	dockerRTB, err := sandbox.NewDockerRuntime(workerB, []string{"alpine:3.20", "python:3.12-alpine"})
	if err != nil {
		_ = dockerRTA.Close()
		t.Fatalf("NewDockerRuntime B: %v", err)
	}
	dockerCli := newDockerVerifyClient(t)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = dockerRTA.CleanupOrphans(cleanCtx, workerA)
		_, _ = dockerRTB.CleanupOrphans(cleanCtx, workerB)
		_ = dockerRTA.Close()
		_ = dockerRTB.Close()
		_ = dockerCli.Close()
	})

	makeLongHBCfg := func(id string) config.WorkerConfig {
		return config.WorkerConfig{
			DatabaseURL:           os.Getenv("DATABASE_URL"),
			WorkerID:              id,
			WorkerConcurrency:     1,
			WorkerRuntimeMode:     domain.RuntimeModeDocker,
			LeaseTTL:              30 * time.Second,
			HeartbeatInterval:     10 * time.Second,
			PollInterval:          500 * time.Millisecond,
			ShutdownGrace:         5 * time.Second,
			MaxLogBytesPerAttempt: config.DefaultMaxLogBytesPerAttempt,
			LogFlushInterval:      50 * time.Millisecond,
			LogFlushBatchBytes:    4096,
			DockerAllowedImages:   []string{"alpine:3.20", "python:3.12-alpine"},
		}
	}

	stopA := startTestWorkerPool(t, s, makeLongHBCfg(workerA), dockerRTA)
	stopB := startTestWorkerPool(t, s, makeLongHBCfg(workerB), dockerRTB)
	defer func() {
		stopA()
		stopB()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	// Wait for both workers to register & establish their LISTEN connections.
	readyDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(readyDeadline) {
		workers, wErr := s.ListActiveWorkers(ctx, 10*time.Second)
		if wErr == nil && len(workers) >= 2 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	time.Sleep(120 * time.Millisecond)

	rawSpec, err := os.ReadFile(filepath.Join("..", "..", "examples", "cancel_demo_dag.json"))
	if err != nil {
		t.Fatalf("read cancel_demo_dag.json: %v", err)
	}
	var req domain.CreateRunRequest
	if err := json.Unmarshal(rawSpec, &req); err != nil {
		t.Fatalf("unmarshal cancel_demo_dag.json: %v", err)
	}

	postStatus, postBody := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs", req, nil)
	if postStatus != http.StatusCreated {
		t.Fatalf("POST /v1/runs expected 201, got %d: %s", postStatus, string(postBody))
	}
	var created domain.Run
	if err := json.Unmarshal(postBody, &created); err != nil {
		t.Fatalf("decode created run: %v", err)
	}

	var stageAID uuid.UUID
	for _, tk := range created.Tasks {
		if tk.TaskKey == "slow_stage_a" {
			stageAID = tk.ID
			break
		}
	}
	if stageAID == uuid.Nil {
		t.Fatalf("missing slow_stage_a in created run")
	}

	// Wait until slow_stage_a is running inside Docker and emitting initial progress logs.
	startDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(startDeadline) {
		tk, gErr := s.GetTask(ctx, stageAID)
		if gErr == nil && tk.State == domain.TaskStatusRunning {
			logs, lErr := s.ListTaskLogs(ctx, stageAID, 0, 10)
			if lErr == nil && len(logs) > 0 {
				ctrs, cErr := dockerCli.ContainerList(ctx, container.ListOptions{
					All: false,
					Filters: filters.NewArgs(
						filters.Arg("label", "crucible.managed=true"),
						filters.Arg("label", "crucible.task_id="+stageAID.String()),
					),
				})
				if cErr == nil && len(ctrs) == 1 {
					break
				}
			}
		}
		time.Sleep(40 * time.Millisecond)
	}

	// Open a live SSE stream on slow_stage_a before cancelling.
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer sseCancel()
	sseReq, err := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/v1/tasks/"+stageAID.String()+"/logs/stream", nil)
	if err != nil {
		t.Fatalf("new SSE req: %v", err)
	}
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("open SSE stream: %v", err)
	}
	defer func() {
		_ = sseResp.Body.Close()
	}()

	sseDoneCh := make(chan string, 1)
	sseErrCh := make(chan error, 1)
	go func() {
		reader := bufio.NewReader(sseResp.Body)
		for {
			frame, fErr := readSSEFrame(reader)
			if fErr != nil {
				sseErrCh <- fErr
				return
			}
			if frame.event == "done" {
				sseDoneCh <- frame.data
				return
			}
		}
	}()

	// Trigger operator cancellation via POST /v1/runs/{id}/cancel and measure preemption speed.
	cancelStart := time.Now()
	cancelStatus, cancelBody := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs/"+created.ID.String()+"/cancel", nil, nil)
	if cancelStatus != http.StatusOK {
		t.Fatalf("POST /v1/runs/{id}/cancel expected 200, got %d: %s", cancelStatus, string(cancelBody))
	}
	var cancelRes domain.CancelRunResult
	if err := json.Unmarshal(cancelBody, &cancelRes); err != nil {
		t.Fatalf("decode cancel response: %v", err)
	}
	if cancelRes.CancelledTasks != 3 || cancelRes.AlreadyCancelled {
		t.Fatalf("unexpected cancel response: %+v", cancelRes)
	}

	// Wait until zero containers remain for stageAID (killed + force-removed cleanly).
	var killElapsed time.Duration
	killDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(killDeadline) {
		ctrs, cErr := dockerCli.ContainerList(ctx, container.ListOptions{
			All: true,
			Filters: filters.NewArgs(
				filters.Arg("label", "crucible.managed=true"),
				filters.Arg("label", "crucible.task_id="+stageAID.String()),
			),
		})
		if cErr == nil && len(ctrs) == 0 {
			killElapsed = time.Since(cancelStart)
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if killElapsed == 0 {
		t.Fatalf("running container was not killed and removed after CancelRun within 3s")
	}
	killMS := float64(killElapsed.Microseconds()) / 1000.0
	t.Logf("measured cross-worker cancel-to-kill+remove latency: %.2fms", killMS)
	if killElapsed >= 1000*time.Millisecond {
		t.Fatalf("expected cross-worker preemption < 1000ms, got %.2fms", killMS)
	}

	// Verify SSE stream received event: done with state=cancelled.
	select {
	case doneData := <-sseDoneCh:
		if !strings.Contains(doneData, `"cancelled"`) {
			t.Fatalf("expected SSE done state=cancelled, got %s", doneData)
		}
	case sseErr := <-sseErrCh:
		t.Fatalf("SSE reader failed before receiving event: done: %v", sseErr)
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for SSE event: done after cancellation")
	}

	// Sleep briefly and confirm killed worker never overwrote cancelled state back to failed/dead_letter.
	time.Sleep(200 * time.Millisecond)
	finalRun, err := s.GetRun(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetRun after cancel: %v", err)
	}
	if finalRun.Status != domain.RunStatusCancelled {
		t.Fatalf("expected final run status cancelled, got %s", finalRun.Status)
	}

	byKey := make(map[string]domain.Task, len(finalRun.Tasks))
	for _, tk := range finalRun.Tasks {
		byKey[tk.TaskKey] = tk
		if tk.State != domain.TaskStateCancelled {
			t.Fatalf("expected task %s in cancelled state, got %s", tk.TaskKey, tk.State)
		}
	}
	if byKey["slow_stage_a"].Attempt != 1 || byKey["slow_stage_a"].LeaseEpoch != 2 {
		t.Fatalf("unexpected slow_stage_a attempt/epoch: %+v", byKey["slow_stage_a"])
	}
	if byKey["slow_stage_b"].Attempt != 0 || byKey["final_summary"].Attempt != 0 {
		t.Fatalf("downstream pending tasks should never have executed: b=%d summary=%d",
			byKey["slow_stage_b"].Attempt, byKey["final_summary"].Attempt)
	}
}

func TestCancelRun_ConcurrentCancelVsCompletionAndReapNoDeadlocks(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	const numRuns = 24
	runIDs := make([]uuid.UUID, 0, numRuns)
	for i := 0; i < numRuns; i++ {
		run, err := s.CreateRun(ctx, domain.CreateRunRequest{
			Name: fmt.Sprintf("cancel-stress-%02d", i),
			Tasks: []domain.TaskSpec{
				makeTaskSpec("root", 2),
				makeTaskSpec("left", 2, "root"),
				makeTaskSpec("right", 2, "root"),
				makeTaskSpec("join", 2, "left", "right"),
			},
		})
		if err != nil {
			t.Fatalf("CreateRun %d: %v", i, err)
		}
		runIDs = append(runIDs, run.ID)
	}

	stressCtx, cancelStress := context.WithTimeout(ctx, 12*time.Second)
	defer cancelStress()

	var wg sync.WaitGroup
	errCh := make(chan error, 128)
	recordErr := func(op string, err error) {
		if err == nil {
			return
		}
		msg := err.Error()
		if strings.Contains(msg, "40P01") || strings.Contains(strings.ToLower(msg), "deadlock") {
			errCh <- fmt.Errorf("%s deadlock detected: %w", op, err)
			return
		}
		if errors.Is(err, domain.ErrNotFound) ||
			errors.Is(err, domain.ErrLeaseLost) ||
			errors.Is(err, domain.ErrInvalidTransition) ||
			errors.Is(err, context.Canceled) {
			return
		}
		errCh <- fmt.Errorf("%s unexpected error: %w", op, err)
	}

	// 8 concurrent workers claiming, logging, and succeeding/failing tasks.
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(workerNum int) {
			defer wg.Done()
			workerID := fmt.Sprintf("stress-w-%02d", workerNum)
			step := 0
			for stressCtx.Err() == nil {
				task, err := s.ClaimNextTask(stressCtx, workerID, 30*time.Millisecond, dockerOnlyRuntimes)
				if err != nil {
					if errors.Is(err, domain.ErrNotFound) {
						// Check if all runs are terminal; if so exit early.
						time.Sleep(10 * time.Millisecond)
						var nonTerm int
						for _, rid := range runIDs {
							r, gErr := s.GetRun(stressCtx, rid)
							if gErr == nil && (r.Status == domain.RunStatusPending || r.Status == domain.RunStatusRunning) {
								nonTerm++
							}
						}
						if nonTerm == 0 {
							return
						}
						continue
					}
					recordErr("ClaimNextTask", err)
					return
				}

				step++
				_, logErr := s.AppendLogChunk(stressCtx, task.ID, workerID, task.LeaseEpoch, task.Attempt, domain.LogStreamStdout, "tick\n")
				recordErr("AppendLogChunk", logErr)

				switch step % 5 {
				case 0:
					// Intentionally let lease expire for reaper race.
					time.Sleep(40 * time.Millisecond)
				case 1:
					code := int32(1)
					recordErr("CompleteTaskFailed", s.CompleteTaskFailed(stressCtx, task.ID, workerID, task.LeaseEpoch, &code, "flaky"))
				default:
					recordErr("CompleteTaskSucceeded", s.CompleteTaskSucceeded(stressCtx, task.ID, workerID, task.LeaseEpoch, 0, nil))
				}
			}
		}(w)
	}

	// 4 concurrent reapers racing against completions and cancellations.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40 && stressCtx.Err() == nil; i++ {
				if _, err := s.ReapExpiredLeases(stressCtx, 10); err != nil {
					recordErr("ReapExpiredLeases", err)
				}
				time.Sleep(15 * time.Millisecond)
			}
		}()
	}

	// 4 concurrent cancellers racing on overlapping run IDs (even index + odd subset).
	for c := 0; c < 4; c++ {
		wg.Add(1)
		go func(cIdx int) {
			defer wg.Done()
			for i := cIdx; i < len(runIDs); i += 2 {
				time.Sleep(time.Duration(10+i*2) * time.Millisecond)
				if _, err := s.CancelRun(stressCtx, runIDs[i]); err != nil {
					recordErr("CancelRun", err)
				}
			}
		}(c)
	}

	wg.Wait()
	close(errCh)

	for unexpectedErr := range errCh {
		t.Fatal(unexpectedErr)
	}

	// Finalize any remaining non-cancelled runs that haven't settled yet so all 24 runs reach terminal state.
	for i := 0; i < 40; i++ {
		_, err := s.ReapExpiredLeases(ctx, 100)
		if err != nil {
			t.Fatalf("final ReapExpiredLeases: %v", err)
		}
		for {
			tk, cErr := s.ClaimNextTask(ctx, "drain-worker", 5*time.Second, dockerOnlyRuntimes)
			if errors.Is(cErr, domain.ErrNotFound) {
				break
			}
			if cErr != nil {
				t.Fatalf("drain ClaimNextTask: %v", cErr)
			}
			if err := s.CompleteTaskSucceeded(ctx, tk.ID, "drain-worker", tk.LeaseEpoch, 0, nil); err != nil && !errors.Is(err, domain.ErrLeaseLost) {
				t.Fatalf("drain CompleteTaskSucceeded: %v", err)
			}
		}
		nonTerm := 0
		for _, rid := range runIDs {
			r, gErr := s.GetRun(ctx, rid)
			if gErr != nil {
				t.Fatalf("GetRun drain check: %v", gErr)
			}
			if r.Status == domain.RunStatusPending || r.Status == domain.RunStatusRunning {
				nonTerm++
			}
		}
		if nonTerm == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Assert global invariant consistency across all 24 runs.
	for _, rid := range runIDs {
		r, err := s.GetRun(ctx, rid)
		if err != nil {
			t.Fatalf("verify GetRun %s: %v", rid, err)
		}
		switch r.Status {
		case domain.RunStatusCancelled:
			for _, tk := range r.Tasks {
				if tk.State == domain.TaskStatusPending || tk.State == domain.TaskStatusReady || tk.State == domain.TaskStatusRunning {
					t.Fatalf("cancelled run %s has non-terminal task %s in state %s", rid, tk.TaskKey, tk.State)
				}
			}
		case domain.RunStatusSucceeded:
			for _, tk := range r.Tasks {
				if tk.State != domain.TaskStatusSucceeded {
					t.Fatalf("succeeded run %s has task %s in state %s", rid, tk.TaskKey, tk.State)
				}
			}
		case domain.RunStatusFailed:
			hasFailed := false
			for _, tk := range r.Tasks {
				if tk.State == domain.TaskStatusPending || tk.State == domain.TaskStatusReady || tk.State == domain.TaskStatusRunning {
					t.Fatalf("failed run %s has non-terminal task %s in state %s", rid, tk.TaskKey, tk.State)
				}
				if tk.State == domain.TaskStatusFailed || tk.State == domain.TaskStatusDeadLetter {
					hasFailed = true
				}
			}
			if !hasFailed {
				t.Fatalf("failed run %s has no failed/dead_letter tasks", rid)
			}
		default:
			t.Fatalf("run %s stuck in non-terminal status %s", rid, r.Status)
		}
	}
}
