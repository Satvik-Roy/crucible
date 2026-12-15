package integration_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/store"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

var dockerOnlyRuntimes = []domain.Runtime{domain.RuntimeDocker}

func setupTestStore(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping PostgreSQL integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect pgxpool: %v", err)
	}

	s := store.New(pool, store.WithRetryBackoff(10*time.Millisecond, 50*time.Millisecond))
	if err := s.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping postgres: %v", err)
	}
	if err := s.Migrate(ctx); err != nil {
		pool.Close()
		t.Fatalf("migrate postgres: %v", err)
	}

	cleanDB := func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanCancel()
		if _, err := pool.Exec(cleanCtx, `TRUNCATE TABLE runs, workers RESTART IDENTITY CASCADE`); err != nil {
			t.Fatalf("truncate tables: %v", err)
		}
	}

	cleanDB()
	t.Cleanup(func() {
		cleanDB()
		s.Close()
	})

	return s, pool
}

func makeTaskSpec(key string, maxAttempts int32, deps ...string) domain.TaskSpec {
	return domain.TaskSpec{
		Key:            key,
		Name:           "task-" + key,
		Runtime:        domain.RuntimeDocker,
		Image:          "alpine:3.20",
		Command:        []string{"sh", "-c", "echo " + key},
		Env:            map[string]string{"TASK_KEY": key},
		DependsOn:      deps,
		CPUMillicores:  250,
		MemoryMB:       64,
		PIDsLimit:      32,
		TimeoutSeconds: 30,
		MaxAttempts:    maxAttempts,
	}
}

func TestIdempotentCreateRun(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	req := domain.CreateRunRequest{
		Name:           "idempotent-run",
		IdempotencyKey: "idem-key-001",
		Tasks: []domain.TaskSpec{
			makeTaskSpec("root", 2),
			makeTaskSpec("leaf", 2, "root"),
		},
	}

	first, err := s.CreateRun(ctx, req)
	if err != nil {
		t.Fatalf("first CreateRun failed: %v", err)
	}

	second, err := s.CreateRun(ctx, req)
	if err != nil {
		t.Fatalf("second CreateRun failed: %v", err)
	}
	if first.ID != second.ID {
		t.Fatalf("expected identical run ID for idempotent retry, got %s vs %s", first.ID, second.ID)
	}
	if len(second.Tasks) != 2 || len(second.Edges) != 1 {
		t.Fatalf("expected 2 tasks and 1 edge, got %d tasks and %d edges", len(second.Tasks), len(second.Edges))
	}

	// Concurrent identical requests with same idempotency key must all converge to the same Run ID.
	const callers = 8
	var wg sync.WaitGroup
	ids := make([]uuid.UUID, callers)
	errs := make([]error, callers)
	start := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			r, callErr := s.CreateRun(ctx, req)
			errs[idx] = callErr
			if r != nil {
				ids[idx] = r.ID
			}
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < callers; i++ {
		if errs[i] != nil {
			t.Fatalf("concurrent CreateRun %d failed: %v", i, errs[i])
		}
		if ids[i] != first.ID {
			t.Fatalf("concurrent CreateRun %d returned different run ID %s vs %s", i, ids[i], first.ID)
		}
	}

	// Reusing the same idempotency key with a different payload must return ErrConflict.
	conflictReq := req
	conflictReq.Name = "different-name"
	if _, err := s.CreateRun(ctx, conflictReq); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("expected ErrConflict for mismatched idempotency payload, got %v", err)
	}
}

func TestConcurrentClaimNextTask_ZeroDuplicates(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	const totalTasks = 50
	specs := make([]domain.TaskSpec, 0, totalTasks)
	for i := 0; i < totalTasks; i++ {
		specs = append(specs, makeTaskSpec(fmt.Sprintf("t-%02d", i), 1))
	}

	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name:  "concurrent-claim-50",
		Tasks: specs,
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}
	if len(run.Tasks) != totalTasks {
		t.Fatalf("expected %d tasks, got %d", totalTasks, len(run.Tasks))
	}

	const workers = 20
	var mu sync.Mutex
	claimed := make(map[uuid.UUID]int)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	start := make(chan struct{})

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerNum int) {
			defer wg.Done()
			workerID := fmt.Sprintf("worker-%02d", workerNum)
			<-start
			for {
				task, claimErr := s.ClaimNextTask(ctx, workerID, 5*time.Second, dockerOnlyRuntimes)
				if errors.Is(claimErr, domain.ErrNotFound) {
					return
				}
				if claimErr != nil {
					errCh <- claimErr
					return
				}
				mu.Lock()
				claimed[task.ID]++
				mu.Unlock()
			}
		}(w)
	}
	close(start)
	wg.Wait()
	close(errCh)

	for claimErr := range errCh {
		t.Fatalf("ClaimNextTask unexpected error: %v", claimErr)
	}

	if len(claimed) != totalTasks {
		t.Fatalf("expected %d distinct tasks claimed, got %d", totalTasks, len(claimed))
	}
	for id, count := range claimed {
		if count != 1 {
			t.Fatalf("task %s claimed %d times (expected 1)", id, count)
		}
	}
}

func TestConcurrentLeafCompletions_RunNeverSticksInRunning(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	const iterations = 10
	const leafCount = 6

	for iter := 0; iter < iterations; iter++ {
		specs := make([]domain.TaskSpec, 0, leafCount)
		for i := 0; i < leafCount; i++ {
			specs = append(specs, makeTaskSpec(fmt.Sprintf("leaf-%d", i), 1))
		}
		run, err := s.CreateRun(ctx, domain.CreateRunRequest{
			Name:  fmt.Sprintf("leaf-race-%d", iter),
			Tasks: specs,
		})
		if err != nil {
			t.Fatalf("iter %d CreateRun failed: %v", iter, err)
		}

		claimed := make([]*domain.Task, 0, leafCount)
		for i := 0; i < leafCount; i++ {
			task, err := s.ClaimNextTask(ctx, fmt.Sprintf("w-%d", i), 5*time.Second, dockerOnlyRuntimes)
			if err != nil {
				t.Fatalf("iter %d ClaimNextTask %d failed: %v", iter, i, err)
			}
			claimed = append(claimed, task)
		}

		var wg sync.WaitGroup
		errs := make([]error, leafCount)
		start := make(chan struct{})
		for i := 0; i < leafCount; i++ {
			wg.Add(1)
			go func(idx int, tk *domain.Task) {
				defer wg.Done()
				<-start
				errs[idx] = s.CompleteTaskSucceeded(ctx, tk.ID, *tk.WorkerID, tk.LeaseEpoch, 0, nil)
			}(i, claimed[i])
		}
		close(start)
		wg.Wait()

		for i, completeErr := range errs {
			if completeErr != nil {
				t.Fatalf("iter %d CompleteTaskSucceeded %d failed: %v", iter, i, completeErr)
			}
		}

		updatedRun, err := s.GetRun(ctx, run.ID)
		if err != nil {
			t.Fatalf("iter %d GetRun failed: %v", iter, err)
		}
		if updatedRun.Status != domain.RunStatusSucceeded {
			t.Fatalf("iter %d run stuck in status %q, expected %q", iter, updatedRun.Status, domain.RunStatusSucceeded)
		}
		if updatedRun.FinishedAt == nil {
			t.Fatalf("iter %d expected finished_at to be set", iter)
		}
	}
}

func TestConcurrentDiamondDAG_NoDeadlocks(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	const iterations = 6
	for iter := 0; iter < iterations; iter++ {
		run, err := s.CreateRun(ctx, domain.CreateRunRequest{
			Name: fmt.Sprintf("diamond-%d", iter),
			Tasks: []domain.TaskSpec{
				makeTaskSpec("root", 1),
				makeTaskSpec("branch-a", 1, "root"),
				makeTaskSpec("branch-b", 1, "root"),
				makeTaskSpec("branch-c", 1, "root"),
				makeTaskSpec("branch-d", 1, "root"),
				makeTaskSpec("join", 1, "branch-a", "branch-b", "branch-c", "branch-d"),
			},
		})
		if err != nil {
			t.Fatalf("iter %d CreateRun failed: %v", iter, err)
		}

		rootTask, err := s.ClaimNextTask(ctx, "worker-root", 5*time.Second, dockerOnlyRuntimes)
		if err != nil {
			t.Fatalf("iter %d claim root failed: %v", iter, err)
		}
		if rootTask.TaskKey != "root" {
			t.Fatalf("iter %d expected root task, got %s", iter, rootTask.TaskKey)
		}
		if err := s.CompleteTaskSucceeded(ctx, rootTask.ID, "worker-root", rootTask.LeaseEpoch, 0, nil); err != nil {
			t.Fatalf("iter %d complete root failed: %v", iter, err)
		}

		branches := make([]*domain.Task, 0, 4)
		for i := 0; i < 4; i++ {
			bt, err := s.ClaimNextTask(ctx, fmt.Sprintf("worker-b-%d", i), 5*time.Second, dockerOnlyRuntimes)
			if err != nil {
				t.Fatalf("iter %d claim branch %d failed: %v", iter, i, err)
			}
			branches = append(branches, bt)
		}

		var wg sync.WaitGroup
		errs := make([]error, len(branches))
		start := make(chan struct{})
		for i, bt := range branches {
			wg.Add(1)
			go func(idx int, task *domain.Task) {
				defer wg.Done()
				<-start
				errs[idx] = s.CompleteTaskSucceeded(ctx, task.ID, *task.WorkerID, task.LeaseEpoch, 0, nil)
			}(i, bt)
		}
		close(start)
		wg.Wait()

		for i, completeErr := range errs {
			if completeErr != nil {
				t.Fatalf("iter %d branch %d CompleteTaskSucceeded failed: %v", iter, i, completeErr)
			}
		}

		joinTask, err := s.ClaimNextTask(ctx, "worker-join", 5*time.Second, dockerOnlyRuntimes)
		if err != nil {
			t.Fatalf("iter %d claim join failed: %v", iter, err)
		}
		if joinTask.TaskKey != "join" {
			t.Fatalf("iter %d expected join task, got %s", iter, joinTask.TaskKey)
		}
		if _, err := s.ClaimNextTask(ctx, "worker-extra", 5*time.Second, dockerOnlyRuntimes); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("iter %d expected no more ready tasks, got %v", iter, err)
		}

		if err := s.CompleteTaskSucceeded(ctx, joinTask.ID, "worker-join", joinTask.LeaseEpoch, 0, nil); err != nil {
			t.Fatalf("iter %d complete join failed: %v", iter, err)
		}

		finalRun, err := s.GetRun(ctx, run.ID)
		if err != nil {
			t.Fatalf("iter %d GetRun failed: %v", iter, err)
		}
		if finalRun.Status != domain.RunStatusSucceeded {
			t.Fatalf("iter %d expected succeeded run, got %s", iter, finalRun.Status)
		}
	}
}

func TestLeaseExpiryReaperAndZombieWorkerFencing(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "lease-fencing",
		Tasks: []domain.TaskSpec{
			makeTaskSpec("only-task", 2),
		},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}

	// Worker 1 claims with a 40ms TTL.
	claimed1, err := s.ClaimNextTask(ctx, "worker-1", 40*time.Millisecond, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("worker-1 ClaimNextTask failed: %v", err)
	}
	if claimed1.LeaseEpoch != 1 || claimed1.Attempt != 1 {
		t.Fatalf("expected epoch=1 attempt=1, got epoch=%d attempt=%d", claimed1.LeaseEpoch, claimed1.Attempt)
	}

	// Wait for lease to expire, then run reaper.
	time.Sleep(75 * time.Millisecond)

	reaped, err := s.ReapExpiredLeases(ctx, 50)
	if err != nil {
		t.Fatalf("ReapExpiredLeases failed: %v", err)
	}
	if reaped != 1 {
		t.Fatalf("expected 1 reaped task, got %d", reaped)
	}

	// Verify lease_epoch bumped on reap.
	afterReap, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("GetRun after reap failed: %v", err)
	}
	if afterReap.Tasks[0].State != domain.TaskStatusReady || afterReap.Tasks[0].LeaseEpoch != 2 {
		t.Fatalf("expected state=ready epoch=2 after reap, got state=%s epoch=%d",
			afterReap.Tasks[0].State, afterReap.Tasks[0].LeaseEpoch)
	}

	// Zombie worker-1 must be fenced with ErrLeaseLost on both RenewLease and CompleteTaskSucceeded.
	if _, err := s.RenewLease(ctx, claimed1.ID, "worker-1", claimed1.LeaseEpoch, time.Second); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on zombie RenewLease before reclaim, got %v", err)
	}
	if err := s.CompleteTaskSucceeded(ctx, claimed1.ID, "worker-1", claimed1.LeaseEpoch, 0, nil); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on zombie CompleteTaskSucceeded before reclaim, got %v", err)
	}

	// Wait past the 10ms retry backoff so worker-2 can claim.
	time.Sleep(25 * time.Millisecond)

	claimed2, err := s.ClaimNextTask(ctx, "worker-2", 5*time.Second, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("worker-2 ClaimNextTask failed: %v", err)
	}
	if claimed2.LeaseEpoch != 3 || claimed2.Attempt != 2 {
		t.Fatalf("expected epoch=3 attempt=2 on reclaim, got epoch=%d attempt=%d", claimed2.LeaseEpoch, claimed2.Attempt)
	}

	// Zombie worker-1 must STILL be fenced even after worker-2 reclaimed the task.
	if _, err := s.RenewLease(ctx, claimed1.ID, "worker-1", claimed1.LeaseEpoch, time.Second); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on zombie RenewLease after reclaim, got %v", err)
	}
	if err := s.CompleteTaskSucceeded(ctx, claimed1.ID, "worker-1", claimed1.LeaseEpoch, 0, nil); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on zombie CompleteTaskSucceeded after reclaim, got %v", err)
	}

	// Active worker-2 can renew and complete cleanly.
	if _, err := s.RenewLease(ctx, claimed2.ID, "worker-2", claimed2.LeaseEpoch, 5*time.Second); err != nil {
		t.Fatalf("worker-2 RenewLease failed: %v", err)
	}
	if err := s.CompleteTaskSucceeded(ctx, claimed2.ID, "worker-2", claimed2.LeaseEpoch, 0, nil); err != nil {
		t.Fatalf("worker-2 CompleteTaskSucceeded failed: %v", err)
	}

	finalRun, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("GetRun failed: %v", err)
	}
	if finalRun.Status != domain.RunStatusSucceeded {
		t.Fatalf("expected run succeeded, got %s", finalRun.Status)
	}
}

func TestDeadLetterCascadeAndReplayRecovery(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "dead-letter-replay",
		Tasks: []domain.TaskSpec{
			makeTaskSpec("step-1", 1),
			makeTaskSpec("step-2", 1, "step-1"),
			makeTaskSpec("step-3", 1, "step-2"),
		},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}

	t1, err := s.ClaimNextTask(ctx, "worker-1", 5*time.Second, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("ClaimNextTask step-1 failed: %v", err)
	}

	if err := s.MarkTaskOutputTruncated(ctx, t1.ID, "worker-1", t1.LeaseEpoch); err != nil {
		t.Fatalf("MarkTaskOutputTruncated failed: %v", err)
	}

	exitCode := int32(42)
	if err := s.CompleteTaskFailed(ctx, t1.ID, "worker-1", t1.LeaseEpoch, &exitCode, "oom killed"); err != nil {
		t.Fatalf("CompleteTaskFailed step-1 failed: %v", err)
	}

	failedRun, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("GetRun after failure failed: %v", err)
	}
	if failedRun.Status != domain.RunStatusFailed {
		t.Fatalf("expected run status=failed, got %s", failedRun.Status)
	}

	byKey := make(map[string]domain.Task, len(failedRun.Tasks))
	for _, tk := range failedRun.Tasks {
		byKey[tk.TaskKey] = tk
	}
	if byKey["step-1"].State != domain.TaskStatusDeadLetter {
		t.Fatalf("expected step-1 dead_letter, got %s", byKey["step-1"].State)
	}
	if byKey["step-2"].State != domain.TaskStatusFailed || byKey["step-3"].State != domain.TaskStatusFailed {
		t.Fatalf("expected step-2 and step-3 failed, got %s and %s", byKey["step-2"].State, byKey["step-3"].State)
	}

	// Replay step-1 and verify all stale execution fields (including output_truncated) are cleanly reset.
	replayed, err := s.ReplayDeadLetterTask(ctx, t1.ID)
	if err != nil {
		t.Fatalf("ReplayDeadLetterTask failed: %v", err)
	}
	if replayed.State != domain.TaskStatusReady {
		t.Fatalf("expected replayed state=ready, got %s", replayed.State)
	}
	if replayed.WorkerID != nil || replayed.LeaseExpiresAt != nil || replayed.ExitCode != nil ||
		replayed.ErrorMessage != nil || replayed.FinishedAt != nil || replayed.OutputTruncated {
		t.Fatalf("expected stale execution fields reset after replay, got %+v", replayed)
	}
	if replayed.LeaseEpoch != t1.LeaseEpoch+1 {
		t.Fatalf("expected lease_epoch=%d after replay, got %d", t1.LeaseEpoch+1, replayed.LeaseEpoch)
	}
	if replayed.MaxAttempts != 2 {
		t.Fatalf("expected max_attempts bumped to 2, got %d", replayed.MaxAttempts)
	}

	reopenedRun, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("GetRun after replay failed: %v", err)
	}
	if reopenedRun.Status != domain.RunStatusRunning || reopenedRun.FinishedAt != nil {
		t.Fatalf("expected run back to running with nil finished_at, got status=%s finished_at=%v",
			reopenedRun.Status, reopenedRun.FinishedAt)
	}
	for _, tk := range reopenedRun.Tasks {
		if tk.TaskKey == "step-2" || tk.TaskKey == "step-3" {
			if tk.State != domain.TaskStatusPending {
				t.Fatalf("expected %s reset to pending, got %s", tk.TaskKey, tk.State)
			}
			if tk.ErrorMessage != nil || tk.FinishedAt != nil {
				t.Fatalf("expected %s error_message and finished_at cleared, got err=%v finished=%v",
					tk.TaskKey, tk.ErrorMessage, tk.FinishedAt)
			}
		}
	}

	// Execute the recovered DAG through to completion.
	for _, expectedKey := range []string{"step-1", "step-2", "step-3"} {
		tk, err := s.ClaimNextTask(ctx, "worker-recovery", 5*time.Second, dockerOnlyRuntimes)
		if err != nil {
			t.Fatalf("claim %s failed: %v", expectedKey, err)
		}
		if tk.TaskKey != expectedKey {
			t.Fatalf("expected %s, got %s", expectedKey, tk.TaskKey)
		}
		if err := s.CompleteTaskSucceeded(ctx, tk.ID, "worker-recovery", tk.LeaseEpoch, 0, nil); err != nil {
			t.Fatalf("complete %s failed: %v", expectedKey, err)
		}
	}

	recoveredRun, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("GetRun after recovery failed: %v", err)
	}
	if recoveredRun.Status != domain.RunStatusSucceeded {
		t.Fatalf("expected run succeeded after replay recovery, got %s", recoveredRun.Status)
	}
}

func TestCursorLogPagination(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name:  "log-pagination",
		Tasks: []domain.TaskSpec{makeTaskSpec("logger", 1)},
	})
	if err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}
	claimed, err := s.ClaimNextTask(ctx, "worker-logger", 10*time.Second, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("ClaimNextTask failed: %v", err)
	}
	if claimed.ID != run.Tasks[0].ID {
		t.Fatalf("claimed unexpected task %s vs %s", claimed.ID, run.Tasks[0].ID)
	}

	expected := []struct {
		stream string
		chunk  string
	}{
		{domain.LogStreamSystem, "starting sandbox\n"},
		{domain.LogStreamStdout, "line 1\n"},
		{domain.LogStreamStdout, "line 2\n"},
		{domain.LogStreamStderr, "warn 1\n"},
		{domain.LogStreamStdout, "line 3\n"},
		{domain.LogStreamStdout, "line 4\n"},
		{domain.LogStreamSystem, "exited 0\n"},
	}

	for _, item := range expected {
		if _, err := s.AppendLogChunk(ctx, claimed.ID, "worker-logger", claimed.LeaseEpoch, claimed.Attempt, item.stream, item.chunk); err != nil {
			t.Fatalf("AppendLogChunk failed: %v", err)
		}
	}

	var collected []domain.TaskLog
	var afterID int64
	for {
		page, err := s.ListTaskLogs(ctx, claimed.ID, afterID, 3)
		if err != nil {
			t.Fatalf("ListTaskLogs(afterID=%d) failed: %v", afterID, err)
		}
		if len(page) == 0 {
			break
		}
		for _, entry := range page {
			if entry.ID <= afterID {
				t.Fatalf("non-monotonic log id %d <= afterID %d", entry.ID, afterID)
			}
			afterID = entry.ID
			collected = append(collected, entry)
		}
	}

	if len(collected) != len(expected) {
		t.Fatalf("expected %d logs, got %d", len(expected), len(collected))
	}
	for i, entry := range collected {
		if entry.Stream != expected[i].stream || entry.Chunk != expected[i].chunk {
			t.Fatalf("log[%d] mismatch: got (%s, %q), want (%s, %q)",
				i, entry.Stream, entry.Chunk, expected[i].stream, expected[i].chunk)
		}
	}
}
