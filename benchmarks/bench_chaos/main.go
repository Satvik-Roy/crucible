package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/Satvik-Roy/crucible/internal/api"
	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/sandbox"
	"github.com/Satvik-Roy/crucible/internal/store"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type chaosResult struct {
	KilledWorker       string   `json:"killed_worker"`
	SurvivorWorker     string   `json:"survivor_worker"`
	RunsSubmitted      int      `json:"runs_submitted"`
	RunsSucceeded      int      `json:"runs_succeeded"`
	TasksTotal         int      `json:"tasks_total"`
	TasksSucceeded     int      `json:"tasks_succeeded"`
	KilledActiveTasks  int      `json:"killed_active_tasks"`
	ReapedLeasesTotal  int64    `json:"reaped_leases_total"`
	MaxObservedEpoch   int64    `json:"max_observed_epoch"`
	TimeToReapMS       float64  `json:"time_to_reap_ms"`
	RecoveryLatencySec float64  `json:"recovery_latency_sec"`
	OrphansCleaned     int      `json:"orphans_cleaned"`
	LeftoverContainers int      `json:"leftover_containers"`
	KilledTaskIDs      []string `json:"killed_task_ids"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "bench_chaos failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}

	workerBin, err := filepath.Abs("bin/crucible-worker")
	if err != nil {
		return err
	}
	if _, statErr := os.Stat(workerBin); statErr != nil {
		return fmt.Errorf("compiled binary %s not found (run make build first): %w", workerBin, statErr)
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	st := store.New(pool, store.WithRetryBackoff(100*time.Millisecond, 500*time.Millisecond))
	defer st.Close()

	if err := st.Ping(ctx); err != nil {
		return err
	}
	if err := st.Migrate(ctx); err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, `TRUNCATE TABLE runs, workers RESTART IDENTITY CASCADE`); err != nil {
		return fmt.Errorf("truncate tables before chaos benchmark: %w", err)
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = pool.Exec(cleanCtx, `TRUNCATE TABLE runs, workers RESTART IDENTITY CASCADE`)
	}()

	dockerRT, err := sandbox.NewDockerRuntime("bench-chaos-cleaner", []string{"alpine:3.20"})
	if err != nil {
		return err
	}
	defer func() {
		_ = dockerRT.Close()
	}()

	dockerCli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return err
	}
	defer func() {
		_ = dockerCli.Close()
	}()

	// Pre-clean any stale chaos containers.
	_, _ = dockerRT.CleanupOrphans(ctx, "chaos-w1")
	_, _ = dockerRT.CleanupOrphans(ctx, "chaos-w2")

	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	reaper := api.NewReaperLoop(st, 250*time.Millisecond, 50, logger)

	reaperCtx, reaperCancel := context.WithCancel(ctx)
	var reaperWG sync.WaitGroup
	reaperWG.Add(1)
	go func() {
		defer reaperWG.Done()
		reaper.Run(reaperCtx)
	}()
	defer func() {
		reaperCancel()
		reaperWG.Wait()
	}()

	cmd1 := startWorkerProc(workerBin, dsn, "chaos-w1")
	cmd2 := startWorkerProc(workerBin, dsn, "chaos-w2")

	defer func() {
		if cmd1.Process != nil {
			_ = cmd1.Process.Kill()
			_ = cmd1.Wait()
		}
		if cmd2.Process != nil {
			_ = cmd2.Process.Signal(syscall.SIGTERM)
			_ = cmd2.Wait()
		}
	}()

	if err := waitForWorkersActive(ctx, st, []string{"chaos-w1", "chaos-w2"}, 15*time.Second); err != nil {
		return err
	}

	const numRuns = 3
	runIDs := make([]uuid.UUID, 0, numRuns)
	for i := 0; i < numRuns; i++ {
		r, createErr := st.CreateRun(ctx, buildChaosDiamondDAG(i))
		if createErr != nil {
			return fmt.Errorf("create chaos run %d: %w", i, createErr)
		}
		runIDs = append(runIDs, r.ID)
	}

	// Wait until chaos-w1 holds active running tasks (guaranteed since chaos-w2 has concurrency=2 and 3 roots launch immediately).
	killedTaskIDs, preKillEpochs, err := waitForWorkerRunningTasks(ctx, pool, "chaos-w1", 15*time.Second)
	if err != nil {
		return err
	}

	killTime := time.Now()
	if err := cmd1.Process.Kill(); err != nil {
		return fmt.Errorf("SIGKILL chaos-w1: %w", err)
	}
	_ = cmd1.Wait()
	cmd1.Process = nil

	// Wait for the reaper to reap at least 1 expired lease after chaos-w1's 1500ms TTL expires.
	var timeToReap time.Duration
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if reaper.ReapedTotal() >= 1 {
			timeToReap = time.Since(killTime)
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if timeToReap == 0 {
		return fmt.Errorf("reaper did not reap chaos-w1 tasks within 15s (errors=%d)", reaper.ErrorsTotal())
	}

	// Wait for all 3 runs to complete cleanly via survivor chaos-w2.
	for {
		var succeededRuns int64
		if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM runs WHERE status = 'succeeded'`).Scan(&succeededRuns); err != nil {
			return fmt.Errorf("poll chaos runs: %w", err)
		}
		if succeededRuns == numRuns {
			break
		}
		if time.Since(killTime) > 45*time.Second {
			return fmt.Errorf("timed out waiting for chaos recovery (%d/%d runs succeeded)", succeededRuns, numRuns)
		}
		time.Sleep(50 * time.Millisecond)
	}
	recoveryLatency := time.Since(killTime)

	// Verify lease_epoch bumped on the killed tasks and 12/12 tasks succeeded.
	var maxEpoch int64
	killedIDStrings := make([]string, 0, len(killedTaskIDs))
	for i, tid := range killedTaskIDs {
		tk, getErr := st.GetTask(ctx, tid)
		if getErr != nil {
			return fmt.Errorf("get killed task %s: %w", tid, getErr)
		}
		if tk.LeaseEpoch <= preKillEpochs[i] {
			return fmt.Errorf("task %s lease_epoch did not increment after reap (before=%d after=%d)", tid, preKillEpochs[i], tk.LeaseEpoch)
		}
		if tk.LeaseEpoch > maxEpoch {
			maxEpoch = tk.LeaseEpoch
		}
		killedIDStrings = append(killedIDStrings, tid.String())
	}

	var tasksTotal, tasksSucceeded int
	if err := pool.QueryRow(ctx, `
		SELECT COUNT(*), COUNT(*) FILTER (WHERE state = 'succeeded')
		FROM tasks
		WHERE run_id = ANY($1)
	`, runIDs).Scan(&tasksTotal, &tasksSucceeded); err != nil {
		return fmt.Errorf("verify chaos tasks: %w", err)
	}
	if tasksTotal != 12 || tasksSucceeded != 12 {
		return fmt.Errorf("expected 12/12 tasks succeeded, got %d/%d", tasksSucceeded, tasksTotal)
	}

	// Cleanly shut down survivor chaos-w2 and sweep chaos-w1's orphaned sibling containers.
	if err := cmd2.Process.Signal(syscall.SIGTERM); err != nil {
		return fmt.Errorf("SIGTERM chaos-w2: %w", err)
	}
	_ = cmd2.Wait()
	cmd2.Process = nil

	orphansCleaned, err := dockerRT.CleanupOrphans(ctx, "chaos-w1")
	if err != nil {
		return fmt.Errorf("CleanupOrphans(chaos-w1): %w", err)
	}

	leftovers, err := countManagedContainers(ctx, dockerCli)
	if err != nil {
		return err
	}
	if leftovers != 0 {
		return fmt.Errorf("expected 0 leftover crucible.managed=true containers, found %d", leftovers)
	}

	res := chaosResult{
		KilledWorker:       "chaos-w1",
		SurvivorWorker:     "chaos-w2",
		RunsSubmitted:      numRuns,
		RunsSucceeded:      numRuns,
		TasksTotal:         tasksTotal,
		TasksSucceeded:     tasksSucceeded,
		KilledActiveTasks:  len(killedTaskIDs),
		ReapedLeasesTotal:  reaper.ReapedTotal(),
		MaxObservedEpoch:   maxEpoch,
		TimeToReapMS:       round2(float64(timeToReap.Microseconds()) / 1000.0),
		RecoveryLatencySec: round2(recoveryLatency.Seconds()),
		OrphansCleaned:     orphansCleaned,
		LeftoverContainers: leftovers,
		KilledTaskIDs:      killedIDStrings,
	}

	printChaosResult(res)
	return nil
}

func startWorkerProc(workerBin, dsn, workerID string) *exec.Cmd {
	cmd := exec.Command(workerBin) // #nosec G204 -- controlled local compiled binary path
	cmd.Env = append(os.Environ(),
		"DATABASE_URL="+dsn,
		"WORKER_ID="+workerID,
		"WORKER_RUNTIME_MODE=docker",
		"WORKER_CONCURRENCY=2",
		"LEASE_TTL_MS=1500",
		"HEARTBEAT_INTERVAL_MS=400",
		"POLL_INTERVAL_MS=100",
		"SHUTDOWN_GRACE_SEC=5",
		"DOCKER_ALLOWED_IMAGES=alpine:3.20,python:3.12-alpine",
	)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	_ = cmd.Start()
	return cmd
}

func waitForWorkersActive(ctx context.Context, st *store.Store, expected []string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		workers, err := st.ListActiveWorkers(ctx, 10*time.Second)
		if err == nil {
			seen := make(map[string]bool, len(workers))
			for _, w := range workers {
				seen[w.ID] = true
			}
			allOK := true
			for _, id := range expected {
				if !seen[id] {
					allOK = false
					break
				}
			}
			if allOK {
				return nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for workers %v to register", expected)
}

func waitForWorkerRunningTasks(ctx context.Context, pool *pgxpool.Pool, workerID string, timeout time.Duration) ([]uuid.UUID, []int64, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		rows, err := pool.Query(ctx, `
			SELECT id, lease_epoch
			FROM tasks
			WHERE state = 'running' AND worker_id = $1
			ORDER BY id ASC
		`, workerID)
		if err != nil {
			return nil, nil, err
		}
		var ids []uuid.UUID
		var epochs []int64
		for rows.Next() {
			var id uuid.UUID
			var ep int64
			if scanErr := rows.Scan(&id, &ep); scanErr != nil {
				rows.Close()
				return nil, nil, scanErr
			}
			ids = append(ids, id)
			epochs = append(epochs, ep)
		}
		rows.Close()
		if len(ids) >= 1 {
			return ids, epochs, nil
		}
		time.Sleep(30 * time.Millisecond)
	}
	return nil, nil, fmt.Errorf("timed out waiting for %s to claim active running tasks", workerID)
}

func buildChaosDiamondDAG(idx int) domain.CreateRunRequest {
	spec := func(key string, deps ...string) domain.TaskSpec {
		return domain.TaskSpec{
			Key:            key,
			Name:           key,
			Runtime:        domain.RuntimeDocker,
			Image:          "alpine:3.20",
			Command:        []string{"sh", "-c", "sleep 1.5 && echo " + key},
			DependsOn:      deps,
			CPUMillicores:  250,
			MemoryMB:       32,
			PIDsLimit:      16,
			TimeoutSeconds: 15,
			MaxAttempts:    3,
		}
	}
	return domain.CreateRunRequest{
		Name: fmt.Sprintf("chaos-dag-%d", idx),
		Tasks: []domain.TaskSpec{
			spec("root"),
			spec("left", "root"),
			spec("right", "root"),
			spec("join", "left", "right"),
		},
	}
}

func countManagedContainers(ctx context.Context, cli *client.Client) (int, error) {
	listCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ctrs, err := cli.ContainerList(listCtx, container.ListOptions{
		All:     true,
		Filters: filters.NewArgs(filters.Arg("label", "crucible.managed=true")),
	})
	if err != nil {
		return 0, fmt.Errorf("list managed containers: %w", err)
	}
	return len(ctrs), nil
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func printChaosResult(r chaosResult) {
	fmt.Println("## SIGKILL Chaos Recovery Benchmark (LEASE_TTL_MS=1500, REAPER_INTERVAL_MS=250, 3 x 4-node Docker Diamond DAGs)")
	fmt.Println()
	fmt.Println("| Killed Worker | Survivor | Active Tasks Killed | Reaped Leases | Max Epoch | Time-to-Reap (ms) | Full Recovery Latency (s) | Runs Succeeded | Tasks Succeeded | Orphans Cleaned | Leftovers |")
	fmt.Println("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	fmt.Printf("| `%s` | `%s` | %d | %d | %d | %.2f | %.2f | %d/%d | %d/%d | %d | %d |\n",
		r.KilledWorker, r.SurvivorWorker, r.KilledActiveTasks, r.ReapedLeasesTotal,
		r.MaxObservedEpoch, r.TimeToReapMS, r.RecoveryLatencySec,
		r.RunsSucceeded, r.RunsSubmitted, r.TasksSucceeded, r.TasksTotal,
		r.OrphansCleaned, r.LeftoverContainers)
	fmt.Println()
	raw, _ := json.MarshalIndent(r, "", "  ")
	fmt.Println("JSON:")
	fmt.Println(string(raw))
}
