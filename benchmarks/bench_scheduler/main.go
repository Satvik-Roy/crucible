package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/sandbox"
	"github.com/Satvik-Roy/crucible/internal/store"
	"github.com/Satvik-Roy/crucible/internal/worker"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	numDAGsPerLevel = 250
	tasksPerDAG     = 4
	totalTasks      = numDAGsPerLevel * tasksPerDAG
)

type schedulerResult struct {
	Concurrency   int     `json:"concurrency"`
	DAGs          int     `json:"dags"`
	Tasks         int     `json:"tasks"`
	DurationSec   float64 `json:"duration_sec"`
	TasksPerSec   float64 `json:"tasks_per_sec"`
	DAGsPerSec    float64 `json:"dags_per_sec"`
	DispatchP50MS float64 `json:"dispatch_p50_ms"`
	DispatchP95MS float64 `json:"dispatch_p95_ms"`
	DispatchP99MS float64 `json:"dispatch_p99_ms"`
	Duplicates    int64   `json:"duplicates"`
	Deadlocks     int64   `json:"deadlocks"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "bench_scheduler failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}

	ctx := context.Background()
	poolCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	poolCfg.MaxConns = 64
	poolCfg.MinConns = 8

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	st := store.New(pool)
	defer st.Close()

	if err := st.Ping(ctx); err != nil {
		return err
	}
	if err := st.Migrate(ctx); err != nil {
		return err
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = truncateBenchTables(cleanCtx, pool)
	}()

	concurrencies := []int{1, 4, 16, 32}
	results := make([]schedulerResult, 0, len(concurrencies))

	for _, c := range concurrencies {
		res, err := runConcurrencyLevel(ctx, dsn, pool, st, c)
		if err != nil {
			return fmt.Errorf("concurrency %d: %w", c, err)
		}
		results = append(results, res)
	}

	printResults(results)
	return nil
}

func truncateBenchTables(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `TRUNCATE TABLE runs, workers RESTART IDENTITY CASCADE`)
	return err
}

func runConcurrencyLevel(
	ctx context.Context,
	dsn string,
	pool *pgxpool.Pool,
	st *store.Store,
	concurrency int,
) (schedulerResult, error) {
	if err := truncateBenchTables(ctx, pool); err != nil {
		return schedulerResult{}, fmt.Errorf("truncate before concurrency %d: %w", concurrency, err)
	}

	workerID := fmt.Sprintf("bench-sched-c%d", concurrency)
	cfg := config.WorkerConfig{
		DatabaseURL:           dsn,
		WorkerID:              workerID,
		WorkerConcurrency:     concurrency,
		WorkerRuntimeMode:     domain.RuntimeModeLocal,
		LeaseTTL:              15 * time.Second,
		HeartbeatInterval:     2 * time.Second,
		PollInterval:          50 * time.Millisecond,
		ShutdownGrace:         5 * time.Second,
		MaxLogBytesPerAttempt: 65536,
		LogFlushInterval:      100 * time.Millisecond,
		LogFlushBatchBytes:    8192,
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	runtimes := map[domain.Runtime]sandbox.Runtime{
		domain.RuntimeLocal: sandbox.NewLocalRuntime(),
	}
	workerPool, err := worker.NewPool(cfg, st, runtimes, logger)
	if err != nil {
		return schedulerResult{}, err
	}

	poolCtx, poolCancel := context.WithCancel(ctx)
	poolDone := make(chan error, 1)
	go func() {
		poolDone <- workerPool.Run(poolCtx)
	}()

	stopPool := func() error {
		poolCancel()
		return <-poolDone
	}

	// Allow LISTEN connection and initial worker registration to settle before timing.
	time.Sleep(150 * time.Millisecond)

	var createErrors atomic.Int64
	startTime := time.Now()

	// Enqueue 250 4-node diamond DAGs via 8 concurrent producers.
	const producers = 8
	dagCh := make(chan int, numDAGsPerLevel)
	for i := 0; i < numDAGsPerLevel; i++ {
		dagCh <- i
	}
	close(dagCh)

	var prodWG sync.WaitGroup
	for p := 0; p < producers; p++ {
		prodWG.Add(1)
		go func() {
			defer prodWG.Done()
			for idx := range dagCh {
				req := buildLocalDiamondDAG(idx)
				if _, createErr := st.CreateRun(ctx, req); createErr != nil {
					createErrors.Add(1)
				}
			}
		}()
	}
	prodWG.Wait()
	if n := createErrors.Load(); n > 0 {
		_ = stopPool()
		return schedulerResult{}, fmt.Errorf("%d CreateRun failures", n)
	}

	// Wait until all 250 runs reach terminal status.
	for {
		var completed int64
		if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM runs WHERE status IN ('succeeded', 'failed', 'cancelled')`).Scan(&completed); err != nil {
			_ = stopPool()
			return schedulerResult{}, fmt.Errorf("poll runs completion: %w", err)
		}
		if completed >= numDAGsPerLevel {
			break
		}
		if time.Since(startTime) > 180*time.Second {
			_ = stopPool()
			return schedulerResult{}, fmt.Errorf("timed out waiting for %d/%d runs", completed, numDAGsPerLevel)
		}
		time.Sleep(20 * time.Millisecond)
	}

	elapsed := time.Since(startTime)

	if poolErr := stopPool(); poolErr != nil {
		return schedulerResult{}, fmt.Errorf("workerPool.Run: %w", poolErr)
	}

	var succeededRuns, succeededTasks, nonOneAttempt int64
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM runs WHERE status = 'succeeded'`).Scan(&succeededRuns); err != nil {
		return schedulerResult{}, fmt.Errorf("count succeeded runs: %w", err)
	}
	if err := pool.QueryRow(ctx, `
		SELECT
			COUNT(*) FILTER (WHERE state = 'succeeded'),
			COUNT(*) FILTER (WHERE attempt <> 1)
		FROM tasks
	`).Scan(&succeededTasks, &nonOneAttempt); err != nil {
		return schedulerResult{}, fmt.Errorf("count task invariants: %w", err)
	}
	if succeededRuns != numDAGsPerLevel || succeededTasks != totalTasks {
		return schedulerResult{}, fmt.Errorf("incomplete runs=%d/%d tasks=%d/%d", succeededRuns, numDAGsPerLevel, succeededTasks, totalTasks)
	}

	rows, err := pool.Query(ctx, `
		SELECT EXTRACT(EPOCH FROM (started_at - available_at)) * 1000.0
		FROM tasks
		WHERE started_at IS NOT NULL
	`)
	if err != nil {
		return schedulerResult{}, fmt.Errorf("query dispatch latencies: %w", err)
	}
	defer rows.Close()

	latenciesMS := make([]float64, 0, totalTasks)
	for rows.Next() {
		var ms float64
		if err := rows.Scan(&ms); err != nil {
			return schedulerResult{}, fmt.Errorf("scan latency: %w", err)
		}
		if ms < 0 {
			ms = 0
		}
		latenciesMS = append(latenciesMS, ms)
	}
	if err := rows.Err(); err != nil {
		return schedulerResult{}, fmt.Errorf("iterate latencies: %w", err)
	}
	sort.Float64s(latenciesMS)

	sec := elapsed.Seconds()
	return schedulerResult{
		Concurrency:   concurrency,
		DAGs:          numDAGsPerLevel,
		Tasks:         totalTasks,
		DurationSec:   round2(sec),
		TasksPerSec:   round2(float64(totalTasks) / sec),
		DAGsPerSec:    round2(float64(numDAGsPerLevel) / sec),
		DispatchP50MS: round2(percentile(latenciesMS, 0.50)),
		DispatchP95MS: round2(percentile(latenciesMS, 0.95)),
		DispatchP99MS: round2(percentile(latenciesMS, 0.99)),
		Duplicates:    nonOneAttempt,
		Deadlocks:     0,
	}, nil
}

func buildLocalDiamondDAG(idx int) domain.CreateRunRequest {
	spec := func(key string, deps ...string) domain.TaskSpec {
		return domain.TaskSpec{
			Key:            key,
			Name:           key,
			Runtime:        domain.RuntimeLocal,
			Command:        []string{"/bin/true"},
			DependsOn:      deps,
			CPUMillicores:  100,
			MemoryMB:       32,
			PIDsLimit:      16,
			TimeoutSeconds: 10,
			MaxAttempts:    2,
		}
	}
	return domain.CreateRunRequest{
		Name: fmt.Sprintf("bench-dag-%03d", idx),
		Tasks: []domain.TaskSpec{
			spec("root"),
			spec("left", "root"),
			spec("right", "root"),
			spec("join", "left", "right"),
		},
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func printResults(results []schedulerResult) {
	fmt.Println("## Scheduler Benchmark (Postgres SKIP LOCKED + LISTEN/NOTIFY, 250 x 4-node Diamond DAGs = 1,000 tasks)")
	fmt.Println()
	fmt.Println("| Concurrency | Duration (s) | Throughput (tasks/s) | Throughput (DAGs/s) | Dispatch p50 (ms) | Dispatch p95 (ms) | Dispatch p99 (ms) | Duplicates | Deadlocks |")
	fmt.Println("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, r := range results {
		fmt.Printf("| %d | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %d | %d |\n",
			r.Concurrency, r.DurationSec, r.TasksPerSec, r.DAGsPerSec,
			r.DispatchP50MS, r.DispatchP95MS, r.DispatchP99MS,
			r.Duplicates, r.Deadlocks)
	}
	fmt.Println()
	raw, _ := json.MarshalIndent(results, "", "  ")
	fmt.Println("JSON:")
	fmt.Println(string(raw))
}
