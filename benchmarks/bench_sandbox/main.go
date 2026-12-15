package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/sandbox"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
	"github.com/google/uuid"
)

const sandboxesPerRun = 24

type imageBenchSpec struct {
	Image   string
	Command []string
}

type sandboxResult struct {
	Image        string  `json:"image"`
	Concurrency  int     `json:"concurrency"`
	Samples      int     `json:"samples"`
	DurationSec  float64 `json:"duration_sec"`
	SandboxesSec float64 `json:"sandboxes_per_sec"`
	P50MS        float64 `json:"p50_ms"`
	P95MS        float64 `json:"p95_ms"`
	P99MS        float64 `json:"p99_ms"`
	Leftovers    int     `json:"leftovers"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "bench_sandbox failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()
	workerID := "bench-sandbox-" + uuid.NewString()[:8]

	rt, err := sandbox.NewDockerRuntime(workerID, []string{"alpine:3.20", "python:3.12-alpine"})
	if err != nil {
		return err
	}
	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = rt.CleanupOrphans(cleanCtx, workerID)
		_ = rt.Close()
	}()

	dockerCli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return fmt.Errorf("create docker verify client: %w", err)
	}
	defer func() {
		_ = dockerCli.Close()
	}()

	specs := []imageBenchSpec{
		{Image: "alpine:3.20", Command: []string{"/bin/true"}},
		{Image: "python:3.12-alpine", Command: []string{"python3", "-c", "print('ok')"}},
	}
	concurrencies := []int{1, 4, 8}

	// Warm both images once before timed runs so image pull time is excluded.
	for _, sp := range specs {
		if err := runSingleSandbox(ctx, rt, sp, 0); err != nil {
			return fmt.Errorf("warmup %s: %w", sp.Image, err)
		}
	}

	results := make([]sandboxResult, 0, len(specs)*len(concurrencies))
	for _, sp := range specs {
		for _, c := range concurrencies {
			res, err := benchImageAtConcurrency(ctx, rt, dockerCli, sp, c)
			if err != nil {
				return fmt.Errorf("%s c=%d: %w", sp.Image, c, err)
			}
			results = append(results, res)
		}
	}

	printResults(results)
	return nil
}

func benchImageAtConcurrency(
	ctx context.Context,
	rt *sandbox.DockerRuntime,
	dockerCli *client.Client,
	spec imageBenchSpec,
	concurrency int,
) (sandboxResult, error) {
	jobs := make(chan int, sandboxesPerRun)
	for i := 0; i < sandboxesPerRun; i++ {
		jobs <- i
	}
	close(jobs)

	var mu sync.Mutex
	durations := make([]float64, 0, sandboxesPerRun)
	var errCount atomic.Int64
	var firstErr error

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				iterStart := time.Now()
				if err := runSingleSandbox(ctx, rt, spec, idx); err != nil {
					if errCount.Add(1) == 1 {
						mu.Lock()
						firstErr = err
						mu.Unlock()
					}
					continue
				}
				ms := float64(time.Since(iterStart).Microseconds()) / 1000.0
				mu.Lock()
				durations = append(durations, ms)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	if errCount.Load() > 0 {
		return sandboxResult{}, fmt.Errorf("%d sandbox failures (first: %w)", errCount.Load(), firstErr)
	}

	leftovers, err := countManagedContainers(ctx, dockerCli)
	if err != nil {
		return sandboxResult{}, err
	}
	if leftovers != 0 {
		return sandboxResult{}, fmt.Errorf("found %d leftover crucible.managed=true containers", leftovers)
	}

	sort.Float64s(durations)
	sec := elapsed.Seconds()

	return sandboxResult{
		Image:        spec.Image,
		Concurrency:  concurrency,
		Samples:      sandboxesPerRun,
		DurationSec:  round2(sec),
		SandboxesSec: round2(float64(sandboxesPerRun) / sec),
		P50MS:        round2(percentile(durations, 0.50)),
		P95MS:        round2(percentile(durations, 0.95)),
		P99MS:        round2(percentile(durations, 0.99)),
		Leftovers:    leftovers,
	}, nil
}

func runSingleSandbox(ctx context.Context, rt *sandbox.DockerRuntime, spec imageBenchSpec, idx int) error {
	sink := sandbox.NewBoundedLogSink(16384, 50*time.Millisecond, 4096, nil)
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sink.Close(closeCtx)
	}()

	task := domain.Task{
		ID:              uuid.New(),
		RunID:           uuid.New(),
		TaskKey:         fmt.Sprintf("bench-%d", idx),
		Runtime:         domain.RuntimeDocker,
		Image:           spec.Image,
		Command:         spec.Command,
		CPUMillicores:   250,
		MemoryMB:        64,
		PIDsLimit:       32,
		TimeoutSeconds:  15,
		NetworkDisabled: true,
		LeaseEpoch:      1,
	}

	execCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	res, err := rt.Execute(execCtx, task, nil, sink)
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("unexpected exit code %d: %s", res.ExitCode, res.ErrorMessage)
	}
	return nil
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

func printResults(results []sandboxResult) {
	fmt.Println("## Docker Sibling Sandbox Lifecycle Benchmark (create/attach/start/wait/inspect/remove, 24 samples each)")
	fmt.Println()
	fmt.Println("| Image | Concurrency | Duration (s) | Throughput (sandboxes/s) | p50 (ms) | p95 (ms) | p99 (ms) | Leftover Containers |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---:|")
	for _, r := range results {
		fmt.Printf("| `%s` | %d | %.2f | %.2f | %.2f | %.2f | %.2f | %d |\n",
			r.Image, r.Concurrency, r.DurationSec, r.SandboxesSec,
			r.P50MS, r.P95MS, r.P99MS, r.Leftovers)
	}
	fmt.Println()
	raw, _ := json.MarshalIndent(results, "", "  ")
	fmt.Println("JSON:")
	fmt.Println(string(raw))
}
