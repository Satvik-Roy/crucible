package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/sandbox"
	"github.com/Satvik-Roy/crucible/internal/store"

	"github.com/docker/docker/client"
	"github.com/google/uuid"
)

func newDockerVerifyClient(t *testing.T) *client.Client {
	t.Helper()

	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatalf("create docker verify client: %v", err)
	}
	return cli
}

func setupWorkerWithExistingStore(
	t *testing.T,
	s *store.Store,
	concurrency int,
	maxLogBytes int64,
) (*store.Store, config.WorkerConfig, *sandbox.DockerRuntime, *client.Client) {
	t.Helper()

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
		_, _ = dockerRT.CleanupOrphans(ctx, workerID)
		_ = dockerRT.Close()
		_ = dockerCli.Close()
	})

	cfg := config.WorkerConfig{
		DatabaseURL:           os.Getenv("DATABASE_URL"),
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

func TestEpochFencedLogWrites_ReapedZombieWorkerImmediateCancellation(t *testing.T) {
	s, pool := setupTestStore(t)
	ctx := context.Background()

	workerID := "zombie-log-worker-" + uuid.NewString()[:8]
	dockerRT, err := sandbox.NewDockerRuntime(workerID, []string{"alpine:3.20"})
	if err != nil {
		t.Fatalf("NewDockerRuntime: %v", err)
	}
	dockerCli := newDockerVerifyClient(t)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = dockerRT.CleanupOrphans(cleanCtx, workerID)
		_ = dockerRT.Close()
		_ = dockerCli.Close()
	})

	cfg := config.WorkerConfig{
		DatabaseURL:           os.Getenv("DATABASE_URL"),
		WorkerID:              workerID,
		WorkerConcurrency:     1,
		WorkerRuntimeMode:     domain.RuntimeModeDocker,
		LeaseTTL:              8 * time.Second,
		HeartbeatInterval:     2 * time.Second,
		PollInterval:          50 * time.Millisecond,
		ShutdownGrace:         5 * time.Second,
		MaxLogBytesPerAttempt: config.DefaultMaxLogBytesPerAttempt,
		LogFlushInterval:      40 * time.Millisecond,
		LogFlushBatchBytes:    64,
		DockerAllowedImages:   []string{"alpine:3.20"},
	}

	// Run a container that streams a tick every 100ms for up to 30s unless canceled.
	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "fenced-log-cancellation",
		Tasks: []domain.TaskSpec{
			{
				Key:            "slow_chatter",
				Name:           "Slow Chatter",
				Runtime:        domain.RuntimeDocker,
				Image:          "alpine:3.20",
				Command:        []string{"sh", "-c", "i=0; while [ $i -lt 300 ]; do i=$((i+1)); echo \"tick-$i\"; sleep 0.1; done"},
				CPUMillicores:  250,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 30,
				MaxAttempts:    2,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	taskID := run.Tasks[0].ID

	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	poolStopped := false
	defer func() {
		if !poolStopped {
			stopPool()
		}
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	// Wait until worker claims the task (attempt=1, lease_epoch=1) and emits at least 1 log chunk.
	deadline := time.Now().Add(12 * time.Second)
	var firstEpoch int64
	for time.Now().Before(deadline) {
		tk, err := s.GetTask(ctx, taskID)
		if err == nil && tk.State == domain.TaskStatusRunning && tk.LeaseEpoch == 1 {
			logs, logErr := s.ListTaskLogs(ctx, taskID, 0, 10)
			if logErr == nil && len(logs) > 0 {
				firstEpoch = tk.LeaseEpoch
				break
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	if firstEpoch != 1 {
		t.Fatalf("timed out waiting for task to run and stream initial logs")
	}

	// Simulate lease expiry & reaper bumping lease_epoch -> 2 while zombie worker is still streaming logs.
	if _, err := pool.Exec(ctx, `
		UPDATE tasks
		SET lease_expires_at = NOW() - INTERVAL '2 seconds'
		WHERE id = $1
	`, taskID); err != nil {
		t.Fatalf("force lease expiration: %v", err)
	}

	reaped, err := s.ReapExpiredLeases(ctx, 50)
	if err != nil || reaped != 1 {
		t.Fatalf("expected ReapExpiredLeases to reap 1 task, got reaped=%d err=%v", reaped, err)
	}

	// Direct fenced log write with stale epoch 1 MUST return domain.ErrLeaseLost.
	if _, err := s.AppendLogChunk(ctx, taskID, workerID, 1, 1, domain.LogStreamStdout, "stale-zombie-chunk\n"); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost for stale log write, got %v", err)
	}

	// Verify the worker cancels the zombie attempt promptly (< 5s) via BoundedLogSink ErrLeaseLost hook,
	// stops the 30s container, and reclaims on attempt 2 (lease_epoch >= 3).
	cancelDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(cancelDeadline) {
		tk, err := s.GetTask(ctx, taskID)
		if err != nil {
			t.Fatalf("GetTask: %v", err)
		}
		if tk.LeaseEpoch >= 3 {
			logs, err := s.ListTaskLogs(ctx, taskID, 0, 1000)
			if err != nil {
				t.Fatalf("ListTaskLogs: %v", err)
			}
			for _, l := range logs {
				if strings.Contains(l.Chunk, "stale-zombie-chunk") {
					t.Fatalf("stale zombie log chunk persisted unexpectedly: %+v", l)
				}
			}
			stopPool()
			poolStopped = true
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("expected reaped task to be canceled & reclaimed within 5s via BoundedLogSink lease-loss hook")
}

func TestArtifactHandoff_RealEvalDiamondDAG(t *testing.T) {
	s, _, ts := setupTestAPIServer(t)

	_, cfg, dockerRT, dockerCli := setupWorkerWithExistingStore(t, s, 2, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	rawSpec, err := os.ReadFile(filepath.Join("..", "..", "examples", "eval_diamond_dag.json"))
	if err != nil {
		t.Fatalf("read eval_diamond_dag.json: %v", err)
	}
	var req domain.CreateRunRequest
	if err := json.Unmarshal(rawSpec, &req); err != nil {
		t.Fatalf("unmarshal eval_diamond_dag.json: %v", err)
	}

	status, body := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs", req, nil)
	if status != http.StatusCreated {
		t.Fatalf("POST /v1/runs expected 201, got %d: %s", status, string(body))
	}
	var created domain.Run
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatalf("decode created run: %v", err)
	}

	finalRun := waitForRunTerminal(t, s, created.ID, 40*time.Second)
	if finalRun.Status != domain.RunStatusSucceeded {
		t.Fatalf("expected eval DAG run succeeded, got %s (tasks=%+v)", finalRun.Status, finalRun.Tasks)
	}
	if len(finalRun.Artifacts) != 4 {
		t.Fatalf("expected 4 persisted artifacts on run, got %d", len(finalRun.Artifacts))
	}

	artByKey := make(map[string]domain.TaskArtifact, len(finalRun.Artifacts))
	for _, a := range finalRun.Artifacts {
		if len(a.SHA256Hex) != 64 || a.SizeBytes < 1 || a.SizeBytes > domain.MaxArtifactBytes {
			t.Fatalf("invalid artifact metadata on %s: %+v", a.TaskKey, a)
		}
		artByKey[a.TaskKey] = a
	}

	var verdict struct {
		Winner       string             `json:"winner"`
		Scores       map[string]float64 `json:"scores"`
		ParentHashes map[string]string  `json:"parent_hashes"`
	}
	if err := json.Unmarshal(artByKey["aggregate_verdict"].Payload, &verdict); err != nil {
		t.Fatalf("unmarshal verdict payload: %v", err)
	}
	if verdict.Winner != "model_beta" {
		t.Fatalf("expected winner=model_beta, got %q (payload=%s)", verdict.Winner, string(artByKey["aggregate_verdict"].Payload))
	}
	if verdict.Scores["model_alpha"] != 0.5 || verdict.Scores["model_beta"] != 1.0 {
		t.Fatalf("unexpected model scores: %+v", verdict.Scores)
	}
	if verdict.ParentHashes["eval_model_alpha"] != artByKey["eval_model_alpha"].SHA256Hex ||
		verdict.ParentHashes["eval_model_beta"] != artByKey["eval_model_beta"].SHA256Hex {
		t.Fatalf("parent_hashes mismatch in aggregate_verdict: got %+v vs store alpha=%s beta=%s",
			verdict.ParentHashes, artByKey["eval_model_alpha"].SHA256Hex, artByKey["eval_model_beta"].SHA256Hex)
	}

	// Verify API GET /v1/tasks/{id}/artifact endpoint returns TaskArtifactDetail + parent provenance.
	verdictTaskID := artByKey["aggregate_verdict"].TaskID
	artStatus, artBody := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/tasks/"+verdictTaskID.String()+"/artifact", nil, nil)
	if artStatus != http.StatusOK {
		t.Fatalf("GET /v1/tasks/{id}/artifact expected 200, got %d: %s", artStatus, string(artBody))
	}
	var detail domain.TaskArtifactDetail
	if err := json.Unmarshal(artBody, &detail); err != nil {
		t.Fatalf("decode TaskArtifactDetail: %v", err)
	}
	if detail.Artifact == nil || detail.Artifact.SHA256Hex != artByKey["aggregate_verdict"].SHA256Hex {
		t.Fatalf("unexpected artifact detail: %+v", detail)
	}
	if len(detail.ConsumedInputs) != 2 {
		t.Fatalf("expected 2 consumed parent inputs on aggregate_verdict, got %+v", detail.ConsumedInputs)
	}

	// Verify 400 on bad UUID and 404 on unknown task UUID.
	badStatus, _ := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/tasks/not-a-uuid/artifact", nil, nil)
	if badStatus != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid UUID, got %d", badStatus)
	}
	missStatus, _ := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/tasks/"+uuid.NewString()+"/artifact", nil, nil)
	if missStatus != http.StatusNotFound {
		t.Fatalf("expected 404 on unknown task UUID, got %d", missStatus)
	}
}

func TestArtifactFencing_ZombieRejectedZeroArtifactRows(t *testing.T) {
	s, _ := setupTestStore(t)
	ctx := context.Background()

	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name:  "artifact-zombie-fencing",
		Tasks: []domain.TaskSpec{makeTaskSpec("producer", 2)},
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	claimed1, err := s.ClaimNextTask(ctx, "worker-1", 40*time.Millisecond, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("worker-1 ClaimNextTask: %v", err)
	}
	time.Sleep(75 * time.Millisecond)
	reaped, err := s.ReapExpiredLeases(ctx, 50)
	if err != nil || reaped != 1 {
		t.Fatalf("ReapExpiredLeases got reaped=%d err=%v", reaped, err)
	}

	staleExt := sandbox.NewArtifactExtractor(nil, domain.MaxArtifactBytes)
	_, _ = staleExt.Write([]byte("__CRUCIBLE_ARTIFACT__={\"stale\":true}\n"))
	staleArt, err := staleExt.Finalize()
	if err != nil || staleArt == nil {
		t.Fatalf("prepare stale artifact failed: %v", err)
	}

	// Stale zombie CompleteTaskSucceeded MUST return ErrLeaseLost and persist 0 rows in task_artifacts.
	if err := s.CompleteTaskSucceeded(ctx, claimed1.ID, "worker-1", claimed1.LeaseEpoch, 0, staleArt); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on stale CompleteTaskSucceeded, got %v", err)
	}
	runArts, err := s.GetRunArtifacts(ctx, run.ID)
	if err != nil || len(runArts) != 0 {
		t.Fatalf("expected 0 artifacts after zombie rejection, got %d err=%v", len(runArts), err)
	}

	time.Sleep(25 * time.Millisecond)
	claimed2, err := s.ClaimNextTask(ctx, "worker-2", 5*time.Second, dockerOnlyRuntimes)
	if err != nil {
		t.Fatalf("worker-2 ClaimNextTask: %v", err)
	}

	freshExt := sandbox.NewArtifactExtractor(nil, domain.MaxArtifactBytes)
	_, _ = freshExt.Write([]byte("__CRUCIBLE_ARTIFACT__={\"winner\":\"worker-2\"}\n"))
	freshArt, err := freshExt.Finalize()
	if err != nil || freshArt == nil {
		t.Fatalf("prepare fresh artifact failed: %v", err)
	}
	if err := s.CompleteTaskSucceeded(ctx, claimed2.ID, "worker-2", claimed2.LeaseEpoch, 0, freshArt); err != nil {
		t.Fatalf("worker-2 CompleteTaskSucceeded failed: %v", err)
	}

	runArts, err = s.GetRunArtifacts(ctx, run.ID)
	if err != nil || len(runArts) != 1 {
		t.Fatalf("expected 1 artifact after worker-2 commit, got %d err=%v", len(runArts), err)
	}
	var persistedWinner struct {
		Winner string `json:"winner"`
	}
	if err := json.Unmarshal(runArts[0].Payload, &persistedWinner); err != nil {
		t.Fatalf("unmarshal persisted artifact payload: %v", err)
	}
	if runArts[0].LeaseEpoch != claimed2.LeaseEpoch || runArts[0].SHA256Hex != freshArt.SHA256Hex || persistedWinner.Winner != "worker-2" {
		t.Fatalf("unexpected persisted artifact: %+v", runArts[0])
	}
}

func TestArtifactSecurity_NoEnvSpoofingAndSiblingIsolation(t *testing.T) {
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 2, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	ctx := context.Background()
	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "artifact-env-isolation",
		Tasks: []domain.TaskSpec{
			{
				Key:            "parent_a",
				Name:           "Parent A",
				Runtime:        domain.RuntimeDocker,
				Image:          "python:3.12-alpine",
				Command:        []string{"python3", "-c", "print('__CRUCIBLE_ARTIFACT__={\"origin\":\"parent_a\"}')"},
				CPUMillicores:  250,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
			{
				Key:            "sibling_b",
				Name:           "Unrelated Sibling B",
				Runtime:        domain.RuntimeDocker,
				Image:          "python:3.12-alpine",
				Command:        []string{"python3", "-c", "print('__CRUCIBLE_ARTIFACT__={\"origin\":\"sibling_b\"}')"},
				CPUMillicores:  250,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
			{
				Key:       "child",
				Name:      "Child Verifier",
				Runtime:   domain.RuntimeDocker,
				Image:     "python:3.12-alpine",
				DependsOn: []string{"parent_a"},
				Env: map[string]string{
					"CRUCIBLE_INPUTS_JSON":           `{"spoofed":"hacker"}`,
					"CRUCIBLE_INPUT_PROVENANCE_JSON": `[{"parent_task_key":"spoofed"}]`,
				},
				Command: []string{
					"python3", "-c",
					"import json, os\ninps = json.loads(os.environ['CRUCIBLE_INPUTS_JSON'])\nprov = json.loads(os.environ['CRUCIBLE_INPUT_PROVENANCE_JSON'])\nassert list(inps.keys()) == ['parent_a'], f'unexpected keys: {inps}'\nassert 'spoofed' not in inps and 'sibling_b' not in inps\nassert len(prov) == 1 and prov[0]['parent_task_key'] == 'parent_a'\nprint('__CRUCIBLE_ARTIFACT__=' + json.dumps({'verified_keys': list(inps.keys()), 'parent_hash': prov[0]['sha256_hex']}))",
				},
				CPUMillicores:  250,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	finalRun := waitForRunTerminal(t, s, run.ID, 30*time.Second)
	if finalRun.Status != domain.RunStatusSucceeded {
		t.Fatalf("expected run succeeded (no spoofed env / sibling leak), got %s (tasks=%+v)", finalRun.Status, finalRun.Tasks)
	}

	artByKey := map[string]domain.TaskArtifact{}
	for _, a := range finalRun.Artifacts {
		artByKey[a.TaskKey] = a
	}
	var childOut struct {
		VerifiedKeys []string `json:"verified_keys"`
		ParentHash   string   `json:"parent_hash"`
	}
	if err := json.Unmarshal(artByKey["child"].Payload, &childOut); err != nil {
		t.Fatalf("decode child artifact: %v", err)
	}
	if len(childOut.VerifiedKeys) != 1 || childOut.VerifiedKeys[0] != "parent_a" || childOut.ParentHash != artByKey["parent_a"].SHA256Hex {
		t.Fatalf("unexpected child verification payload: %+v", childOut)
	}
}

func TestArtifactValidation_MalformedDuplicateOversizedAndCombinedInputsCap(t *testing.T) {
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 2, config.DefaultMaxLogBytesPerAttempt)
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	ctx := context.Background()

	cases := []struct {
		name      string
		pyCmd     string
		errSubstr string
	}{
		{
			name:      "duplicate-marker",
			pyCmd:     `print('__CRUCIBLE_ARTIFACT__={"a":1}'); print('__CRUCIBLE_ARTIFACT__={"a":2}')`,
			errSubstr: "duplicate artifact",
		},
		{
			name:      "invalid-json",
			pyCmd:     `print('__CRUCIBLE_ARTIFACT__={not-valid-json')`,
			errSubstr: "invalid artifact JSON",
		},
		{
			name:      "oversized-65k",
			pyCmd:     `import json; print('__CRUCIBLE_ARTIFACT__=' + json.dumps({'blob': 'x' * 70000}))`,
			errSubstr: "exceeds",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run, err := s.CreateRun(ctx, domain.CreateRunRequest{
				Name: tc.name,
				Tasks: []domain.TaskSpec{
					{
						Key:            "bad",
						Name:           tc.name,
						Runtime:        domain.RuntimeDocker,
						Image:          "python:3.12-alpine",
						Command:        []string{"python3", "-c", tc.pyCmd},
						CPUMillicores:  250,
						MemoryMB:       64,
						PIDsLimit:      16,
						TimeoutSeconds: 15,
						MaxAttempts:    1,
					},
				},
			})
			if err != nil {
				t.Fatalf("CreateRun(%s): %v", tc.name, err)
			}

			finalRun := waitForRunTerminal(t, s, run.ID, 25*time.Second)
			if finalRun.Status != domain.RunStatusFailed {
				t.Fatalf("expected run failed for %s, got %s", tc.name, finalRun.Status)
			}
			tk := finalRun.Tasks[0]
			if tk.State != domain.TaskStatusDeadLetter {
				t.Fatalf("expected dead_letter for %s, got %s", tc.name, tk.State)
			}
			if tk.ErrorMessage == nil || !strings.Contains(*tk.ErrorMessage, tc.errSubstr) {
				t.Fatalf("expected error containing %q for %s, got %v", tc.errSubstr, tc.name, tk.ErrorMessage)
			}
			if len(finalRun.Artifacts) != 0 {
				t.Fatalf("expected 0 artifacts persisted for invalid %s, got %d", tc.name, len(finalRun.Artifacts))
			}
		})
	}

	// Combined parent inputs > 98304 bytes (MaxChildInputsBytes): two 56 KB parent artifacts -> child fails ErrInputsTooLarge.
	t.Run("combined-child-inputs-over-cap", func(t *testing.T) {
		run, err := s.CreateRun(ctx, domain.CreateRunRequest{
			Name: "inputs-too-large",
			Tasks: []domain.TaskSpec{
				{
					Key:            "p1",
					Name:           "Parent 1 (56KB)",
					Runtime:        domain.RuntimeDocker,
					Image:          "python:3.12-alpine",
					Command:        []string{"python3", "-c", "import json; print('__CRUCIBLE_ARTIFACT__=' + json.dumps({'d': 'a' * 56000}))"},
					CPUMillicores:  250,
					MemoryMB:       64,
					PIDsLimit:      16,
					TimeoutSeconds: 15,
					MaxAttempts:    1,
				},
				{
					Key:            "p2",
					Name:           "Parent 2 (56KB)",
					Runtime:        domain.RuntimeDocker,
					Image:          "python:3.12-alpine",
					Command:        []string{"python3", "-c", "import json; print('__CRUCIBLE_ARTIFACT__=' + json.dumps({'d': 'b' * 56000}))"},
					CPUMillicores:  250,
					MemoryMB:       64,
					PIDsLimit:      16,
					TimeoutSeconds: 15,
					MaxAttempts:    1,
				},
				{
					Key:            "child",
					Name:           "Child Over 96KB Cap",
					Runtime:        domain.RuntimeDocker,
					Image:          "python:3.12-alpine",
					DependsOn:      []string{"p1", "p2"},
					Command:        []string{"python3", "-c", "print('should never run')"},
					CPUMillicores:  250,
					MemoryMB:       64,
					PIDsLimit:      16,
					TimeoutSeconds: 15,
					MaxAttempts:    1,
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateRun: %v", err)
		}

		finalRun := waitForRunTerminal(t, s, run.ID, 30*time.Second)
		if finalRun.Status != domain.RunStatusFailed {
			t.Fatalf("expected run failed on oversized child inputs, got %s", finalRun.Status)
		}
		var childTask *domain.Task
		for i := range finalRun.Tasks {
			if finalRun.Tasks[i].TaskKey == "child" {
				childTask = &finalRun.Tasks[i]
			}
		}
		if childTask == nil || childTask.State != domain.TaskStatusDeadLetter {
			t.Fatalf("expected child dead_letter, got %+v", childTask)
		}
		if childTask.ErrorMessage == nil || !strings.Contains(*childTask.ErrorMessage, "maximum allowed size") {
			t.Fatalf("expected ErrInputsTooLarge error message on child, got %v", childTask.ErrorMessage)
		}
	})
}

func TestDLQReplay_PreservesParentArtifactProvenance(t *testing.T) {
	s, cfg, dockerRT, dockerCli := setupWorkerTest(t, 1, config.DefaultMaxLogBytesPerAttempt)
	ctx := context.Background()

	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "dlq-parent-artifact-preserved",
		Tasks: []domain.TaskSpec{
			{
				Key:            "parent",
				Name:           "Parent Producer",
				Runtime:        domain.RuntimeDocker,
				Image:          "python:3.12-alpine",
				Command:        []string{"python3", "-c", "print('__CRUCIBLE_ARTIFACT__={\"token\":\"immutable-v1\"}')"},
				CPUMillicores:  250,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
			{
				Key:            "child",
				Name:           "Child Consumer",
				Runtime:        domain.RuntimeDocker,
				Image:          "python:3.12-alpine",
				DependsOn:      []string{"parent"},
				Command:        []string{"python3", "-c", "import json, os; inps=json.loads(os.environ['CRUCIBLE_INPUTS_JSON']); prov=json.loads(os.environ['CRUCIBLE_INPUT_PROVENANCE_JSON']); print('__CRUCIBLE_ARTIFACT__=' + json.dumps({'parent_token': inps['parent']['token'], 'parent_sha': prov[0]['sha256_hex']}))"},
				CPUMillicores:  250,
				MemoryMB:       64,
				PIDsLimit:      16,
				TimeoutSeconds: 15,
				MaxAttempts:    1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// Execute parent via store, then fail child attempt=1 into dead_letter.
	parentClaim, err := s.ClaimNextTask(ctx, "manual-worker", 10*time.Second, dockerOnlyRuntimes)
	if err != nil || parentClaim.TaskKey != "parent" {
		t.Fatalf("claim parent failed: task=%+v err=%v", parentClaim, err)
	}
	parentExt := sandbox.NewArtifactExtractor(nil, domain.MaxArtifactBytes)
	_, _ = parentExt.Write([]byte("__CRUCIBLE_ARTIFACT__={\"token\":\"immutable-v1\"}\n"))
	parentArt, err := parentExt.Finalize()
	if err != nil {
		t.Fatalf("finalize parent art: %v", err)
	}
	if err := s.CompleteTaskSucceeded(ctx, parentClaim.ID, "manual-worker", parentClaim.LeaseEpoch, 0, parentArt); err != nil {
		t.Fatalf("complete parent succeeded: %v", err)
	}

	childClaim, err := s.ClaimNextTask(ctx, "manual-worker", 10*time.Second, dockerOnlyRuntimes)
	if err != nil || childClaim.TaskKey != "child" {
		t.Fatalf("claim child failed: task=%+v err=%v", childClaim, err)
	}
	failCode := int32(2)
	if err := s.CompleteTaskFailed(ctx, childClaim.ID, "manual-worker", childClaim.LeaseEpoch, &failCode, "transient child failure"); err != nil {
		t.Fatalf("dead-letter child failed: %v", err)
	}

	// Replay dead_letter child task.
	replayed, err := s.ReplayDeadLetterTask(ctx, childClaim.ID)
	if err != nil {
		t.Fatalf("ReplayDeadLetterTask: %v", err)
	}
	if replayed.State != domain.TaskStatusReady {
		t.Fatalf("expected replayed child ready, got %s", replayed.State)
	}

	// Start real Docker worker pool to execute replayed child.
	stopPool := startTestWorkerPool(t, s, cfg, dockerRT)
	defer func() {
		stopPool()
		assertZeroCrucibleContainers(t, dockerCli)
	}()

	finalRun := waitForRunTerminal(t, s, run.ID, 30*time.Second)
	if finalRun.Status != domain.RunStatusSucceeded {
		t.Fatalf("expected run succeeded after DLQ child replay, got %s", finalRun.Status)
	}

	artByKey := map[string]domain.TaskArtifact{}
	for _, a := range finalRun.Artifacts {
		artByKey[a.TaskKey] = a
	}
	if artByKey["parent"].Attempt != 1 || artByKey["parent"].LeaseEpoch != 1 || artByKey["parent"].SHA256Hex != parentArt.SHA256Hex {
		t.Fatalf("parent artifact was unexpectedly altered: %+v", artByKey["parent"])
	}
	var childPayload struct {
		ParentToken string `json:"parent_token"`
		ParentSHA   string `json:"parent_sha"`
	}
	if err := json.Unmarshal(artByKey["child"].Payload, &childPayload); err != nil {
		t.Fatalf("unmarshal child payload: %v", err)
	}
	if childPayload.ParentToken != "immutable-v1" || childPayload.ParentSHA != parentArt.SHA256Hex {
		t.Fatalf("replayed child did not receive intact parent artifact provenance: %+v", childPayload)
	}
}
