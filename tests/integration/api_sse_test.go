package integration_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Satvik-Roy/crucible/internal/api"
	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/store"

	"github.com/google/uuid"
)

func setupTestAPIServer(t *testing.T) (*store.Store, *api.ReaperLoop, *httptest.Server) {
	t.Helper()

	s, _ := setupTestStore(t)
	cfg := config.APIConfig{
		APIAddr:              ":0",
		ReaperInterval:       50 * time.Millisecond,
		ReaperBatchSize:      25,
		ReaperBaseBackoff:    10 * time.Millisecond,
		SSEPollInterval:      30 * time.Millisecond,
		SSEHeartbeatInterval: 1 * time.Second,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reaper := api.NewReaperLoop(s, cfg.ReaperInterval, cfg.ReaperBatchSize, logger)
	srv := api.NewServer(cfg, s, reaper, logger)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	return s, reaper, ts
}

func doJSONRequest(t *testing.T, method, url string, body any, headers map[string]string) (int, []byte) {
	t.Helper()

	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(context.Background(), method, url, reader)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, url, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, data
}

func TestAPIRunsLifecycleAndValidation(t *testing.T) {
	_, _, ts := setupTestAPIServer(t)

	// Embedded UI should serve cleanly at /.
	uiStatus, uiBody := doJSONRequest(t, http.MethodGet, ts.URL+"/", nil, nil)
	if uiStatus != http.StatusOK {
		t.Fatalf("expected 200 for UI root, got %d", uiStatus)
	}
	if !strings.Contains(string(uiBody), "Crucible") {
		t.Fatalf("expected Crucible HTML on /, got %q", string(uiBody[:min(len(uiBody), 120)]))
	}

	// Unknown /v1/ path should return JSON 404.
	notFoundAPIStatus, notFoundAPIBody := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/does-not-exist", nil, nil)
	if notFoundAPIStatus != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown /v1 path, got %d", notFoundAPIStatus)
	}
	if !strings.Contains(string(notFoundAPIBody), `"not_found"`) {
		t.Fatalf("expected JSON not_found error, got %s", string(notFoundAPIBody))
	}

	validReq := domain.CreateRunRequest{
		Name: "api-diamond-run",
		Tasks: []domain.TaskSpec{
			makeTaskSpec("root", 2),
			makeTaskSpec("left", 2, "root"),
			makeTaskSpec("right", 2, "root"),
			makeTaskSpec("join", 2, "left", "right"),
		},
	}

	// 1. Create run with Idempotency-Key header -> 201 Created.
	status1, body := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs", validReq, map[string]string{
		"Idempotency-Key": "idem-api-1",
	})
	if status1 != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d: %s", status1, string(body))
	}
	var created domain.Run
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatalf("decode created run: %v", err)
	}
	if len(created.Tasks) != 4 || len(created.Edges) != 4 {
		t.Fatalf("expected 4 tasks and 4 edges, got %d tasks and %d edges", len(created.Tasks), len(created.Edges))
	}

	// 2. Replay via body field idempotency_key -> 200 OK with same run ID.
	replayReq := validReq
	replayReq.IdempotencyKey = "idem-api-1"
	status2, body2 := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs", replayReq, nil)
	if status2 != http.StatusOK {
		t.Fatalf("expected 200 OK on idempotent replay, got %d: %s", status2, string(body2))
	}
	var replayed domain.Run
	if err := json.Unmarshal(body2, &replayed); err != nil {
		t.Fatalf("decode replayed run: %v", err)
	}
	if replayed.ID != created.ID {
		t.Fatalf("expected replayed run ID %s, got %s", created.ID, replayed.ID)
	}

	// 3. Conflicting payload with same Idempotency-Key -> 409 Conflict.
	conflictReq := validReq
	conflictReq.Name = "different-name"
	status3, body3 := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs", conflictReq, map[string]string{
		"Idempotency-Key": "idem-api-1",
	})
	if status3 != http.StatusConflict {
		t.Fatalf("expected 409 Conflict, got %d: %s", status3, string(body3))
	}

	// 4. Cyclic DAG -> 400 Bad Request.
	cyclicReq := domain.CreateRunRequest{
		Name: "cycle",
		Tasks: []domain.TaskSpec{
			makeTaskSpec("a", 1, "b"),
			makeTaskSpec("b", 1, "a"),
		},
	}
	status4, body4 := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/runs", cyclicReq, nil)
	if status4 != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for cyclic DAG, got %d: %s", status4, string(body4))
	}

	// 5. Request body > 1 MiB -> 413 Request Entity Too Large.
	oversized := bytes.Repeat([]byte("a"), (1<<20)+128)
	reqBig, err := http.NewRequestWithContext(context.Background(), http.MethodPost, ts.URL+"/v1/runs", bytes.NewReader(oversized))
	if err != nil {
		t.Fatalf("build oversized req: %v", err)
	}
	respBig, err := http.DefaultClient.Do(reqBig)
	if err != nil {
		t.Fatalf("send oversized req: %v", err)
	}
	_ = respBig.Body.Close()
	if respBig.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Request Entity Too Large, got %d", respBig.StatusCode)
	}

	// 6. List runs with status filter and task_summary verification.
	listStatus, listBody := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/runs?status=pending&limit=10&offset=0", nil, nil)
	if listStatus != http.StatusOK {
		t.Fatalf("expected 200 listing runs, got %d: %s", listStatus, string(listBody))
	}
	var listPayload struct {
		Runs []domain.Run `json:"runs"`
	}
	if err := json.Unmarshal(listBody, &listPayload); err != nil {
		t.Fatalf("decode list runs: %v", err)
	}
	if len(listPayload.Runs) != 1 || listPayload.Runs[0].ID != created.ID {
		t.Fatalf("unexpected listed runs: %+v", listPayload.Runs)
	}
	if listPayload.Runs[0].TaskSummary == nil || listPayload.Runs[0].TaskSummary.Total != 4 || listPayload.Runs[0].TaskSummary.Ready != 1 || listPayload.Runs[0].TaskSummary.Pending != 3 {
		t.Fatalf("unexpected task summary: %+v", listPayload.Runs[0].TaskSummary)
	}

	// 7. Get run by ID, malformed UUID, missing UUID.
	getStatus, _ := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/runs/"+created.ID.String(), nil, nil)
	if getStatus != http.StatusOK {
		t.Fatalf("expected 200 on get run, got %d", getStatus)
	}
	badIDStatus, _ := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/runs/not-a-uuid", nil, nil)
	if badIDStatus != http.StatusBadRequest {
		t.Fatalf("expected 400 on bad UUID, got %d", badIDStatus)
	}
	missingStatus, _ := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/runs/"+uuid.NewString(), nil, nil)
	if missingStatus != http.StatusNotFound {
		t.Fatalf("expected 404 on missing UUID, got %d", missingStatus)
	}
}

func TestAPIReplayDeadLetter(t *testing.T) {
	s, _, ts := setupTestAPIServer(t)
	ctx := context.Background()

	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name: "replay-api-run",
		Tasks: []domain.TaskSpec{
			makeTaskSpec("root", 1),
			makeTaskSpec("child", 1, "root"),
		},
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// Pending/ready task cannot be replayed -> 409 Conflict.
	conflictStatus, _ := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/tasks/"+run.Tasks[0].ID.String()+"/replay", nil, nil)
	if conflictStatus != http.StatusConflict {
		t.Fatalf("expected 409 for ready task replay, got %d", conflictStatus)
	}

	claimed, err := s.ClaimNextTask(ctx, "worker-replay", 10*time.Second, dockerOnlyRuntimes)
	if err != nil || claimed == nil {
		t.Fatalf("ClaimNextTask: task=%v err=%v", claimed, err)
	}
	if err := s.MarkTaskOutputTruncated(ctx, claimed.ID, "worker-replay", claimed.LeaseEpoch); err != nil {
		t.Fatalf("MarkTaskOutputTruncated: %v", err)
	}
	failCode := int32(2)
	if err := s.CompleteTaskFailed(ctx, claimed.ID, "worker-replay", claimed.LeaseEpoch, &failCode, "boom"); err != nil {
		t.Fatalf("CompleteTaskFailed: %v", err)
	}

	// Replay dead_letter root -> 200 OK.
	replayStatus, replayBody := doJSONRequest(t, http.MethodPost, ts.URL+"/v1/tasks/"+claimed.ID.String()+"/replay", nil, nil)
	if replayStatus != http.StatusOK {
		t.Fatalf("expected 200 on DLQ replay, got %d: %s", replayStatus, string(replayBody))
	}

	var replayedTask domain.Task
	if err := json.Unmarshal(replayBody, &replayedTask); err != nil {
		t.Fatalf("decode replayed task: %v", err)
	}
	if replayedTask.State != domain.TaskStatusReady {
		t.Fatalf("expected replayed state ready, got %s", replayedTask.State)
	}
	if replayedTask.LeaseEpoch <= claimed.LeaseEpoch {
		t.Fatalf("expected incremented lease_epoch > %d, got %d", claimed.LeaseEpoch, replayedTask.LeaseEpoch)
	}
	if replayedTask.MaxAttempts != 2 {
		t.Fatalf("expected bumped max_attempts=2, got %d", replayedTask.MaxAttempts)
	}
	if replayedTask.OutputTruncated {
		t.Fatalf("expected output_truncated=false after replay")
	}

	updatedRun, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if updatedRun.Status != domain.RunStatusRunning {
		t.Fatalf("expected run status running after replay, got %s", updatedRun.Status)
	}
}

type sseFrame struct {
	id    string
	event string
	data  string
}

func readSSEFrame(r *bufio.Reader) (sseFrame, error) {
	var frame sseFrame
	var dataLines []string

	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return sseFrame{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if frame.event != "" || frame.id != "" || len(dataLines) > 0 {
				frame.data = strings.Join(dataLines, "\n")
				return frame, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			// Skip keepalive comment frames and continue reading next event frame.
			continue
		}
		if val, ok := strings.CutPrefix(line, "id:"); ok {
			frame.id = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "event:"); ok {
			frame.event = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(val))
		}
	}
}

func TestAPISSELogStreamingAndReconnect(t *testing.T) {
	s, _, ts := setupTestAPIServer(t)
	ctx := context.Background()

	run, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name:  "sse-stream-run",
		Tasks: []domain.TaskSpec{makeTaskSpec("streamer", 1)},
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	claimed, err := s.ClaimNextTask(ctx, "worker-sse", 15*time.Second, dockerOnlyRuntimes)
	if err != nil || claimed == nil {
		t.Fatalf("ClaimNextTask: %v", err)
	}
	if run.ID != claimed.RunID {
		t.Fatalf("run mismatch")
	}

	id1, err := s.AppendLogChunk(ctx, claimed.ID, "worker-sse", claimed.LeaseEpoch, claimed.Attempt, domain.LogStreamStdout, "line-1\n")
	if err != nil {
		t.Fatalf("AppendLogChunk 1: %v", err)
	}

	// Open initial SSE stream and read the first event, then disconnect.
	streamCtx1, cancel1 := context.WithCancel(context.Background())
	req1, err := http.NewRequestWithContext(streamCtx1, http.MethodGet, ts.URL+"/v1/tasks/"+claimed.ID.String()+"/logs/stream", nil)
	if err != nil {
		t.Fatalf("new SSE req1: %v", err)
	}
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("do SSE req1: %v", err)
	}
	if resp1.StatusCode != http.StatusOK {
		_ = resp1.Body.Close()
		t.Fatalf("expected 200 for SSE stream, got %d", resp1.StatusCode)
	}
	if ct := resp1.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		_ = resp1.Body.Close()
		t.Fatalf("expected text/event-stream, got %q", ct)
	}

	reader1 := bufio.NewReader(resp1.Body)
	frame1, err := readSSEFrame(reader1)
	if err != nil {
		cancel1()
		_ = resp1.Body.Close()
		t.Fatalf("read first SSE frame: %v", err)
	}
	if frame1.event != "log" || frame1.id != strconv.FormatInt(id1, 10) {
		cancel1()
		_ = resp1.Body.Close()
		t.Fatalf("unexpected first frame: %+v", frame1)
	}
	cancel1()
	_ = resp1.Body.Close()

	// Append line 2 while client is disconnected.
	id2, err := s.AppendLogChunk(ctx, claimed.ID, "worker-sse", claimed.LeaseEpoch, claimed.Attempt, domain.LogStreamStderr, "line-2\n")
	if err != nil {
		t.Fatalf("AppendLogChunk 2: %v", err)
	}

	// Reconnect using Last-Event-ID = id1; should NOT receive id1 again, MUST receive id2, then id3 + done.
	streamCtx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	req2, err := http.NewRequestWithContext(streamCtx2, http.MethodGet, ts.URL+"/v1/tasks/"+claimed.ID.String()+"/logs/stream", nil)
	if err != nil {
		t.Fatalf("new SSE req2: %v", err)
	}
	req2.Header.Set("Last-Event-ID", strconv.FormatInt(id1, 10))
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("do SSE req2: %v", err)
	}
	defer func() {
		_ = resp2.Body.Close()
	}()

	reader2 := bufio.NewReader(resp2.Body)
	frame2, err := readSSEFrame(reader2)
	if err != nil {
		t.Fatalf("read resumed SSE frame: %v", err)
	}
	if frame2.event != "log" || frame2.id != strconv.FormatInt(id2, 10) {
		t.Fatalf("expected resumed frame id=%d without duplicates, got %+v", id2, frame2)
	}

	// Concurrently append chunk 3 and mark task succeeded.
	var id3 int64
	doneErrCh := make(chan error, 1)
	go func() {
		time.Sleep(80 * time.Millisecond)
		var appendErr error
		id3, appendErr = s.AppendLogChunk(ctx, claimed.ID, "worker-sse", claimed.LeaseEpoch, claimed.Attempt, domain.LogStreamStdout, "line-3\n")
		if appendErr != nil {
			doneErrCh <- appendErr
			return
		}
		doneErrCh <- s.CompleteTaskSucceeded(ctx, claimed.ID, "worker-sse", claimed.LeaseEpoch, 0, nil)
	}()

	frame3, err := readSSEFrame(reader2)
	if err != nil {
		t.Fatalf("read live SSE frame 3: %v", err)
	}
	if err := <-doneErrCh; err != nil {
		t.Fatalf("async append+complete failed: %v", err)
	}
	if frame3.event != "log" || frame3.id != strconv.FormatInt(id3, 10) {
		t.Fatalf("expected frame 3 id=%d, got %+v", id3, frame3)
	}

	doneFrame, err := readSSEFrame(reader2)
	if err != nil {
		t.Fatalf("read SSE done frame: %v", err)
	}
	if doneFrame.event != "done" || !strings.Contains(doneFrame.data, `"succeeded"`) {
		t.Fatalf("expected done frame with succeeded state, got %+v", doneFrame)
	}

	// Verify cursor REST endpoint also works cleanly.
	logsStatus, logsBody := doJSONRequest(t, http.MethodGet, fmt.Sprintf("%s/v1/tasks/%s/logs?after_id=%d&limit=10", ts.URL, claimed.ID, id1), nil, nil)
	if logsStatus != http.StatusOK {
		t.Fatalf("expected 200 on list logs, got %d", logsStatus)
	}
	var logsPayload struct {
		Logs []domain.TaskLog `json:"logs"`
	}
	if err := json.Unmarshal(logsBody, &logsPayload); err != nil {
		t.Fatalf("decode logs response: %v", err)
	}
	if len(logsPayload.Logs) != 2 || logsPayload.Logs[0].ID != id2 || logsPayload.Logs[1].ID != id3 {
		t.Fatalf("unexpected cursor logs: %+v", logsPayload.Logs)
	}
}

func TestAPIOpsAndReaperLoop(t *testing.T) {
	s, reaper, ts := setupTestAPIServer(t)
	ctx := context.Background()

	// Healthcheck -> 200.
	hzStatus, _ := doJSONRequest(t, http.MethodGet, ts.URL+"/healthz", nil, nil)
	if hzStatus != http.StatusOK {
		t.Fatalf("expected 200 for /healthz, got %d", hzStatus)
	}

	// Register active worker.
	if err := s.UpsertWorkerHeartbeat(ctx, domain.Worker{
		ID:          "api-test-worker",
		Hostname:    "test-host",
		Runtime:     domain.RuntimeModeDocker,
		Status:      domain.WorkerStatusActive,
		Concurrency: 4,
	}); err != nil {
		t.Fatalf("UpsertWorkerHeartbeat: %v", err)
	}

	wStatus, wBody := doJSONRequest(t, http.MethodGet, ts.URL+"/v1/workers", nil, nil)
	if wStatus != http.StatusOK {
		t.Fatalf("expected 200 for /v1/workers, got %d", wStatus)
	}
	if !strings.Contains(string(wBody), "api-test-worker") {
		t.Fatalf("expected worker in /v1/workers response, got %s", string(wBody))
	}

	// Create run and claim with tiny 20ms lease TTL so ReaperLoop reaps it.
	if _, err := s.CreateRun(ctx, domain.CreateRunRequest{
		Name:  "reaper-loop-run",
		Tasks: []domain.TaskSpec{makeTaskSpec("reap-me", 2)},
	}); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	claimed, err := s.ClaimNextTask(ctx, "crashed-worker", 20*time.Millisecond, dockerOnlyRuntimes)
	if err != nil || claimed == nil {
		t.Fatalf("ClaimNextTask: %v", err)
	}

	reaperCtx, reaperCancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reaper.Run(reaperCtx)
	}()
	t.Cleanup(func() {
		reaperCancel()
		wg.Wait()
	})

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if reaper.ReapedTotal() >= 1 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if reaper.ReapedTotal() < 1 {
		t.Fatalf("expected ReaperLoop to reap expired lease, got reaped=%d errors=%d", reaper.ReapedTotal(), reaper.ErrorsTotal())
	}

	mStatus, mBody := doJSONRequest(t, http.MethodGet, ts.URL+"/metrics", nil, nil)
	if mStatus != http.StatusOK {
		t.Fatalf("expected 200 for /metrics, got %d", mStatus)
	}
	var metrics domain.SystemMetrics
	if err := json.Unmarshal(mBody, &metrics); err != nil {
		t.Fatalf("decode /metrics: %v", err)
	}
	if metrics.ActiveWorkers < 1 || metrics.ReapedLeasesTotal < 1 {
		t.Fatalf("unexpected /metrics values: %+v", metrics)
	}
}
