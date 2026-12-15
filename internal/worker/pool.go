// Package worker implements the Crucible worker fleet pool, LISTEN/NOTIFY dispatcher,
// fenced per-task lease heartbeating, and graceful shutdown draining.
package worker

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/sandbox"
	"github.com/Satvik-Roy/crucible/internal/store"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Pool manages a concurrent fleet of sandbox task execution slots backed by Postgres LISTEN/NOTIFY.
type Pool struct {
	cfg             config.WorkerConfig
	store           *store.Store
	runtimes        map[domain.Runtime]sandbox.Runtime
	allowedRuntimes []domain.Runtime
	logger          *slog.Logger
	hostname        string

	activeMu        sync.Mutex
	activeTasks     map[uuid.UUID]map[uuid.UUID]context.CancelFunc
	recentCancelled map[uuid.UUID]time.Time

	// OnChaosCrash is invoked when ENABLE_CHAOS_API=true and crucible_chaos targets this WorkerID.
	// Left nil by default in unit/integration contexts unless explicitly wired (e.g. os.Exit(137) in cmd/worker).
	OnChaosCrash func()
}

// NewPool constructs a validated worker Pool for the configured runtimes.
func NewPool(
	cfg config.WorkerConfig,
	st *store.Store,
	runtimes map[domain.Runtime]sandbox.Runtime,
	logger *slog.Logger,
) (*Pool, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid worker config: %w", err)
	}
	if st == nil {
		return nil, fmt.Errorf("store is required")
	}
	allowed := cfg.AllowedRuntimes()
	for _, rt := range allowed {
		if _, ok := runtimes[rt]; !ok {
			return nil, fmt.Errorf("runtime %q enabled by config but not provided", rt)
		}
	}
	if logger == nil {
		logger = slog.Default()
	}
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "unknown"
	}

	return &Pool{
		cfg:             cfg,
		store:           st,
		runtimes:        runtimes,
		allowedRuntimes: allowed,
		logger:          logger,
		hostname:        hostname,
		activeTasks:     make(map[uuid.UUID]map[uuid.UUID]context.CancelFunc),
		recentCancelled: make(map[uuid.UUID]time.Time),
	}, nil
}

// Run registers the worker, starts the LISTEN/NOTIFY loop, registry heartbeat, and worker slots,
// and blocks until ctx is canceled and all active tasks drain or reach ShutdownGrace.
func (p *Pool) Run(ctx context.Context) error {
	if err := p.upsertHeartbeat(ctx, domain.WorkerStatusActive); err != nil {
		return fmt.Errorf("register worker %s: %w", p.cfg.WorkerID, err)
	}

	wakeCh := make(chan struct{}, p.cfg.WorkerConcurrency)
	triggerWake := func() {
		for i := 0; i < p.cfg.WorkerConcurrency; i++ {
			select {
			case wakeCh <- struct{}{}:
			default:
				return
			}
		}
	}

	drainCtx, drainCancel := context.WithCancel(context.Background())
	defer drainCancel()

	var slotsWG sync.WaitGroup
	var auxWG sync.WaitGroup

	allSlotsDone := make(chan struct{})
	auxWG.Add(1)
	go func() {
		defer auxWG.Done()
		select {
		case <-allSlotsDone:
			return
		case <-ctx.Done():
		}

		timer := time.NewTimer(p.cfg.ShutdownGrace)
		defer timer.Stop()
		select {
		case <-allSlotsDone:
		case <-timer.C:
			p.logger.Warn("shutdown grace elapsed; canceling active tasks", "worker_id", p.cfg.WorkerID)
			drainCancel()
		}
	}()

	auxWG.Add(1)
	go func() {
		defer auxWG.Done()
		p.listenLoop(ctx, triggerWake)
	}()

	auxWG.Add(1)
	go func() {
		defer auxWG.Done()
		p.registryHeartbeatLoop(ctx)
	}()

	for slot := 0; slot < p.cfg.WorkerConcurrency; slot++ {
		slotsWG.Add(1)
		go func(slotID int) {
			defer slotsWG.Done()
			p.workerLoop(ctx, drainCtx, slotID, wakeCh)
		}(slot)
	}

	slotsWG.Wait()
	close(allSlotsDone)
	drainCancel()
	auxWG.Wait()

	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cleanupCancel()
	p.cleanupAllOrphans(cleanupCtx)

	if err := p.upsertHeartbeat(cleanupCtx, domain.WorkerStatusOffline); err != nil {
		p.logger.Warn("failed to mark worker offline on shutdown", "worker_id", p.cfg.WorkerID, "error", err)
	}
	return nil
}

func (p *Pool) workerLoop(ctx, drainCtx context.Context, slotID int, wakeCh <-chan struct{}) {
	pollTicker := time.NewTicker(p.cfg.PollInterval)
	defer pollTicker.Stop()

	errAttempt := 0
	for {
		if ctx.Err() != nil {
			return
		}

		task, err := p.store.ClaimNextTask(ctx, p.cfg.WorkerID, p.cfg.LeaseTTL, p.allowedRuntimes)
		if err == nil {
			errAttempt = 0
			p.executeTask(drainCtx, slotID, task)
			continue
		}

		if errors.Is(err, domain.ErrNotFound) {
			errAttempt = 0
			select {
			case <-ctx.Done():
				return
			case <-wakeCh:
			case <-pollTicker.C:
			}
			continue
		}

		if ctx.Err() != nil {
			return
		}

		errAttempt++
		backoff := backoffWithJitter(errAttempt, 100*time.Millisecond, p.cfg.PollInterval)
		p.logger.Warn("claim next task failed", "slot", slotID, "error", err, "backoff", backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (p *Pool) executeTask(drainCtx context.Context, slotID int, task *domain.Task) {
	execCtx, rawCancel := context.WithCancel(drainCtx)
	defer rawCancel()

	var leaseLost atomic.Bool
	var runCancelled atomic.Bool

	cancelExecution := func() {
		runCancelled.Store(true)
		rawCancel()
	}

	if !p.registerActiveTask(task.RunID, task.ID, cancelExecution) {
		p.logger.Info("skipping task for recently cancelled run",
			"run_id", task.RunID, "task_id", task.ID, "lease_epoch", task.LeaseEpoch)
		return
	}
	defer p.unregisterActiveTask(task.RunID, task.ID)

	// Reconcile the tiny window between ClaimNextTask commit and registerActiveTask:
	// if CancelRun committed before activeTasks registration, abort before preparing inputs or spawning containers.
	checkCtx, checkCancel := context.WithTimeout(execCtx, 3*time.Second)
	leaseActive, checkErr := p.store.IsTaskLeaseActive(checkCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch)
	checkCancel()
	if checkErr == nil && !leaseActive {
		p.logger.Info("task lease no longer active or run cancelled before start; aborting",
			"run_id", task.RunID, "task_id", task.ID, "lease_epoch", task.LeaseEpoch)
		return
	}

	rt, ok := p.runtimes[task.Runtime]
	if !ok {
		termCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		exitCode := int32(1)
		_ = p.store.CompleteTaskFailed(termCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch, &exitCode,
			fmt.Sprintf("unsupported runtime %q", task.Runtime))
		return
	}

	extraEnv, provLog, prepErr := p.prepareTaskArtifactInputs(execCtx, task)
	if prepErr != nil {
		if runCancelled.Load() || leaseLost.Load() {
			p.logger.Info("execution preempted during input preparation; skipping failed state write",
				"run_id", task.RunID, "task_id", task.ID)
			return
		}
		termCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = p.store.AppendLogChunk(termCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch, task.Attempt,
			domain.LogStreamSystem, fmt.Sprintf("[crucible] input preparation failed: %v\n", prepErr))
		exitCode := int32(1)
		if err := p.store.CompleteTaskFailed(termCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch, &exitCode, prepErr.Error()); err != nil && !errors.Is(err, domain.ErrLeaseLost) {
			p.logger.Error("complete task failed on input prep error", "task_id", task.ID, "error", err)
		}
		return
	}

	if provLog != "" {
		logCtx, logCancel := context.WithTimeout(execCtx, 5*time.Second)
		_, logErr := p.store.AppendLogChunk(logCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch, task.Attempt,
			domain.LogStreamSystem, provLog)
		logCancel()
		if errors.Is(logErr, domain.ErrLeaseLost) || runCancelled.Load() {
			p.logger.Warn("lease lost or run cancelled before sandbox start; aborting task",
				"task_id", task.ID, "lease_epoch", task.LeaseEpoch)
			return
		}
		if logErr != nil {
			p.logger.Warn("failed to append provenance system log", "task_id", task.ID, "error", logErr)
		}
	}

	sink := sandbox.NewBoundedLogSink(
		p.cfg.MaxLogBytesPerAttempt,
		p.cfg.LogFlushInterval,
		p.cfg.LogFlushBatchBytes,
		func(flushCtx context.Context, stream, chunk string) error {
			_, err := p.store.AppendLogChunk(flushCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch, task.Attempt, stream, chunk)
			return err
		},
		sandbox.WithOnLeaseLost(func() {
			leaseLost.Store(true)
			rawCancel()
		}),
	)

	hbCtx, hbCancel := context.WithCancel(context.Background())
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		p.taskHeartbeatLoop(hbCtx, task, &leaseLost, rawCancel)
	}()

	res, execErr := rt.Execute(
		execCtx,
		*task,
		extraEnv,
		sink,
		sandbox.WithOnContainerStarted(func() {
			startedCtx, startedCancel := context.WithTimeout(execCtx, 3*time.Second)
			err := p.store.MarkTaskContainerStarted(startedCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch)
			startedCancel()
			if errors.Is(err, domain.ErrLeaseLost) {
				leaseLost.Store(true)
				rawCancel()
			} else if err != nil && execCtx.Err() == nil {
				p.logger.Warn("mark task container started failed",
					"task_id", task.ID, "lease_epoch", task.LeaseEpoch, "error", err)
			}
		}),
	)

	hbCancel()
	hbWG.Wait()

	flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if closeErr := sink.Close(flushCtx); closeErr != nil {
		if errors.Is(closeErr, domain.ErrLeaseLost) {
			leaseLost.Store(true)
		} else {
			p.logger.Warn("log sink close error", "task_id", task.ID, "slot", slotID, "error", closeErr)
		}
	}
	flushCancel()

	if runCancelled.Load() {
		p.logger.Info("run cancelled during execution; skipping terminal state write",
			"run_id", task.RunID, "task_id", task.ID, "lease_epoch", task.LeaseEpoch)
		return
	}
	if leaseLost.Load() {
		p.logger.Warn("lease lost during execution; skipping terminal state write",
			"task_id", task.ID, "lease_epoch", task.LeaseEpoch)
		return
	}

	termCtx, termCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer termCancel()

	if res.OutputTruncated || sink.Truncated() {
		if err := p.store.MarkTaskOutputTruncated(termCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch); err != nil {
			if errors.Is(err, domain.ErrLeaseLost) {
				return
			}
			p.logger.Warn("mark task output truncated failed", "task_id", task.ID, "error", err)
		}
	}

	if execErr == nil && !res.TimedOut && !res.OOMKilled && !res.Canceled && res.ArtifactError == nil && res.ExitCode == 0 {
		if res.ExtractedArtifact != nil {
			artLog := fmt.Sprintf("[crucible] extracted artifact sha256=%s size_bytes=%d\n",
				res.ExtractedArtifact.SHA256Hex, res.ExtractedArtifact.SizeBytes)
			if _, logErr := p.store.AppendLogChunk(termCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch, task.Attempt,
				domain.LogStreamSystem, artLog); errors.Is(logErr, domain.ErrLeaseLost) {
				return
			}
		}
		if err := p.store.CompleteTaskSucceeded(termCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch, res.ExitCode, res.ExtractedArtifact); err != nil {
			if !errors.Is(err, domain.ErrLeaseLost) {
				p.logger.Error("complete task succeeded failed", "task_id", task.ID, "error", err)
			}
		}
		return
	}

	errMsg := res.ErrorMessage
	if errMsg == "" && res.ArtifactError != nil {
		errMsg = res.ArtifactError.Error()
	}
	if errMsg == "" && execErr != nil {
		errMsg = execErr.Error()
	}
	if errMsg == "" {
		errMsg = fmt.Sprintf("task exited with status %d", res.ExitCode)
	}
	exitCode := res.ExitCode
	if err := p.store.CompleteTaskFailed(termCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch, &exitCode, errMsg); err != nil {
		if !errors.Is(err, domain.ErrLeaseLost) {
			p.logger.Error("complete task failed error", "task_id", task.ID, "error", err)
		}
	}
}

func (p *Pool) prepareTaskArtifactInputs(ctx context.Context, task *domain.Task) (map[string]string, string, error) {
	prepCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	parents, err := p.store.GetParentArtifacts(prepCtx, task.ID)
	if err != nil {
		return nil, "", fmt.Errorf("load parent artifacts: %w", err)
	}

	inputsMap := make(map[string]json.RawMessage, len(parents))
	provenance := make([]domain.ConsumedArtifactMeta, 0, len(parents))
	provSummaries := make([]string, 0, len(parents))

	for _, art := range parents {
		inputsMap[art.TaskKey] = art.Payload
		provenance = append(provenance, domain.ConsumedArtifactMeta{
			ParentTaskID:  art.TaskID,
			ParentTaskKey: art.TaskKey,
			Attempt:       art.Attempt,
			LeaseEpoch:    art.LeaseEpoch,
			SHA256Hex:     art.SHA256Hex,
			SizeBytes:     art.SizeBytes,
		})
		provSummaries = append(provSummaries, fmt.Sprintf("%s (sha256:%s)", art.TaskKey, art.SHA256Hex[:12]))
	}

	inputsJSON, err := json.Marshal(inputsMap)
	if err != nil {
		return nil, "", fmt.Errorf("marshal CRUCIBLE_INPUTS_JSON: %w", err)
	}
	if len(inputsJSON) > domain.MaxChildInputsBytes {
		return nil, "", fmt.Errorf("%w: assembled inputs %d bytes exceed %d limit",
			domain.ErrInputsTooLarge, len(inputsJSON), domain.MaxChildInputsBytes)
	}

	provJSON, err := json.Marshal(provenance)
	if err != nil {
		return nil, "", fmt.Errorf("marshal CRUCIBLE_INPUT_PROVENANCE_JSON: %w", err)
	}

	extraEnv := map[string]string{
		"CRUCIBLE_INPUTS_JSON":           string(inputsJSON),
		"CRUCIBLE_INPUT_PROVENANCE_JSON": string(provJSON),
	}

	var provLog string
	if len(provSummaries) > 0 {
		provLog = fmt.Sprintf("[crucible] injected parent artifacts: %s\n", strings.Join(provSummaries, ", "))
	}
	return extraEnv, provLog, nil
}

func (p *Pool) taskHeartbeatLoop(ctx context.Context, task *domain.Task, leaseLost *atomic.Bool, execCancel context.CancelFunc) {
	ticker := time.NewTicker(p.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reqCtx, reqCancel := context.WithTimeout(ctx, 3*time.Second)
			_, err := p.store.RenewLease(reqCtx, task.ID, p.cfg.WorkerID, task.LeaseEpoch, p.cfg.LeaseTTL)
			reqCancel()
			if errors.Is(err, domain.ErrLeaseLost) {
				leaseLost.Store(true)
				execCancel()
				return
			}
			if err != nil && ctx.Err() == nil {
				p.logger.Warn("renew lease failed", "task_id", task.ID, "lease_epoch", task.LeaseEpoch, "error", err)
			}
		}
	}
}

func (p *Pool) listenLoop(ctx context.Context, triggerWake func()) {
	attempt := 0
	for {
		if ctx.Err() != nil {
			return
		}

		err := p.runListenConnection(ctx, triggerWake, &attempt)
		if ctx.Err() != nil {
			return
		}

		attempt++
		backoff := backoffWithJitter(attempt, 100*time.Millisecond, 5*time.Second)
		p.logger.Warn("LISTEN connection interrupted; reconnecting", "error", err, "backoff", backoff)
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (p *Pool) runListenConnection(ctx context.Context, triggerWake func(), attempt *int) error {
	connCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	conn, err := pgx.Connect(connCtx, p.cfg.DatabaseURL)
	cancel()
	if err != nil {
		return fmt.Errorf("connect listener: %w", err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = conn.Close(closeCtx)
		closeCancel()
	}()

	listenCtx, listenCancel := context.WithTimeout(ctx, 5*time.Second)
	_, err = conn.Exec(listenCtx, `LISTEN crucible_tasks`)
	if err == nil {
		_, err = conn.Exec(listenCtx, `LISTEN crucible_cancel`)
	}
	if err == nil && p.cfg.EnableChaosAPI {
		_, err = conn.Exec(listenCtx, `LISTEN crucible_chaos`)
	}
	listenCancel()
	if err != nil {
		return fmt.Errorf("execute LISTEN statements: %w", err)
	}

	*attempt = 0
	p.reconcileActiveCancelledRuns(ctx)
	triggerWake()

	for {
		notif, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		switch notif.Channel {
		case "crucible_cancel":
			runID, parseErr := uuid.Parse(strings.TrimSpace(notif.Payload))
			if parseErr != nil {
				p.logger.Warn("ignoring invalid crucible_cancel notification payload",
					"payload", notif.Payload, "error", parseErr)
				continue
			}
			p.cancelRunExecutions(runID)
		case "crucible_chaos":
			if !p.cfg.EnableChaosAPI {
				continue
			}
			targetWorker := strings.TrimSpace(notif.Payload)
			if targetWorker != p.cfg.WorkerID {
				continue
			}
			p.logger.Error("received chaos crash notification; invoking OnChaosCrash",
				"worker_id", p.cfg.WorkerID)
			if p.OnChaosCrash != nil {
				p.OnChaosCrash()
			}
		case "crucible_tasks":
			triggerWake()
		default:
			triggerWake()
		}
	}
}

func (p *Pool) registerActiveTask(runID, taskID uuid.UUID, cancelFn context.CancelFunc) bool {
	p.activeMu.Lock()
	defer p.activeMu.Unlock()

	if ts, ok := p.recentCancelled[runID]; ok {
		if time.Since(ts) < 2*time.Minute {
			return false
		}
		delete(p.recentCancelled, runID)
	}

	if p.activeTasks[runID] == nil {
		p.activeTasks[runID] = make(map[uuid.UUID]context.CancelFunc)
	}
	p.activeTasks[runID][taskID] = cancelFn
	return true
}

func (p *Pool) unregisterActiveTask(runID, taskID uuid.UUID) {
	p.activeMu.Lock()
	defer p.activeMu.Unlock()

	tasksForRun := p.activeTasks[runID]
	if tasksForRun == nil {
		return
	}
	delete(tasksForRun, taskID)
	if len(tasksForRun) == 0 {
		delete(p.activeTasks, runID)
	}
}

func (p *Pool) cancelRunExecutions(runID uuid.UUID) {
	p.activeMu.Lock()
	now := time.Now()
	p.recentCancelled[runID] = now
	if len(p.recentCancelled) > 128 {
		for id, ts := range p.recentCancelled {
			if now.Sub(ts) > 2*time.Minute {
				delete(p.recentCancelled, id)
			}
		}
	}

	tasksForRun := p.activeTasks[runID]
	cancels := make([]context.CancelFunc, 0, len(tasksForRun))
	for _, fn := range tasksForRun {
		cancels = append(cancels, fn)
	}
	p.activeMu.Unlock()

	for _, fn := range cancels {
		fn()
	}
}

func (p *Pool) reconcileActiveCancelledRuns(ctx context.Context) {
	p.activeMu.Lock()
	runIDs := make([]uuid.UUID, 0, len(p.activeTasks))
	for runID := range p.activeTasks {
		runIDs = append(runIDs, runID)
	}
	p.activeMu.Unlock()

	if len(runIDs) == 0 {
		return
	}

	checkCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for _, runID := range runIDs {
		run, err := p.store.GetRun(checkCtx, runID)
		if err == nil && run.Status == domain.RunStatusCancelled {
			p.cancelRunExecutions(runID)
		}
	}
}

func (p *Pool) registryHeartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hbCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := p.upsertHeartbeat(hbCtx, domain.WorkerStatusActive)
			cancel()
			if err != nil && ctx.Err() == nil {
				p.logger.Warn("worker registry heartbeat failed", "worker_id", p.cfg.WorkerID, "error", err)
			}
		}
	}
}

func (p *Pool) upsertHeartbeat(ctx context.Context, status string) error {
	return p.store.UpsertWorkerHeartbeat(ctx, domain.Worker{
		ID:          p.cfg.WorkerID,
		Hostname:    p.hostname,
		Runtime:     p.cfg.WorkerRuntimeMode,
		Status:      status,
		Concurrency: int32(p.cfg.WorkerConcurrency), // #nosec G115 -- bounded worker concurrency
	})
}

func (p *Pool) cleanupAllOrphans(ctx context.Context) {
	for _, rt := range p.runtimes {
		removed, err := rt.CleanupOrphans(ctx, p.cfg.WorkerID)
		if err != nil {
			p.logger.Warn("cleanup orphans error", "runtime", rt.Name(), "error", err)
		} else if removed > 0 {
			p.logger.Info("cleaned up orphan containers", "runtime", rt.Name(), "removed", removed)
		}
	}
}

func backoffWithJitter(attempt int, base, maxDelay time.Duration) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	shift := attempt - 1
	if shift > 20 {
		shift = 20
	}
	delay := base * time.Duration(1<<shift)
	if delay <= 0 || delay > maxDelay {
		delay = maxDelay
	}
	// Add +/- 25% uniform jitter using crypto/rand.
	halfRange := int64(delay / 4)
	if halfRange <= 0 {
		return delay
	}
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return delay
	}
	n := int64(binary.LittleEndian.Uint64(buf[:]) % uint64(2*halfRange+1)) // #nosec G115 -- modulo positive range
	return delay - time.Duration(halfRange) + time.Duration(n)
}
