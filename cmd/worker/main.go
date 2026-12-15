// Command worker runs a Crucible sandboxed task execution worker node.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/domain"
	"github.com/Satvik-Roy/crucible/internal/sandbox"
	"github.com/Satvik-Roy/crucible/internal/store"
	"github.com/Satvik-Roy/crucible/internal/worker"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(logger); err != nil {
		logger.Error("worker exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.LoadWorkerConfigFromEnv()
	if err != nil {
		return err
	}

	initCtx, initCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer initCancel()

	pool, err := pgxpool.New(initCtx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	st := store.New(pool)
	defer st.Close()

	if err := st.Ping(initCtx); err != nil {
		return err
	}
	if err := st.Migrate(initCtx); err != nil {
		return err
	}

	runtimes := make(map[domain.Runtime]sandbox.Runtime)
	if cfg.WorkerRuntimeMode == domain.RuntimeModeDocker || cfg.WorkerRuntimeMode == domain.RuntimeModeBoth {
		dockerRT, err := sandbox.NewDockerRuntime(cfg.WorkerID, cfg.DockerAllowedImages)
		if err != nil {
			return err
		}
		defer func() {
			if closeErr := dockerRT.Close(); closeErr != nil {
				logger.Warn("close docker runtime error", "error", closeErr)
			}
		}()
		if removed, err := dockerRT.CleanupOrphans(initCtx, cfg.WorkerID); err != nil {
			logger.Warn("startup docker orphan cleanup failed", "error", err)
		} else if removed > 0 {
			logger.Info("cleaned up startup orphan containers", "count", removed)
		}
		runtimes[domain.RuntimeDocker] = dockerRT
	}

	if cfg.WorkerRuntimeMode == domain.RuntimeModeLocal || cfg.WorkerRuntimeMode == domain.RuntimeModeBoth {
		runtimes[domain.RuntimeLocal] = sandbox.NewLocalRuntime()
	}

	workerPool, err := worker.NewPool(cfg, st, runtimes, logger)
	if err != nil {
		return err
	}
	workerPool.OnChaosCrash = func() {
		os.Exit(137)
	}

	sigCtx, sigCancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer sigCancel()

	logger.Info("starting crucible worker",
		"worker_id", cfg.WorkerID,
		"runtime_mode", cfg.WorkerRuntimeMode,
		"concurrency", cfg.WorkerConcurrency,
		"enable_chaos_api", cfg.EnableChaosAPI,
	)

	if err := workerPool.Run(sigCtx); err != nil {
		return err
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	for _, rt := range runtimes {
		if _, err := rt.CleanupOrphans(shutdownCtx, cfg.WorkerID); err != nil {
			logger.Warn("shutdown orphan cleanup failed", "runtime", rt.Name(), "error", err)
		}
	}

	logger.Info("crucible worker stopped cleanly", "worker_id", cfg.WorkerID)
	return nil
}
