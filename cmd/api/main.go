// Command api runs the Crucible HTTP/SSE control plane and background lease-expiry reaper.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Satvik-Roy/crucible/internal/api"
	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/store"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if err := run(logger); err != nil {
		logger.Error("api server exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	cfg, err := config.LoadAPIConfigFromEnv()
	if err != nil {
		return err
	}

	initCtx, initCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer initCancel()

	pool, err := pgxpool.New(initCtx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	st := store.New(pool, store.WithRetryBackoff(cfg.ReaperBaseBackoff, 30*time.Second))
	defer st.Close()

	if err := st.Ping(initCtx); err != nil {
		return err
	}
	if err := st.Migrate(initCtx); err != nil {
		return err
	}

	reaper := api.NewReaperLoop(st, cfg.ReaperInterval, cfg.ReaperBatchSize, logger)
	srv := api.NewServer(cfg, st, reaper, logger)
	httpSrv := srv.HTTPServer()

	sigCtx, sigCancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer sigCancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		reaper.Run(sigCtx)
	}()

	errCh := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("starting crucible api server",
			"addr", cfg.APIAddr,
			"reaper_interval", cfg.ReaperInterval.String(),
		)
		if serveErr := httpSrv.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
			return
		}
		errCh <- nil
	}()

	select {
	case serveErr := <-errCh:
		sigCancel()
		wg.Wait()
		return serveErr
	case <-sigCtx.Done():
		logger.Info("shutting down crucible api server")
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		shutdownErr := httpSrv.Shutdown(shutdownCtx)
		serveErr := <-errCh
		wg.Wait()
		if shutdownErr != nil {
			return shutdownErr
		}
		if serveErr != nil {
			return serveErr
		}
		logger.Info("crucible api server stopped cleanly")
		return nil
	}
}
