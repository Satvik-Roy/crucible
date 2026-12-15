// Package api implements the Crucible HTTP/SSE control plane and background lease reaper.
package api

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/Satvik-Roy/crucible/internal/store"
)

// ReaperLoop periodically reaps expired task leases in the background.
type ReaperLoop struct {
	store       *store.Store
	interval    time.Duration
	batchSize   int
	logger      *slog.Logger
	reapedTotal atomic.Int64
	errorsTotal atomic.Int64
}

// NewReaperLoop constructs a background lease-expiry reaper.
func NewReaperLoop(st *store.Store, interval time.Duration, batchSize int, logger *slog.Logger) *ReaperLoop {
	if logger == nil {
		logger = slog.Default()
	}
	if interval < 10*time.Millisecond {
		interval = 2 * time.Second
	}
	if batchSize < 1 {
		batchSize = 50
	}
	return &ReaperLoop{
		store:     st,
		interval:  interval,
		batchSize: batchSize,
		logger:    logger,
	}
}

// Run executes periodic lease-reaping sweeps until ctx is canceled.
func (r *ReaperLoop) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.reapOnce(ctx)
		}
	}
}

func (r *ReaperLoop) reapOnce(ctx context.Context) {
	reapCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	count, err := r.store.ReapExpiredLeases(reapCtx, r.batchSize)
	if err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return
		}
		r.errorsTotal.Add(1)
		r.logger.Warn("lease reaper sweep failed", "error", err)
		return
	}
	if count > 0 {
		r.reapedTotal.Add(int64(count))
		r.logger.Info("reaped expired task leases", "count", count)
	}
}

// ReapedTotal returns the total number of expired leases reaped since startup.
func (r *ReaperLoop) ReapedTotal() int64 {
	return r.reapedTotal.Load()
}

// ErrorsTotal returns the total number of failed reaper sweeps since startup.
func (r *ReaperLoop) ErrorsTotal() int64 {
	return r.errorsTotal.Load()
}
