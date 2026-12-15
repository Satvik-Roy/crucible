package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/Satvik-Roy/crucible/internal/domain"
)

const activeWorkerStaleWindow = 30 * time.Second

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if err := s.store.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "db_unavailable", err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.store.ListActiveWorkers(r.Context(), activeWorkerStaleWindow)
	if err != nil {
		s.logger.Error("list active workers failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to list active workers")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"workers": workers})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	metrics, err := s.store.GetSystemMetrics(r.Context())
	if err != nil {
		s.logger.Error("get system metrics failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to compute metrics")
		return
	}

	metrics.ChaosEnabled = s.cfg.EnableChaosAPI
	if s.reaper != nil {
		metrics.ReapedLeasesTotal = s.reaper.ReapedTotal()
		metrics.ReaperErrorsTotal = s.reaper.ErrorsTotal()
	}

	writeJSON(w, http.StatusOK, metrics)
}

func (s *Server) handleChaosCrashWorker(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.EnableChaosAPI {
		writeError(w, http.StatusForbidden, "chaos_disabled", "chaos API is disabled (ENABLE_CHAOS_API=false)")
		return
	}

	workerID := strings.TrimSpace(r.PathValue("id"))
	if workerID == "" {
		writeError(w, http.StatusBadRequest, "invalid_worker_id", "worker ID is required")
		return
	}

	if err := s.store.TriggerWorkerChaosCrash(r.Context(), workerID); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "active worker not found")
			return
		}
		s.logger.Error("trigger worker chaos crash failed", "worker_id", workerID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to trigger worker chaos crash")
		return
	}

	s.logger.Warn("chaos crash triggered for worker", "worker_id", workerID)
	writeJSON(w, http.StatusAccepted, map[string]any{
		"status":    "crash_triggered",
		"worker_id": workerID,
	})
}
