package api

import (
	"context"
	"net/http"
	"time"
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

	if s.reaper != nil {
		metrics.ReapedLeasesTotal = s.reaper.ReapedTotal()
		metrics.ReaperErrorsTotal = s.reaper.ErrorsTotal()
	}

	writeJSON(w, http.StatusOK, metrics)
}
