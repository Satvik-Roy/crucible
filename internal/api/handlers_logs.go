package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Satvik-Roy/crucible/internal/domain"

	"github.com/google/uuid"
)

const sseLogBatchSize = 500

func (s *Server) handleListTaskLogs(w http.ResponseWriter, r *http.Request) {
	taskID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "invalid task UUID")
		return
	}

	q := r.URL.Query()
	var afterID int64
	if rawAfter := strings.TrimSpace(q.Get("after_id")); rawAfter != "" {
		n, parseErr := strconv.ParseInt(rawAfter, 10, 64)
		if parseErr != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "invalid_after_id", "after_id must be a non-negative integer")
			return
		}
		afterID = n
	}

	limit := 100
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, parseErr := strconv.Atoi(rawLimit)
		if parseErr != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "invalid_limit", "limit must be a positive integer")
			return
		}
		limit = n
	}

	if _, err := s.store.GetTask(r.Context(), taskID); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "task not found")
			return
		}
		s.logger.Error("get task before listing logs failed", "task_id", taskID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to verify task")
		return
	}

	logs, err := s.store.ListTaskLogs(r.Context(), taskID, afterID, limit)
	if err != nil {
		s.logger.Error("list task logs failed", "task_id", taskID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to query task logs")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"logs": logs})
}

func (s *Server) handleStreamTaskLogs(w http.ResponseWriter, r *http.Request) {
	taskID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "invalid task UUID")
		return
	}

	afterID, ok := parseStreamAfterID(r)
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_after_id", "Last-Event-ID / after_id must be a non-negative integer")
		return
	}

	if _, err := s.store.GetTask(r.Context(), taskID); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "task not found")
			return
		}
		s.logger.Error("get task for log stream failed", "task_id", taskID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to verify task")
		return
	}

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	if err := flushSSE(rc, w); err != nil {
		return
	}

	pollInterval := s.cfg.SSEPollInterval
	if pollInterval < 10*time.Millisecond {
		pollInterval = 250 * time.Millisecond
	}
	hbInterval := s.cfg.SSEHeartbeatInterval
	if hbInterval < 1*time.Second {
		hbInterval = 10 * time.Second
	}

	pollTicker := time.NewTicker(pollInterval)
	defer pollTicker.Stop()
	hbTicker := time.NewTicker(hbInterval)
	defer hbTicker.Stop()

	ctx := r.Context()
	for {
		var drainErr error
		afterID, drainErr = s.drainAndEmitLogs(ctx, rc, w, taskID, afterID)
		if drainErr != nil {
			return
		}

		task, err := s.store.GetTask(ctx, taskID)
		if err != nil {
			return
		}

		if isTerminalTaskState(task.State) {
			// Perform a final drain after observing terminal state so no trailing log rows are missed.
			_, drainErr = s.drainAndEmitLogs(ctx, rc, w, taskID, afterID)
			if drainErr != nil {
				return
			}
			_ = writeSSEDone(rc, w, taskID, task.State)
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-hbTicker.C:
			if err := writeSSEComment(rc, w, "keepalive"); err != nil {
				return
			}
		case <-pollTicker.C:
		}
	}
}

func parseStreamAfterID(r *http.Request) (int64, bool) {
	if lastID := strings.TrimSpace(r.Header.Get("Last-Event-ID")); lastID != "" {
		n, err := strconv.ParseInt(lastID, 10, 64)
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	}
	if rawAfter := strings.TrimSpace(r.URL.Query().Get("after_id")); rawAfter != "" {
		n, err := strconv.ParseInt(rawAfter, 10, 64)
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	}
	return 0, true
}

func (s *Server) drainAndEmitLogs(
	ctx context.Context,
	rc *http.ResponseController,
	w http.ResponseWriter,
	taskID uuid.UUID,
	afterID int64,
) (int64, error) {
	for {
		if ctx.Err() != nil {
			return afterID, ctx.Err()
		}
		logs, err := s.store.ListTaskLogs(ctx, taskID, afterID, sseLogBatchSize)
		if err != nil {
			return afterID, err
		}
		for _, entry := range logs {
			if err := writeSSELogEvent(rc, w, entry); err != nil {
				return afterID, err
			}
			afterID = entry.ID
		}
		if len(logs) < sseLogBatchSize {
			return afterID, nil
		}
	}
}

func writeSSELogEvent(rc *http.ResponseController, w http.ResponseWriter, entry domain.TaskLog) error {
	payload, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "id: %d\nevent: log\ndata: %s\n\n", entry.ID, payload); err != nil {
		return err
	}
	return flushSSE(rc, w)
}

func writeSSEDone(rc *http.ResponseController, w http.ResponseWriter, taskID uuid.UUID, state string) error {
	payload, err := json.Marshal(struct {
		TaskID uuid.UUID `json:"task_id"`
		State  string    `json:"state"`
	}{
		TaskID: taskID,
		State:  state,
	})
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: done\ndata: %s\n\n", payload); err != nil {
		return err
	}
	return flushSSE(rc, w)
}

func writeSSEComment(rc *http.ResponseController, w http.ResponseWriter, comment string) error {
	if _, err := fmt.Fprintf(w, ": %s\n\n", comment); err != nil {
		return err
	}
	return flushSSE(rc, w)
}

func flushSSE(rc *http.ResponseController, w http.ResponseWriter) error {
	if err := rc.Flush(); err == nil {
		return nil
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
		return nil
	}
	return fmt.Errorf("response writer does not support flushing")
}

func isTerminalTaskState(state string) bool {
	switch state {
	case domain.TaskStatusSucceeded, domain.TaskStatusFailed, domain.TaskStatusDeadLetter, domain.TaskStateCancelled:
		return true
	default:
		return false
	}
}
