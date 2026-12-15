package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/Satvik-Roy/crucible/internal/domain"

	"github.com/google/uuid"
)

func (s *Server) handleCreateRun(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	defer func() {
		_ = r.Body.Close()
	}()

	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB limit")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_body", "failed to read request body")
		return
	}
	if len(bytes.TrimSpace(bodyBytes)) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must not be empty")
		return
	}

	var req domain.CreateRunRequest
	if err := json.Unmarshal(bodyBytes, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", "malformed JSON request body")
		return
	}

	if hdrKey := strings.TrimSpace(r.Header.Get("Idempotency-Key")); hdrKey != "" {
		bodyKey := strings.TrimSpace(req.IdempotencyKey)
		if bodyKey != "" && bodyKey != hdrKey {
			writeError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key header conflicts with request body idempotency_key")
			return
		}
		req.IdempotencyKey = hdrKey
	}

	run, created, err := s.store.CreateRunWithStatus(r.Context(), req)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrInvalidDAG):
			writeError(w, http.StatusBadRequest, "invalid_dag", err.Error())
		case errors.Is(err, domain.ErrConflict):
			writeError(w, http.StatusConflict, "conflict", err.Error())
		default:
			s.logger.Error("create run failed", "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to create run")
		}
		return
	}

	if created {
		writeJSON(w, http.StatusCreated, run)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	status := strings.TrimSpace(q.Get("status"))
	if status != "" {
		switch status {
		case domain.RunStatusPending, domain.RunStatusRunning, domain.RunStatusSucceeded,
			domain.RunStatusFailed, domain.RunStatusCancelled:
		default:
			writeError(w, http.StatusBadRequest, "invalid_status", "unsupported run status filter")
			return
		}
	}

	limit := 50
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "invalid_limit", "limit must be a positive integer")
			return
		}
		limit = n
	}

	offset := 0
	if rawOffset := strings.TrimSpace(q.Get("offset")); rawOffset != "" {
		n, err := strconv.Atoi(rawOffset)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "invalid_offset", "offset must be a non-negative integer")
			return
		}
		offset = n
	}

	runs, err := s.store.ListRunsFiltered(r.Context(), status, limit, offset)
	if err != nil {
		s.logger.Error("list runs failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to list runs")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	runID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "invalid run UUID")
		return
	}

	run, err := s.store.GetRun(r.Context(), runID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "run not found")
			return
		}
		s.logger.Error("get run failed", "run_id", runID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to fetch run")
		return
	}

	writeJSON(w, http.StatusOK, run)
}

func (s *Server) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	runID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "invalid run UUID")
		return
	}

	res, err := s.store.CancelRun(r.Context(), runID)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrNotFound):
			writeError(w, http.StatusNotFound, "not_found", "run not found")
		case errors.Is(err, domain.ErrInvalidTransition):
			writeError(w, http.StatusConflict, "invalid_transition", err.Error())
		default:
			s.logger.Error("cancel run failed", "run_id", runID, "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to cancel run")
		}
		return
	}

	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleReplayTask(w http.ResponseWriter, r *http.Request) {
	taskID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "invalid task UUID")
		return
	}

	task, err := s.store.ReplayDeadLetterTask(r.Context(), taskID)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrNotFound):
			writeError(w, http.StatusNotFound, "not_found", "task not found")
		case errors.Is(err, domain.ErrInvalidTransition):
			writeError(w, http.StatusConflict, "invalid_transition", err.Error())
		default:
			s.logger.Error("replay dead-letter task failed", "task_id", taskID, "error", err)
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to replay dead-letter task")
		}
		return
	}

	writeJSON(w, http.StatusOK, task)
}

func (s *Server) handleGetTaskArtifact(w http.ResponseWriter, r *http.Request) {
	taskID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "invalid task UUID")
		return
	}

	detail, err := s.store.GetTaskArtifactDetail(r.Context(), taskID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "artifact not found")
			return
		}
		s.logger.Error("get task artifact failed", "task_id", taskID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to fetch task artifact")
		return
	}

	writeJSON(w, http.StatusOK, detail)
}
