package api

import (
	"encoding/json"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/Satvik-Roy/crucible/internal/config"
	"github.com/Satvik-Roy/crucible/internal/store"
	"github.com/Satvik-Roy/crucible/web"
)

const maxRequestBodyBytes int64 = 1 << 20 // 1 MiB

// Server provides the Crucible HTTP/SSE control plane and embedded web UI.
type Server struct {
	cfg      config.APIConfig
	store    *store.Store
	reaper   *ReaperLoop
	logger   *slog.Logger
	mux      *http.ServeMux
	staticFS fs.FS
}

type apiErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type apiErrorEnvelope struct {
	Error apiErrorBody `json:"error"`
}

// NewServer constructs an HTTP/SSE API server with all routes and static UI assets wired.
func NewServer(cfg config.APIConfig, st *store.Store, reaper *ReaperLoop, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}

	var staticFS fs.FS = web.Assets
	if cfg.StaticDir != "" {
		staticFS = os.DirFS(cfg.StaticDir)
	}

	s := &Server{
		cfg:      cfg,
		store:    st,
		reaper:   reaper,
		logger:   logger,
		mux:      http.NewServeMux(),
		staticFS: staticFS,
	}
	s.registerRoutes()
	return s
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("POST /v1/runs", s.handleCreateRun)
	s.mux.HandleFunc("GET /v1/runs", s.handleListRuns)
	s.mux.HandleFunc("GET /v1/runs/{id}", s.handleGetRun)
	s.mux.HandleFunc("POST /v1/runs/{id}/cancel", s.handleCancelRun)
	s.mux.HandleFunc("POST /v1/tasks/{id}/replay", s.handleReplayTask)
	s.mux.HandleFunc("GET /v1/tasks/{id}/artifact", s.handleGetTaskArtifact)
	s.mux.HandleFunc("GET /v1/tasks/{id}/logs", s.handleListTaskLogs)
	s.mux.HandleFunc("GET /v1/tasks/{id}/logs/stream", s.handleStreamTaskLogs)
	s.mux.HandleFunc("GET /v1/workers", s.handleListWorkers)
	s.mux.HandleFunc("POST /v1/chaos/workers/{id}/crash", s.handleChaosCrashWorker)
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)

	// Return structured JSON 404 for unknown /v1/* endpoints instead of falling through to static HTML.
	s.mux.HandleFunc("/v1/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "API endpoint not found")
	})

	fileServer := http.FileServerFS(s.staticFS)
	s.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
			return
		}
		fileServer.ServeHTTP(w, r)
	})
}

// Handler returns the root http.Handler wrapped with structured request logging.
func (s *Server) Handler() http.Handler {
	return s.loggingMiddleware(s.mux)
}

// HTTPServer returns a configured *http.Server with WriteTimeout=0 so SSE streams remain open.
func (s *Server) HTTPServer() *http.Server {
	return &http.Server{
		Addr:              s.cfg.APIAddr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		WriteTimeout:      0,
	}
}

type statusResponseWriter struct {
	w      http.ResponseWriter
	status int
}

func (r *statusResponseWriter) Header() http.Header {
	return r.w.Header()
}

func (r *statusResponseWriter) WriteHeader(statusCode int) {
	if r.status == 0 {
		r.status = statusCode
	}
	r.w.WriteHeader(statusCode)
}

func (r *statusResponseWriter) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.w.Write(p)
}

// Unwrap exposes the underlying http.ResponseWriter so http.NewResponseController can
// reach Flusher and SetWriteDeadline through the logging middleware.
func (r *statusResponseWriter) Unwrap() http.ResponseWriter {
	return r.w
}

func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusResponseWriter{w: w}
		next.ServeHTTP(rec, r)

		status := rec.status
		if status == 0 {
			status = http.StatusOK
		}
		if r.URL.Path == "/healthz" && status == http.StatusOK {
			return
		}
		s.logger.Info("http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"code":"encode_error","message":"failed to encode JSON response"}}` + "\n"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(data, '\n'))
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, apiErrorEnvelope{
		Error: apiErrorBody{
			Code:    code,
			Message: message,
		},
	})
}
