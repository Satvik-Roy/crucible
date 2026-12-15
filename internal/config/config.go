// Package config loads and validates typed Crucible configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Satvik-Roy/crucible/internal/domain"
)

// Default worker configuration values.
const (
	DefaultWorkerConcurrency     = 4
	DefaultWorkerRuntimeMode     = domain.RuntimeModeDocker
	DefaultLeaseTTLMS            = 15000
	DefaultHeartbeatIntervalMS   = 5000
	DefaultPollIntervalMS        = 1000
	DefaultShutdownGraceSec      = 15
	DefaultMaxLogBytesPerAttempt = 262144 // 256 KiB
	DefaultLogFlushIntervalMS    = 200
	DefaultLogFlushBatchBytes    = 8192
)

// Default API control-plane configuration values.
const (
	DefaultAPIAddr                 = ":8080"
	DefaultReaperIntervalMS        = 2000
	DefaultReaperBatchSize         = 50
	DefaultReaperBaseBackoffMS     = 1000
	DefaultSSEPollIntervalMS       = 250
	DefaultSSEHeartbeatIntervalSec = 10
	DefaultShutdownTimeoutSec      = 10
)

// WorkerConfig holds validated runtime configuration for a Crucible worker node.
type WorkerConfig struct {
	DatabaseURL           string
	WorkerID              string
	WorkerConcurrency     int
	WorkerRuntimeMode     string
	LeaseTTL              time.Duration
	HeartbeatInterval     time.Duration
	PollInterval          time.Duration
	ShutdownGrace         time.Duration
	MaxLogBytesPerAttempt int64
	LogFlushInterval      time.Duration
	LogFlushBatchBytes    int
	DockerAllowedImages   []string
	EnableChaosAPI        bool
}

// APIConfig holds validated configuration for the Crucible HTTP/SSE control plane and reaper.
type APIConfig struct {
	DatabaseURL          string
	APIAddr              string
	ReaperInterval       time.Duration
	ReaperBatchSize      int
	ReaperBaseBackoff    time.Duration
	SSEPollInterval      time.Duration
	SSEHeartbeatInterval time.Duration
	StaticDir            string
	EnableChaosAPI       bool
}

// LoadWorkerConfigFromEnv parses and validates WorkerConfig from process environment variables.
func LoadWorkerConfigFromEnv() (WorkerConfig, error) {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "unknown"
	}

	cfg := WorkerConfig{
		DatabaseURL:           strings.TrimSpace(os.Getenv("DATABASE_URL")),
		WorkerID:              strings.TrimSpace(os.Getenv("WORKER_ID")),
		WorkerConcurrency:     DefaultWorkerConcurrency,
		WorkerRuntimeMode:     DefaultWorkerRuntimeMode,
		LeaseTTL:              DefaultLeaseTTLMS * time.Millisecond,
		HeartbeatInterval:     DefaultHeartbeatIntervalMS * time.Millisecond,
		PollInterval:          DefaultPollIntervalMS * time.Millisecond,
		ShutdownGrace:         DefaultShutdownGraceSec * time.Second,
		MaxLogBytesPerAttempt: DefaultMaxLogBytesPerAttempt,
		LogFlushInterval:      DefaultLogFlushIntervalMS * time.Millisecond,
		LogFlushBatchBytes:    DefaultLogFlushBatchBytes,
	}

	if cfg.WorkerID == "" {
		cfg.WorkerID = fmt.Sprintf("worker-%s-%d", hostname, os.Getpid())
	}

	if v := strings.TrimSpace(os.Getenv("WORKER_CONCURRENCY")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return WorkerConfig{}, fmt.Errorf("parse WORKER_CONCURRENCY: %w", err)
		}
		cfg.WorkerConcurrency = n
	}

	if v := strings.TrimSpace(os.Getenv("WORKER_RUNTIME_MODE")); v != "" {
		cfg.WorkerRuntimeMode = strings.ToLower(v)
	}

	if v := strings.TrimSpace(os.Getenv("LEASE_TTL_MS")); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return WorkerConfig{}, fmt.Errorf("parse LEASE_TTL_MS: %w", err)
		}
		cfg.LeaseTTL = time.Duration(ms) * time.Millisecond
	}

	if v := strings.TrimSpace(os.Getenv("HEARTBEAT_INTERVAL_MS")); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return WorkerConfig{}, fmt.Errorf("parse HEARTBEAT_INTERVAL_MS: %w", err)
		}
		cfg.HeartbeatInterval = time.Duration(ms) * time.Millisecond
	}

	if v := strings.TrimSpace(os.Getenv("POLL_INTERVAL_MS")); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return WorkerConfig{}, fmt.Errorf("parse POLL_INTERVAL_MS: %w", err)
		}
		cfg.PollInterval = time.Duration(ms) * time.Millisecond
	}

	if v := strings.TrimSpace(os.Getenv("SHUTDOWN_GRACE_SEC")); v != "" {
		sec, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return WorkerConfig{}, fmt.Errorf("parse SHUTDOWN_GRACE_SEC: %w", err)
		}
		cfg.ShutdownGrace = time.Duration(sec) * time.Second
	}

	if v := strings.TrimSpace(os.Getenv("MAX_LOG_BYTES_PER_ATTEMPT")); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return WorkerConfig{}, fmt.Errorf("parse MAX_LOG_BYTES_PER_ATTEMPT: %w", err)
		}
		cfg.MaxLogBytesPerAttempt = n
	}

	if v := strings.TrimSpace(os.Getenv("LOG_FLUSH_INTERVAL_MS")); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return WorkerConfig{}, fmt.Errorf("parse LOG_FLUSH_INTERVAL_MS: %w", err)
		}
		cfg.LogFlushInterval = time.Duration(ms) * time.Millisecond
	}

	if v := strings.TrimSpace(os.Getenv("LOG_FLUSH_BATCH_BYTES")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return WorkerConfig{}, fmt.Errorf("parse LOG_FLUSH_BATCH_BYTES: %w", err)
		}
		cfg.LogFlushBatchBytes = n
	}

	if v := strings.TrimSpace(os.Getenv("DOCKER_ALLOWED_IMAGES")); v != "" {
		parts := strings.Split(v, ",")
		allowed := make([]string, 0, len(parts))
		for _, part := range parts {
			img := strings.TrimSpace(part)
			if img != "" {
				allowed = append(allowed, img)
			}
		}
		cfg.DockerAllowedImages = allowed
	}

	enableChaos, err := parseOptionalBoolEnv("ENABLE_CHAOS_API")
	if err != nil {
		return WorkerConfig{}, err
	}
	cfg.EnableChaosAPI = enableChaos

	if err := cfg.Validate(); err != nil {
		return WorkerConfig{}, err
	}
	return cfg, nil
}

// Validate verifies all worker configuration bounds and invariants.
func (c WorkerConfig) Validate() error {
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if strings.TrimSpace(c.WorkerID) == "" {
		return fmt.Errorf("WORKER_ID must not be empty")
	}
	if c.WorkerConcurrency < 1 {
		return fmt.Errorf("WORKER_CONCURRENCY=%d must be >= 1", c.WorkerConcurrency)
	}
	switch c.WorkerRuntimeMode {
	case domain.RuntimeModeDocker, domain.RuntimeModeLocal, domain.RuntimeModeBoth:
	default:
		return fmt.Errorf("WORKER_RUNTIME_MODE=%q must be one of docker, local, both", c.WorkerRuntimeMode)
	}
	if c.LeaseTTL < 50*time.Millisecond {
		return fmt.Errorf("LEASE_TTL_MS=%s must be >= 50ms", c.LeaseTTL)
	}
	if c.HeartbeatInterval <= 0 {
		return fmt.Errorf("HEARTBEAT_INTERVAL_MS=%s must be > 0", c.HeartbeatInterval)
	}
	if c.HeartbeatInterval >= c.LeaseTTL/2 {
		return fmt.Errorf("HEARTBEAT_INTERVAL_MS (%s) must be strictly less than LEASE_TTL_MS/2 (%s)",
			c.HeartbeatInterval, c.LeaseTTL/2)
	}
	if c.PollInterval < 10*time.Millisecond {
		return fmt.Errorf("POLL_INTERVAL_MS=%s must be >= 10ms", c.PollInterval)
	}
	if c.ShutdownGrace < 1*time.Second {
		return fmt.Errorf("SHUTDOWN_GRACE_SEC=%s must be >= 1s", c.ShutdownGrace)
	}
	if c.MaxLogBytesPerAttempt < 256 {
		return fmt.Errorf("MAX_LOG_BYTES_PER_ATTEMPT=%d must be >= 256", c.MaxLogBytesPerAttempt)
	}
	if c.LogFlushInterval < 10*time.Millisecond {
		return fmt.Errorf("LOG_FLUSH_INTERVAL_MS=%s must be >= 10ms", c.LogFlushInterval)
	}
	if c.LogFlushBatchBytes < 64 {
		return fmt.Errorf("LOG_FLUSH_BATCH_BYTES=%d must be >= 64", c.LogFlushBatchBytes)
	}
	return nil
}

// AllowedRuntimes returns the domain.Runtime slice enabled by WorkerRuntimeMode.
func (c WorkerConfig) AllowedRuntimes() []domain.Runtime {
	switch c.WorkerRuntimeMode {
	case domain.RuntimeModeDocker:
		return []domain.Runtime{domain.RuntimeDocker}
	case domain.RuntimeModeLocal:
		return []domain.Runtime{domain.RuntimeLocal}
	case domain.RuntimeModeBoth:
		return []domain.Runtime{domain.RuntimeDocker, domain.RuntimeLocal}
	default:
		return nil
	}
}

// LoadAPIConfigFromEnv parses and validates APIConfig from process environment variables.
func LoadAPIConfigFromEnv() (APIConfig, error) {
	cfg := APIConfig{
		DatabaseURL:          strings.TrimSpace(os.Getenv("DATABASE_URL")),
		APIAddr:              DefaultAPIAddr,
		ReaperInterval:       DefaultReaperIntervalMS * time.Millisecond,
		ReaperBatchSize:      DefaultReaperBatchSize,
		ReaperBaseBackoff:    DefaultReaperBaseBackoffMS * time.Millisecond,
		SSEPollInterval:      DefaultSSEPollIntervalMS * time.Millisecond,
		SSEHeartbeatInterval: DefaultSSEHeartbeatIntervalSec * time.Second,
		StaticDir:            strings.TrimSpace(os.Getenv("STATIC_DIR")),
	}

	if v := strings.TrimSpace(os.Getenv("API_ADDR")); v != "" {
		cfg.APIAddr = v
	}
	if v := strings.TrimSpace(os.Getenv("REAPER_INTERVAL_MS")); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return APIConfig{}, fmt.Errorf("parse REAPER_INTERVAL_MS: %w", err)
		}
		cfg.ReaperInterval = time.Duration(ms) * time.Millisecond
	}
	if v := strings.TrimSpace(os.Getenv("REAPER_BATCH_SIZE")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return APIConfig{}, fmt.Errorf("parse REAPER_BATCH_SIZE: %w", err)
		}
		cfg.ReaperBatchSize = n
	}
	if v := strings.TrimSpace(os.Getenv("REAPER_BASE_BACKOFF_MS")); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return APIConfig{}, fmt.Errorf("parse REAPER_BASE_BACKOFF_MS: %w", err)
		}
		cfg.ReaperBaseBackoff = time.Duration(ms) * time.Millisecond
	}
	if v := strings.TrimSpace(os.Getenv("SSE_POLL_INTERVAL_MS")); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return APIConfig{}, fmt.Errorf("parse SSE_POLL_INTERVAL_MS: %w", err)
		}
		cfg.SSEPollInterval = time.Duration(ms) * time.Millisecond
	}
	if v := strings.TrimSpace(os.Getenv("SSE_HEARTBEAT_INTERVAL_SEC")); v != "" {
		sec, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return APIConfig{}, fmt.Errorf("parse SSE_HEARTBEAT_INTERVAL_SEC: %w", err)
		}
		cfg.SSEHeartbeatInterval = time.Duration(sec) * time.Second
	}

	enableChaos, err := parseOptionalBoolEnv("ENABLE_CHAOS_API")
	if err != nil {
		return APIConfig{}, err
	}
	cfg.EnableChaosAPI = enableChaos

	if err := cfg.Validate(); err != nil {
		return APIConfig{}, err
	}
	return cfg, nil
}

// Validate verifies all API control-plane configuration bounds.
func (c APIConfig) Validate() error {
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	if strings.TrimSpace(c.APIAddr) == "" {
		return fmt.Errorf("API_ADDR must not be empty")
	}
	if c.ReaperInterval < 10*time.Millisecond {
		return fmt.Errorf("REAPER_INTERVAL_MS=%s must be >= 10ms", c.ReaperInterval)
	}
	if c.ReaperBatchSize < 1 {
		return fmt.Errorf("REAPER_BATCH_SIZE=%d must be >= 1", c.ReaperBatchSize)
	}
	if c.ReaperBaseBackoff < 0 {
		return fmt.Errorf("REAPER_BASE_BACKOFF_MS=%s must be >= 0", c.ReaperBaseBackoff)
	}
	if c.SSEPollInterval < 10*time.Millisecond {
		return fmt.Errorf("SSE_POLL_INTERVAL_MS=%s must be >= 10ms", c.SSEPollInterval)
	}
	if c.SSEHeartbeatInterval < 1*time.Second {
		return fmt.Errorf("SSE_HEARTBEAT_INTERVAL_SEC=%s must be >= 1s", c.SSEHeartbeatInterval)
	}
	return nil
}

func parseOptionalBoolEnv(key string) (bool, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, fmt.Errorf("parse %s: %w", key, err)
	}
	return b, nil
}
