// Package config loads and validates typed Crucible configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"crucible/internal/domain"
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
