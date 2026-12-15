package sandbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Satvik-Roy/crucible/internal/domain"
)

// LogFlushFunc persists a sanitized log chunk for a given stream to durable storage.
type LogFlushFunc func(ctx context.Context, stream, chunk string) error

// SinkOption configures optional BoundedLogSink behavior.
type SinkOption func(*BoundedLogSink)

// WithOnLeaseLost registers a callback invoked once when LogFlushFunc returns domain.ErrLeaseLost.
func WithOnLeaseLost(fn func()) SinkOption {
	return func(s *BoundedLogSink) {
		s.onLeaseLost = fn
	}
}

type pendingChunk struct {
	stream string
	data   string
}

// BoundedLogSink captures stdout and stderr concurrently up to a hard byte cap,
// strips NUL bytes and invalid UTF-8 sequences, batches periodic flushes to Postgres,
// emits a single system truncation notice at the cap, and discards subsequent bytes without blocking.
type BoundedLogSink struct {
	maxBytes        int64
	flushInterval   time.Duration
	flushBatchBytes int
	flushFn         LogFlushFunc
	onLeaseLost     func()

	usedBytes atomic.Int64
	truncated atomic.Bool

	mu           sync.Mutex
	pending      []pendingChunk
	pendingBytes int
	closed       bool

	notifyCh      chan struct{}
	stopCh        chan struct{}
	doneCh        chan struct{}
	closeOnce     sync.Once
	leaseLostOnce sync.Once

	errMu    sync.Mutex
	flushErr error
}

// NewBoundedLogSink constructs and starts a BoundedLogSink with the specified cap and flush policy.
func NewBoundedLogSink(
	maxBytes int64,
	flushInterval time.Duration,
	flushBatchBytes int,
	flushFn LogFlushFunc,
	opts ...SinkOption,
) *BoundedLogSink {
	if maxBytes <= 0 {
		maxBytes = 262144
	}
	if flushInterval <= 0 {
		flushInterval = 200 * time.Millisecond
	}
	if flushBatchBytes <= 0 {
		flushBatchBytes = 8192
	}

	s := &BoundedLogSink{
		maxBytes:        maxBytes,
		flushInterval:   flushInterval,
		flushBatchBytes: flushBatchBytes,
		flushFn:         flushFn,
		notifyCh:        make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
		doneCh:          make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}

	go s.flushLoop()
	return s
}

// StdoutWriter returns an io.Writer that streams to the stdout log channel.
func (s *BoundedLogSink) StdoutWriter() io.Writer {
	return &streamWriter{sink: s, stream: domain.LogStreamStdout}
}

// StderrWriter returns an io.Writer that streams to the stderr log channel.
func (s *BoundedLogSink) StderrWriter() io.Writer {
	return &streamWriter{sink: s, stream: domain.LogStreamStderr}
}

// Truncated reports whether output exceeded maxBytes and was truncated.
func (s *BoundedLogSink) Truncated() bool {
	return s.truncated.Load()
}

// BytesCaptured returns the total sanitized output bytes accepted before truncation.
func (s *BoundedLogSink) BytesCaptured() int64 {
	return s.usedBytes.Load()
}

// Close stops the background flusher and flushes all remaining buffered chunks using the supplied context.
func (s *BoundedLogSink) Close(ctx context.Context) error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		s.mu.Unlock()
		close(s.stopCh)
	})
	<-s.doneCh

	if err := s.flushPending(ctx); err != nil {
		return err
	}

	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.flushErr
}

type streamWriter struct {
	sink   *BoundedLogSink
	stream string
}

func (w *streamWriter) Write(p []byte) (int, error) {
	return w.sink.writeStream(w.stream, p)
}

func (s *BoundedLogSink) writeStream(stream string, p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	// Fast non-blocking discard path once byte cap has been reached.
	if s.truncated.Load() {
		return len(p), nil
	}

	clean := sanitizeLogString(p)
	if len(clean) == 0 {
		return len(p), nil
	}

	s.mu.Lock()
	if s.closed || s.truncated.Load() {
		s.mu.Unlock()
		return len(p), nil
	}

	used := s.usedBytes.Load()
	remaining := s.maxBytes - used
	if remaining <= 0 {
		s.markTruncatedLocked()
		s.mu.Unlock()
		s.triggerFlush()
		return len(p), nil
	}

	if int64(len(clean)) <= remaining {
		s.appendPendingLocked(stream, clean)
		s.usedBytes.Add(int64(len(clean)))
		shouldNotify := s.pendingBytes >= s.flushBatchBytes
		s.mu.Unlock()
		if shouldNotify {
			s.triggerFlush()
		}
		return len(p), nil
	}

	prefix := truncateUTF8(clean, int(remaining))
	if len(prefix) > 0 {
		s.appendPendingLocked(stream, prefix)
		s.usedBytes.Add(int64(len(prefix)))
	}
	s.markTruncatedLocked()
	s.mu.Unlock()
	s.triggerFlush()
	return len(p), nil
}

func (s *BoundedLogSink) appendPendingLocked(stream, data string) {
	if len(data) == 0 {
		return
	}
	if n := len(s.pending); n > 0 && s.pending[n-1].stream == stream {
		s.pending[n-1].data += data
	} else {
		s.pending = append(s.pending, pendingChunk{stream: stream, data: data})
	}
	s.pendingBytes += len(data)
}

func (s *BoundedLogSink) markTruncatedLocked() {
	if s.truncated.Swap(true) {
		return
	}
	notice := fmt.Sprintf("\n[crucible] output truncated after %d bytes\n", s.maxBytes)
	s.appendPendingLocked(domain.LogStreamSystem, notice)
}

func (s *BoundedLogSink) triggerFlush() {
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

func (s *BoundedLogSink) flushLoop() {
	defer close(s.doneCh)
	ticker := time.NewTicker(s.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-s.notifyCh:
			s.flushBackground()
		case <-ticker.C:
			s.flushBackground()
		}
	}
}

func (s *BoundedLogSink) flushBackground() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.flushPending(ctx); err != nil {
		s.errMu.Lock()
		if s.flushErr == nil {
			s.flushErr = err
		}
		s.errMu.Unlock()
	}
}

func (s *BoundedLogSink) flushPending(ctx context.Context) error {
	s.mu.Lock()
	if len(s.pending) == 0 {
		s.mu.Unlock()
		return nil
	}
	batch := s.pending
	s.pending = nil
	s.pendingBytes = 0
	s.mu.Unlock()

	if s.flushFn == nil {
		return nil
	}

	for _, chunk := range batch {
		if err := s.flushFn(ctx, chunk.stream, chunk.data); err != nil {
			if errors.Is(err, domain.ErrLeaseLost) && s.onLeaseLost != nil {
				s.leaseLostOnce.Do(s.onLeaseLost)
			}
			return err
		}
	}
	return nil
}

func sanitizeLogString(p []byte) string {
	cleaned := bytes.ReplaceAll(p, []byte{0x00}, nil)
	return strings.ToValidUTF8(string(cleaned), "\uFFFD")
}

func truncateUTF8(s string, maxLen int) string {
	if maxLen <= 0 {
		return ""
	}
	if len(s) <= maxLen {
		return s
	}
	cut := maxLen
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
