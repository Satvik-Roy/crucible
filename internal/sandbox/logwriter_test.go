package sandbox

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Satvik-Roy/crucible/internal/domain"
)

func TestBoundedLogSink_ByteCapAndSingleSystemNotice(t *testing.T) {
	var mu sync.Mutex
	type entry struct {
		stream string
		chunk  string
	}
	var entries []entry

	const maxBytes = 1024
	sink := NewBoundedLogSink(maxBytes, 20*time.Millisecond, 256, func(_ context.Context, stream, chunk string) error {
		mu.Lock()
		entries = append(entries, entry{stream: stream, chunk: chunk})
		mu.Unlock()
		return nil
	})

	// Flood 64 KiB across multiple writes.
	payload := strings.Repeat("A", 4096)
	for i := 0; i < 16; i++ {
		n, err := sink.StdoutWriter().Write([]byte(payload))
		if err != nil {
			t.Fatalf("Write returned unexpected error: %v", err)
		}
		if n != len(payload) {
			t.Fatalf("expected short-circuit Write count %d, got %d", len(payload), n)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sink.Close(ctx); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	if !sink.Truncated() {
		t.Fatalf("expected Truncated()=true")
	}
	if sink.BytesCaptured() != maxBytes {
		t.Fatalf("expected BytesCaptured=%d, got %d", maxBytes, sink.BytesCaptured())
	}

	mu.Lock()
	defer mu.Unlock()
	stdoutLen := 0
	systemNotices := 0
	for _, e := range entries {
		switch e.stream {
		case domain.LogStreamStdout:
			stdoutLen += len(e.chunk)
		case domain.LogStreamSystem:
			systemNotices++
			if !strings.Contains(e.chunk, "truncated") {
				t.Fatalf("unexpected system notice: %q", e.chunk)
			}
		}
	}
	if stdoutLen != maxBytes {
		t.Fatalf("expected total stdout bytes=%d, got %d", maxBytes, stdoutLen)
	}
	if systemNotices != 1 {
		t.Fatalf("expected exactly 1 system truncation notice, got %d", systemNotices)
	}
}

func TestBoundedLogSink_NULAndInvalidUTF8Sanitization(t *testing.T) {
	var mu sync.Mutex
	var combined strings.Builder

	sink := NewBoundedLogSink(4096, 20*time.Millisecond, 128, func(_ context.Context, _, chunk string) error {
		mu.Lock()
		combined.WriteString(chunk)
		mu.Unlock()
		return nil
	})

	dirty := []byte{'h', 'e', 0x00, 'l', 'l', 'o', 0xff, 0xfe, '!', 0x00}
	if _, err := sink.StdoutWriter().Write(dirty); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sink.Close(ctx); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	got := combined.String()
	if strings.ContainsRune(got, 0) {
		t.Fatalf("sanitized log still contains NUL byte: %q", got)
	}
	if !utf8.ValidString(got) {
		t.Fatalf("sanitized log is not valid UTF-8: %q", got)
	}
	if !strings.HasPrefix(got, "hello") {
		t.Fatalf("expected sanitized prefix 'hello', got %q", got)
	}
}

func TestBoundedLogSink_ConcurrentStdoutStderrFlood(t *testing.T) {
	var mu sync.Mutex
	var capturedBytes int
	var systemCount int

	const maxBytes = 16384
	sink := NewBoundedLogSink(maxBytes, 15*time.Millisecond, 1024, func(_ context.Context, stream, chunk string) error {
		mu.Lock()
		if stream == domain.LogStreamSystem {
			systemCount++
		} else {
			capturedBytes += len(chunk)
		}
		mu.Unlock()
		return nil
	})

	const writers = 8
	const writesPerGoroutine = 200
	chunk := []byte(strings.Repeat("X", 1024))

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			writer := sink.StdoutWriter()
			if idx%2 == 1 {
				writer = sink.StderrWriter()
			}
			for i := 0; i < writesPerGoroutine; i++ {
				n, err := writer.Write(chunk)
				if err != nil || n != len(chunk) {
					t.Errorf("Write failed: n=%d err=%v", n, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := sink.Close(ctx); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	if !sink.Truncated() {
		t.Fatalf("expected Truncated()=true under concurrent flood")
	}
	if sink.BytesCaptured() > maxBytes {
		t.Fatalf("BytesCaptured %d exceeded maxBytes %d", sink.BytesCaptured(), maxBytes)
	}

	mu.Lock()
	defer mu.Unlock()
	if capturedBytes > maxBytes {
		t.Fatalf("flushed capturedBytes %d exceeded maxBytes %d", capturedBytes, maxBytes)
	}
	if systemCount != 1 {
		t.Fatalf("expected exactly 1 truncation notice under concurrent writes, got %d", systemCount)
	}
}

func TestBoundedLogSink_OnLeaseLostCallbackFiresOnce(t *testing.T) {
	var calls atomic.Int32
	lostCh := make(chan struct{}, 1)

	sink := NewBoundedLogSink(
		4096,
		15*time.Millisecond,
		16,
		func(_ context.Context, _, _ string) error {
			return domain.ErrLeaseLost
		},
		WithOnLeaseLost(func() {
			calls.Add(1)
			select {
			case lostCh <- struct{}{}:
			default:
			}
		}),
	)

	_, _ = sink.StdoutWriter().Write([]byte("trigger batch flush immediately\n"))
	select {
	case <-lostCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected onLeaseLost callback to fire promptly on ErrLeaseLost")
	}

	_, _ = sink.StderrWriter().Write([]byte("second write after lease loss\n"))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := sink.Close(ctx)
	if !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expected Close to return ErrLeaseLost, got %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected onLeaseLost to fire exactly once, got %d", got)
	}
}
