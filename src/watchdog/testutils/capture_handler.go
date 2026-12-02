package testutils

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// CaptureHandler accumulates several nodes' log records into a
// concurrency-safe buffer.
type CaptureHandler struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (h *CaptureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *CaptureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.buf.WriteString(r.Message)
	h.buf.WriteByte(' ')
	r.Attrs(func(a slog.Attr) bool {
		h.buf.WriteString(a.Key)
		h.buf.WriteByte('=')
		h.buf.WriteString(a.Value.String())
		h.buf.WriteByte(' ')
		return true
	})
	h.buf.WriteByte('\n')
	return nil
}

func (h *CaptureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *CaptureHandler) WithGroup(string) slog.Handler      { return h }

func (h *CaptureHandler) Contains(sub string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return strings.Contains(h.buf.String(), sub)
}

func (h *CaptureHandler) Reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.buf.Reset()
}

func (h *CaptureHandler) String() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.buf.String()
}

func WaitLogEvent(t *testing.T, h *CaptureHandler, event string) {
	t.Helper()
	deadline := time.NewTimer(ElTestDeadline)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !h.Contains(event) {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatalf("event %s never logged; output:\n%s", event, h.String())
		}
	}
}
