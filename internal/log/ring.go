package log

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
)

// RenderedRecord is a pre-rendered log entry stored in the ring buffer.
type RenderedRecord struct {
	Time    time.Time
	Level   slog.Level
	Message string // pre-rendered log line (e.g. "10:32:05 INFO stage completed")
}

// RingHandler is an slog.Handler that wraps another handler and captures
// records in a fixed-size ring buffer for TUI display.
type RingHandler struct {
	inner   slog.Handler
	mu      *sync.RWMutex
	records []RenderedRecord
	head    *int
	size    int
	count   *int
	attrs   []slog.Attr // accumulated attrs from WithAttrs
	groups  []string    // accumulated groups from WithGroup (nested)
}

// NewRingHandler wraps inner and allocates a ring buffer of the given size.
// Minimum size is 1.
func NewRingHandler(inner slog.Handler, size int) *RingHandler {
	if size < 1 {
		size = 1
	}
	head := 0
	count := 0
	return &RingHandler{
		inner:   inner,
		mu:      &sync.RWMutex{},
		records: make([]RenderedRecord, size),
		head:    &head,
		size:    size,
		count:   &count,
	}
}

// Enabled delegates to the inner handler.
func (h *RingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

// Handle delegates to the inner handler and captures the record in the ring buffer.
func (h *RingHandler) Handle(ctx context.Context, record slog.Record) error {
	if err := h.inner.Handle(ctx, record); err != nil {
		return fmt.Errorf("inner handler: %w", err)
	}

	// Render through a TextHandler to capture structured attrs.
	var buf bytes.Buffer
	var renderer slog.Handler = slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	for _, g := range h.groups {
		renderer = renderer.WithGroup(g)
	}
	if len(h.attrs) > 0 {
		renderer = renderer.WithAttrs(h.attrs)
	}
	_ = renderer.Handle(ctx, record) //nolint:errcheck // best-effort rendering
	msg := strings.TrimSpace(buf.String())

	rendered := RenderedRecord{
		Time:    record.Time,
		Level:   record.Level,
		Message: msg,
	}

	h.mu.Lock()
	h.records[*h.head] = rendered
	*h.head = (*h.head + 1) % h.size
	*h.count++
	h.mu.Unlock()

	return nil
}

// WithAttrs returns a new RingHandler with accumulated attrs, sharing the same ring buffer.
func (h *RingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	combined := make([]slog.Attr, len(h.attrs)+len(attrs))
	copy(combined, h.attrs)
	copy(combined[len(h.attrs):], attrs)
	return &RingHandler{
		inner:   h.inner.WithAttrs(attrs),
		mu:      h.mu,
		records: h.records,
		head:    h.head,
		size:    h.size,
		count:   h.count,
		attrs:   combined,
		groups:  h.groups,
	}
}

// WithGroup returns a new RingHandler with an accumulated group, sharing the same ring buffer.
func (h *RingHandler) WithGroup(name string) slog.Handler {
	groups := make([]string, len(h.groups)+1)
	copy(groups, h.groups)
	groups[len(h.groups)] = name
	return &RingHandler{
		inner:   h.inner.WithGroup(name),
		mu:      h.mu,
		records: h.records,
		head:    h.head,
		size:    h.size,
		count:   h.count,
		attrs:   h.attrs,
		groups:  groups,
	}
}

// Records returns records at or above minLevel, oldest first.
func (h *RingHandler) Records(minLevel slog.Level) []RenderedRecord {
	h.mu.RLock()
	defer h.mu.RUnlock()

	var result []RenderedRecord

	n := *h.count
	if n > h.size {
		n = h.size
	}

	// Determine start index: if buffer has wrapped, start from head (oldest);
	// otherwise start from 0.
	start := 0
	if *h.count >= h.size {
		start = *h.head
	}

	for i := range n {
		idx := (start + i) % h.size
		rec := h.records[idx]
		if rec.Level >= minLevel {
			result = append(result, rec)
		}
	}

	return result
}
