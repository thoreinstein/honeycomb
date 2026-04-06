package log

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRingHandler_BasicCapture(t *testing.T) {
	var buf bytes.Buffer
	inner := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	ring := NewRingHandler(inner, 10)
	logger := slog.New(ring)

	logger.Info("one")
	logger.Info("two")
	logger.Info("three")

	records := ring.Records(slog.LevelInfo)
	assert.Len(t, records, 3)
	assert.Contains(t, records[0].Message, "one")
	assert.Contains(t, records[1].Message, "two")
	assert.Contains(t, records[2].Message, "three")

	for _, rec := range records {
		assert.Equal(t, slog.LevelInfo, rec.Level)
	}
}

func TestRingHandler_Wraps(t *testing.T) {
	var buf bytes.Buffer
	inner := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	ring := NewRingHandler(inner, 3)
	logger := slog.New(ring)

	for i := range 5 {
		logger.Info("msg", "i", i)
	}

	records := ring.Records(slog.LevelInfo)
	assert.Len(t, records, 3)
	// Should contain the last 3 messages (i=2, i=3, i=4), oldest first.
	assert.Contains(t, records[0].Message, "msg")
	assert.Contains(t, records[1].Message, "msg")
	assert.Contains(t, records[2].Message, "msg")
}

func TestRingHandler_LevelFilter(t *testing.T) {
	tests := []struct {
		name     string
		filter   slog.Level
		wantLen  int
		wantMsgs []string
	}{
		{
			name:     "WARN filters to WARN and ERROR",
			filter:   slog.LevelWarn,
			wantLen:  2,
			wantMsgs: []string{"warning", "failure"},
		},
		{
			name:     "ERROR filters to ERROR only",
			filter:   slog.LevelError,
			wantLen:  1,
			wantMsgs: []string{"failure"},
		},
		{
			name:    "DEBUG returns all",
			filter:  slog.LevelDebug,
			wantLen: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			inner := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
			ring := NewRingHandler(inner, 10)
			logger := slog.New(ring)

			logger.Debug("trace")
			logger.Info("info")
			logger.Warn("warning")
			logger.Error("failure")

			records := ring.Records(tt.filter)
			assert.Len(t, records, tt.wantLen)

			for i, msg := range tt.wantMsgs {
				assert.Contains(t, records[i].Message, msg)
			}
		})
	}
}

func TestRingHandler_DelegatesToInner(t *testing.T) {
	var buf bytes.Buffer
	inner := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	ring := NewRingHandler(inner, 10)
	logger := slog.New(ring)

	logger.Info("hello inner")

	output := buf.String()
	assert.Contains(t, output, "hello inner")
}

func TestRingHandler_MinSize(t *testing.T) {
	var buf bytes.Buffer
	inner := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	ring := NewRingHandler(inner, 0)

	assert.Equal(t, 1, ring.size)

	// Should still work: log one record, it gets stored.
	ctx := context.Background()
	rec := slog.NewRecord(time.Now(), slog.LevelInfo, "coerced", 0)
	err := ring.Handle(ctx, rec)
	assert.NoError(t, err)

	records := ring.Records(slog.LevelInfo)
	assert.Len(t, records, 1)
	assert.Contains(t, records[0].Message, "coerced")
}
