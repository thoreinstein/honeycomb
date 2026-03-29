package log_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	hclog "github.com/theappiary/honeycomb/internal/log"
)

func TestNew_DefaultTextHandler(t *testing.T) {
	var buf bytes.Buffer
	logger := hclog.New(&buf, hclog.Options{})

	logger.Info("hello", hclog.KeyRunID, "run-abc")

	out := buf.String()
	assert.Contains(t, out, "hello")
	assert.Contains(t, out, "run_id=run-abc")
	assert.NotContains(t, out, "{")
}

func TestNew_JSONHandler(t *testing.T) {
	var buf bytes.Buffer
	logger := hclog.New(&buf, hclog.Options{JSON: true})

	logger.Info("hello", hclog.KeyRunID, "run-abc")

	out := buf.String()
	assert.Contains(t, out, `"run_id"`)
	assert.Contains(t, out, `"run-abc"`)
	assert.True(t, strings.HasPrefix(strings.TrimSpace(out), "{"))
}

func TestNew_LevelFilter(t *testing.T) {
	var buf bytes.Buffer
	logger := hclog.New(&buf, hclog.Options{Level: slog.LevelWarn})

	logger.Info("should be filtered")
	logger.Warn("should appear")

	out := buf.String()
	assert.NotContains(t, out, "should be filtered")
	assert.Contains(t, out, "should appear")
}

func TestContextRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	logger := hclog.New(&buf, hclog.Options{})

	ctx := hclog.NewContext(context.Background(), logger)
	got := hclog.FromContext(ctx)

	require.NotNil(t, got)
	got.Info("from context")
	assert.Contains(t, buf.String(), "from context")
}

func TestFromContext_NoLogger_ReturnsDefault(t *testing.T) {
	logger := hclog.FromContext(context.Background())
	require.NotNil(t, logger, "should return a non-nil default logger")
}
