package github

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rateLimitJSON is the canonical shape gh api rate_limit returns.
// Trimmed to the resources block we actually parse — the real
// response carries a few more buckets we deliberately ignore.
const rateLimitJSON = `{
  "resources": {
    "core": {
      "limit": 5000,
      "used": 137,
      "remaining": 4863,
      "reset": 1745331600
    }
  }
}`

func TestRateLimitProbe_ParsesCoreBucket(t *testing.T) {
	p := NewRateLimitProbe(WithRateLimitRunner(stubRunner(rateLimitJSON)))
	got, err := p.RateLimit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "core", got.Resource)
	assert.Equal(t, 5000, got.Limit)
	assert.Equal(t, 4863, got.Remaining)
	expected := time.Unix(1745331600, 0).UTC()
	assert.True(t, got.ResetAt.Equal(expected),
		"reset epoch must decode to UTC instant")
}

func TestRateLimitProbe_PassesCorrectArgs(t *testing.T) {
	runner, calls := captureRunner(rateLimitJSON)
	p := NewRateLimitProbe(WithRateLimitRunner(runner))

	_, err := p.RateLimit(t.Context())
	require.NoError(t, err)

	require.Len(t, *calls, 1)
	assert.Equal(t, []string{"gh", "api", "rate_limit"}, (*calls)[0])
}

func TestRateLimitProbe_GHError(t *testing.T) {
	p := NewRateLimitProbe(WithRateLimitRunner(errorRunner("auth required")))
	_, err := p.RateLimit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rate_limit")
	assert.Contains(t, err.Error(), "auth required")
}

func TestRateLimitProbe_MalformedJSON(t *testing.T) {
	p := NewRateLimitProbe(WithRateLimitRunner(stubRunner("{not json")))
	_, err := p.RateLimit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse")
}

func TestRateLimitProbe_ContextCancelled(t *testing.T) {
	// Probe must honour context cancellation; the broker's heartbeat
	// uses a short context timeout to avoid blocking the poll loop on
	// a slow gh.
	p := NewRateLimitProbe(WithRateLimitRunner(func(ctx context.Context, name string, args ...string) ([]byte, error) {
		<-ctx.Done()
		return nil, fmt.Errorf("runner: %w", ctx.Err())
	}))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := p.RateLimit(ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}
