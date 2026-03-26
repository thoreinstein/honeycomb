package substrate

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// sanitize strips CR and LF characters from s to prevent NNTP/IRC
// protocol injection.
func sanitize(s string) string {
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "")
	return s
}

// waitForHealthy retries check until it returns nil or the timeout elapses.
// Returns the last error wrapped with the service name on timeout.
func waitForHealthy(ctx context.Context, name string, check func(context.Context) error, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error

	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%s health check: %w", name, err)
		}

		lastErr = check(ctx)
		if lastErr == nil {
			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("%s health check timed out after %s: %w", name, timeout, lastErr)
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("%s health check: %w", name, ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}
