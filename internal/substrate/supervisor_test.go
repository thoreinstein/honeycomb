package substrate

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/theappiary/honeycomb/internal/config"
)

func testSupervisorConfig(t *testing.T) *config.Config {
	t.Helper()
	return &config.Config{
		DataDir:  t.TempDir(),
		IRCPort:  16667,
		NNTPPort: 11119,
		DoltPort: 13307,
	}
}

// markRunning sets the Manager's running flag so the Supervisor
// doesn't skip health checks (same package access).
func markRunning(mgr *Manager) {
	mgr.mu.Lock()
	mgr.running = true
	mgr.mu.Unlock()
}

func TestNewSupervisor(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	sup := NewSupervisor(mgr, cfg)

	assert.NotNil(t, sup)
	assert.NotNil(t, sup.Events())
}

func TestSupervisor_SkipsWhenNotRunning(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	// Don't mark running — supervisor should skip.

	sup := NewSupervisor(mgr, cfg,
		WithInterval(100*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	// No events should be emitted since Manager isn't running.
	events := collectEvents(t, sup.Events(), 1, 400*time.Millisecond)
	assert.Empty(t, events, "should not emit events when Manager is not running")

	cancel()
	<-done
}

func TestSupervisor_DetectsCrashedServices(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	markRunning(mgr) // Supervisor checks this flag.

	sup := NewSupervisor(mgr, cfg,
		WithInterval(100*time.Millisecond),
		WithWindow(500*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	// Should get crashed events for all three services.
	events := collectEvents(t, sup.Events(), 3, 5*time.Second)
	assert.Len(t, events, 3)

	for _, e := range events {
		assert.Equal(t, EventServiceCrashed, e.Type)
		assert.NotEmpty(t, e.Service)
		assert.Error(t, e.Err)
	}

	cancel()
	<-done
}

func TestSupervisor_CircuitBreaker(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	markRunning(mgr)

	sup := NewSupervisor(mgr, cfg,
		WithInterval(200*time.Millisecond),
		WithWindow(5*time.Second), // wide window so second crash trips
	)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	// First tick: 3 crashed events + restart attempts (which fail → restarting cleared).
	// Second tick: 3 more crashes within window → 3 circuit_open events.
	// Total: 6 crashed + 3 circuit_open = 9 events.
	events := collectEvents(t, sup.Events(), 9, 25*time.Second)

	crashedCount := 0
	circuitCount := 0
	for _, e := range events {
		switch e.Type {
		case EventServiceCrashed:
			crashedCount++
		case EventCircuitOpen:
			circuitCount++
		}
	}

	assert.Equal(t, 3, circuitCount, "all three services should trip circuit breaker")
	assert.GreaterOrEqual(t, crashedCount, 3, "should have at least initial crash events")

	cancel()
	<-done
}

func TestSupervisor_ContextCancellation(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	sup := NewSupervisor(mgr, cfg, WithInterval(100*time.Millisecond))

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	err := sup.Run(ctx)
	assert.NoError(t, err)
}

// --- helpers ---

func collectEvents(t *testing.T, ch <-chan SupervisorEvent, n int, timeout time.Duration) []SupervisorEvent {
	t.Helper()
	var events []SupervisorEvent
	deadline := time.After(timeout)
	for len(events) < n {
		select {
		case e, ok := <-ch:
			if !ok {
				return events // channel closed
			}
			events = append(events, e)
		case <-deadline:
			return events
		}
	}
	return events
}
