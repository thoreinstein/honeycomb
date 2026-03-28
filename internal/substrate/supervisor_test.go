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

func TestNewSupervisor(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	sup := NewSupervisor(mgr, cfg)

	assert.NotNil(t, sup)
	assert.NotNil(t, sup.Events())
}

func TestSupervisor_DetectsCrashedServices(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	// Don't call Up — services are down, health checks will fail.

	sup := NewSupervisor(mgr, cfg,
		WithInterval(100*time.Millisecond),
		WithWindow(500*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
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

	sup := NewSupervisor(mgr, cfg,
		WithInterval(100*time.Millisecond),
		WithWindow(2*time.Second), // wide window so second crash trips
	)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	// First tick: 3 crashed events.
	// Supervisor attempts restart (fails since binaries not on PATH).
	// Second tick: 3 more crashes within window → 3 circuit_open events.
	events := collectEvents(t, sup.Events(), 9, 5*time.Second)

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

func TestSupervisor_CircuitBreakerStopsEvents(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)

	sup := NewSupervisor(mgr, cfg,
		WithInterval(100*time.Millisecond),
		WithWindow(5*time.Second),
	)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	// Collect events: after circuit trips, no more events for that service.
	// Wait long enough for several ticks after circuit opens.
	events := collectEvents(t, sup.Events(), 9, 2*time.Second)

	// Should have exactly 3 circuit_open events (one per service),
	// not more — tripped services are skipped.
	circuitCount := 0
	for _, e := range events {
		if e.Type == EventCircuitOpen {
			circuitCount++
		}
	}
	assert.Equal(t, 3, circuitCount)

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
		case e := <-ch:
			events = append(events, e)
		case <-deadline:
			return events
		}
	}
	return events
}
