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
	sup := NewSupervisor(mgr)

	assert.NotNil(t, sup)
	assert.NotNil(t, sup.Events())
}

func TestSupervisor_SkipsWhenNotRunning(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	// Don't mark running — supervisor should skip.

	sup := NewSupervisor(mgr,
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

	sup := NewSupervisor(mgr,
		WithInterval(100*time.Millisecond),
		WithWindow(500*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	// Should get crashed events for both services (dolt, nntp) on the
	// first tick. Subsequent ticks vary — nntp is embedded now so it
	// may come up cleanly after a restart — but the initial detection
	// must fire for both.
	events := collectEvents(t, sup.Events(), 2, 5*time.Second)
	assert.GreaterOrEqual(t, len(events), 2)

	sawDolt := false
	sawNNTP := false
	for _, e := range events {
		if e.Type == EventServiceCrashed {
			switch e.Service {
			case "dolt":
				sawDolt = true
			case "nntp":
				sawNNTP = true
			}
			assert.Error(t, e.Err)
		}
	}
	assert.True(t, sawDolt, "supervisor should detect dolt down")
	assert.True(t, sawNNTP, "supervisor should detect nntp down")

	cancel()
	<-done
}

func TestSupervisor_CircuitBreaker(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	markRunning(mgr)

	sup := NewSupervisor(mgr,
		WithInterval(200*time.Millisecond),
		WithWindow(5*time.Second), // wide window so second crash trips
	)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- sup.Run(ctx)
	}()

	// Test environment has no dolt binary, so dolt restarts fail
	// repeatedly and trip the circuit. The embedded nntp server has no
	// external dependency, so its first restart succeeds and it never
	// trips. Collect enough events to capture the dolt crash + restart
	// + circuit_open sequence across at least two ticks. nntp emits
	// crashed + restarted on tick 1, so we need room for both services'
	// activity plus the dolt circuit_open on tick 2.
	events := collectEvents(t, sup.Events(), 5, 25*time.Second)

	sawDoltCircuit := false
	for _, e := range events {
		if e.Type == EventCircuitOpen && e.Service == "dolt" {
			sawDoltCircuit = true
		}
	}
	assert.True(t, sawDoltCircuit, "dolt should trip the circuit breaker after repeated failures")

	cancel()
	<-done
}

func TestSupervisor_ContextCancellation(t *testing.T) {
	cfg := testSupervisorConfig(t)
	mgr := NewManager(cfg)
	sup := NewSupervisor(mgr, WithInterval(100*time.Millisecond))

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
