package substrate

import (
	"context"
	"fmt"
	"time"

	hclog "github.com/theappiary/honeycomb/internal/log"
)

// EventType describes what happened to a supervised service.
type EventType string

const (
	EventServiceCrashed   EventType = "crashed"
	EventServiceRestarted EventType = "restarted"
	EventCircuitOpen      EventType = "circuit_open"
)

// SupervisorEvent reports a service state change.
type SupervisorEvent struct {
	Service string
	Type    EventType
	Err     error
}

// Supervisor wraps a Manager with periodic health checks, automatic
// restarts, and a circuit breaker for crash loops.
type Supervisor struct {
	mgr        *Manager
	interval   time.Duration
	window     time.Duration
	crashes    map[string]time.Time
	tripped    map[string]bool
	restarting map[string]bool // services currently being restarted
	events     chan SupervisorEvent
}

// SupervisorOption configures a Supervisor.
type SupervisorOption func(*Supervisor)

// WithInterval sets the health check tick interval.
func WithInterval(d time.Duration) SupervisorOption {
	return func(s *Supervisor) { s.interval = d }
}

// WithWindow sets the circuit breaker crash window.
func WithWindow(d time.Duration) SupervisorOption {
	return func(s *Supervisor) { s.window = d }
}

// NewSupervisor creates a Supervisor for the given Manager.
// Panics if interval or window options are <= 0.
func NewSupervisor(mgr *Manager, opts ...SupervisorOption) *Supervisor {
	s := &Supervisor{
		mgr:        mgr,
		interval:   10 * time.Second,
		window:     30 * time.Second,
		crashes:    make(map[string]time.Time),
		tripped:    make(map[string]bool),
		restarting: make(map[string]bool),
		events:     make(chan SupervisorEvent, 16),
	}
	for _, o := range opts {
		o(s)
	}
	if s.interval <= 0 {
		panic("supervisor: interval must be > 0")
	}
	if s.window <= 0 {
		panic("supervisor: window must be > 0")
	}
	return s
}

// Events returns the read-only channel of supervisor events.
// The channel is buffered and sends are non-blocking; if the buffer
// is full, events may be dropped. Consume to observe all events.
func (s *Supervisor) Events() <-chan SupervisorEvent {
	return s.events
}

// Run is the supervision loop. Blocks until ctx is cancelled.
func (s *Supervisor) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	defer close(s.events)

	for {
		select {
		case <-ticker.C:
			s.check(ctx)
		case <-ctx.Done():
			return nil
		}
	}
}

// check runs health checks and handles unhealthy services.
// Skips the tick entirely if the Manager is not running (intentional shutdown).
func (s *Supervisor) check(ctx context.Context) {
	// Don't supervise if the Manager was intentionally stopped.
	s.mgr.mu.RLock()
	running := s.mgr.running
	s.mgr.mu.RUnlock()
	if !running {
		return
	}

	logger := hclog.FromContext(ctx)

	statuses := s.mgr.Status()

	for _, st := range statuses {
		if st.Healthy {
			// If this service was restarting, it's now healthy — clear the flag.
			delete(s.restarting, st.Name)
			continue
		}

		if s.tripped[st.Name] {
			continue // circuit is open, stop trying
		}

		// Skip services that are still restarting — don't count a slow
		// startup as a second crash.
		if s.restarting[st.Name] {
			continue
		}

		logger.ErrorContext(ctx, "service crashed",
			hclog.KeyService, st.Name,
			hclog.KeyError, st.Error,
		)

		s.emit(SupervisorEvent{
			Service: st.Name,
			Type:    EventServiceCrashed,
			Err:     fmt.Errorf("%s", st.Error),
		})

		// Circuit breaker: if last crash was within the window, trip it.
		if lastCrash, ok := s.crashes[st.Name]; ok {
			if time.Since(lastCrash) < s.window {
				s.tripped[st.Name] = true
				logger.ErrorContext(ctx, "circuit breaker open",
					hclog.KeyService, st.Name,
				)
				s.emit(SupervisorEvent{
					Service: st.Name,
					Type:    EventCircuitOpen,
					Err:     fmt.Errorf("service %s crashed twice within %s", st.Name, s.window),
				})
				continue
			}
		}

		s.crashes[st.Name] = time.Now()
		s.restarting[st.Name] = true
		logger.WarnContext(ctx, "restarting service", hclog.KeyService, st.Name)
		s.restart(ctx, st.Name)
	}
}

// restart stops and starts a single service by name.
// Clears the restarting flag on failure so the next tick can retry.
func (s *Supervisor) restart(ctx context.Context, name string) {
	type restartable interface {
		Stop() error
		Start(context.Context) error
		HealthCheck(context.Context) error
	}

	var svc restartable
	switch name {
	case "dolt":
		svc = s.mgr.dolt
	case "ngircd":
		svc = s.mgr.ngircd
	case "leafnode":
		svc = s.mgr.leafnode
	default:
		return
	}

	svc.Stop() //nolint:errcheck

	if err := svc.Start(ctx); err != nil {
		delete(s.restarting, name)
		return // restart failed — next tick will detect it again
	}

	// Wait for the service to become healthy before declaring success.
	// This prevents the next tick from seeing an unhealthy service
	// mid-startup and tripping the circuit breaker.
	if err := waitForHealthy(ctx, name, svc.HealthCheck, 10*time.Second); err != nil {
		delete(s.restarting, name)
		return // startup timed out — next tick will handle it
	}

	delete(s.restarting, name)
	s.emit(SupervisorEvent{
		Service: name,
		Type:    EventServiceRestarted,
	})
	logger := hclog.FromContext(ctx)
	logger.InfoContext(ctx, "service restarted", hclog.KeyService, name)
}

// emit sends an event without blocking. Drops if the channel is full
// to prevent the supervision loop from stalling.
func (s *Supervisor) emit(e SupervisorEvent) {
	select {
	case s.events <- e:
	default:
	}
}
