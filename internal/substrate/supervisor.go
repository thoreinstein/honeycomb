package substrate

import (
	"context"
	"fmt"
	"time"

	"github.com/theappiary/honeycomb/internal/config"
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
	mgr      *Manager
	cfg      *config.Config
	interval time.Duration
	window   time.Duration
	crashes  map[string]time.Time
	tripped  map[string]bool
	events   chan SupervisorEvent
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
func NewSupervisor(mgr *Manager, cfg *config.Config, opts ...SupervisorOption) *Supervisor {
	s := &Supervisor{
		mgr:      mgr,
		cfg:      cfg,
		interval: 10 * time.Second,
		window:   30 * time.Second,
		crashes:  make(map[string]time.Time),
		tripped:  make(map[string]bool),
		events:   make(chan SupervisorEvent, 16),
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Events returns the read-only channel of supervisor events.
// The caller MUST consume this channel to avoid blocking the
// supervision loop.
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
func (s *Supervisor) check(ctx context.Context) {
	statuses := s.mgr.Status()

	for _, st := range statuses {
		if st.Healthy {
			continue
		}

		if s.tripped[st.Name] {
			continue // circuit is open, stop trying
		}

		s.emit(SupervisorEvent{
			Service: st.Name,
			Type:    EventServiceCrashed,
			Err:     fmt.Errorf("%s", st.Error),
		})

		// Circuit breaker: if last crash was within the window, trip it.
		if lastCrash, ok := s.crashes[st.Name]; ok {
			if time.Since(lastCrash) < s.window {
				s.tripped[st.Name] = true
				s.emit(SupervisorEvent{
					Service: st.Name,
					Type:    EventCircuitOpen,
					Err:     fmt.Errorf("service %s crashed twice within %s", st.Name, s.window),
				})
				continue
			}
		}

		s.crashes[st.Name] = time.Now()
		s.restart(ctx, st.Name)
	}
}

// restart stops and starts a single service by name.
func (s *Supervisor) restart(ctx context.Context, name string) {
	type restartable interface {
		Stop() error
		Start(context.Context) error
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
		return // restart failed — next tick will detect it again
	}

	s.emit(SupervisorEvent{
		Service: name,
		Type:    EventServiceRestarted,
	})
}

// emit sends an event without blocking. Drops if the channel is full
// to prevent the supervision loop from stalling.
func (s *Supervisor) emit(e SupervisorEvent) {
	select {
	case s.events <- e:
	default:
	}
}
