package broker

import (
	"context"
	"time"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// RunRecord is a snapshot of a pipeline run's current state.
type RunRecord struct {
	RunID    string
	TicketID string
	State    task.State
	Stage    protocol.Stage
	// GateIndex records which gate in the stage's serial sequence is
	// currently executing (0 = first gate, or no gate yet dispatched).
	// Persisted so a broker restart can resume a multi-gate stage at the
	// right position rather than restarting from gate 0.
	GateIndex  int
	RetryCount int
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// RunStore persists pipeline run state. Implementations must be safe
// for concurrent use from the broker event loop.
type RunStore interface {
	// Upsert creates or updates a run record.
	Upsert(ctx context.Context, record RunRecord) error

	// Active returns all runs not in a terminal state (completed/failed/cancelled).
	Active(ctx context.Context) ([]RunRecord, error)
}

// NoopRunStore discards all writes and returns empty results.
// Used in tests and when no Dolt connection is available.
type NoopRunStore struct{}

func (n *NoopRunStore) Upsert(context.Context, RunRecord) error     { return nil }
func (n *NoopRunStore) Active(context.Context) ([]RunRecord, error) { return nil, nil }
