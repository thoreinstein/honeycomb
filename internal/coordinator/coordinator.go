package coordinator

import (
	"context"
	"errors"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// ErrNoCoordinator is returned by NoopCoordinator when no LLM coordinator is configured.
var ErrNoCoordinator = errors.New("no coordinator configured")

// RoutingRequest carries the context a Coordinator needs to decide where to route after a stage failure.
type RoutingRequest struct {
	TaskID      string
	TicketID    string
	FailedStage protocol.Stage
	ExitCode    int
	Stages      []protocol.Stage
	RetryCount  int
}

// RoutingDecision is the coordinator's verdict on where to route the task next.
type RoutingDecision struct {
	TargetStage protocol.Stage `json:"target_stage"`
	Reasoning   string         `json:"reasoning"`
}

// Coordinator is called by the broker when a stage fails and deterministic routing rules
// do not produce a match. The implementation may invoke an LLM or apply other logic.
type Coordinator interface {
	Route(ctx context.Context, req RoutingRequest) (RoutingDecision, error)
}

// NoopCoordinator is the default when no LLM coordinator is configured.
// It always returns ErrNoCoordinator so the broker knows to apply its fallback behavior.
type NoopCoordinator struct{}

func (n *NoopCoordinator) Route(_ context.Context, _ RoutingRequest) (RoutingDecision, error) {
	return RoutingDecision{}, ErrNoCoordinator
}
