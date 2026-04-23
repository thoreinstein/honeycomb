package task

import (
	"time"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// State represents a task's lifecycle state.
type State string

const (
	StateQueued       State = "queued"
	StateRunning      State = "running"
	StateGated        State = "gated"
	StateFailed       State = "failed"
	StateRouting      State = "routing"
	StatePendingMerge State = "pending_merge"
	StateCompleted    State = "completed"
	StateCancelled    State = "cancelled"
)

// Event triggers a state transition.
type Event string

const (
	EventStageStarted    Event = "stage_started"
	EventStageComplete   Event = "stage_complete"
	EventStageFailed     Event = "stage_failed"
	EventGateApproved    Event = "gate_approved"
	EventGateRejected    Event = "gate_rejected"
	EventRouteDecision   Event = "route_decision"
	EventStageRetry      Event = "stage_retry"
	EventCancel          Event = "cancel"
	EventCleanupComplete Event = "cleanup_complete"
)

// transitionKey identifies a valid state+event pair.
type transitionKey struct {
	From  State
	Event Event
}

// transitions maps valid {state, event} pairs to the resulting state.
// Side effects (stage advancement, retry count) are handled in Task.Transition.
var transitions = map[transitionKey]State{
	{StateQueued, EventStageStarted}:          StateRunning,
	{StateRunning, EventStageComplete}:        StateGated,
	{StateRunning, EventStageFailed}:          StateFailed,
	{StateGated, EventGateApproved}:           StateQueued, // or StateCompleted on final stage
	{StateGated, EventGateRejected}:           StateFailed,
	{StateGated, EventStageFailed}:            StateFailed,
	{StateGated, EventStageRetry}:             StateQueued, // gate rejected, retry same stage
	{StateGated, EventRouteDecision}:          StateRouting,
	{StateFailed, EventRouteDecision}:         StateRouting,
	{StateFailed, EventStageRetry}:            StateQueued, // retry in place, no routing
	{StateRouting, EventRouteDecision}:        StateQueued,
	{StateRouting, EventStageFailed}:          StateFailed, // rollback if routing fails
	{StatePendingMerge, EventCleanupComplete}: StateCompleted,

	// Cancellation transitions from any non-terminal state
	{StateQueued, EventCancel}:  StateCancelled,
	{StateRunning, EventCancel}: StateCancelled,
	{StateGated, EventCancel}:   StateCancelled,
	{StateRouting, EventCancel}: StateCancelled,
}

// Transition records a state change in the task history.
type Transition struct {
	From      State
	To        State
	Event     Event
	Stage     protocol.Stage
	Timestamp time.Time
}
