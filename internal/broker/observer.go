package broker

import (
	"time"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// BrokerEventType identifies the kind of state transition.
type BrokerEventType string

const (
	EventStageStarted   BrokerEventType = "stage_started"
	EventStageCompleted BrokerEventType = "stage_completed"
	EventStageFailed    BrokerEventType = "stage_failed"
	EventGateStarted    BrokerEventType = "gate_started"
	EventGateApproved   BrokerEventType = "gate_approved"
	EventGateRejected   BrokerEventType = "gate_rejected"
	EventTaskCompleted  BrokerEventType = "task_completed"
	EventTaskFailed     BrokerEventType = "task_failed"
	EventTaskCancelled  BrokerEventType = "task_cancelled"
	EventRouting        BrokerEventType = "routing"
	EventRouteDecided   BrokerEventType = "route_decided"
)

// BrokerEvent is a snapshot emitted on every meaningful state transition.
type BrokerEvent struct {
	Type      BrokerEventType
	TaskID    string
	TicketID  string
	State     task.State
	Stage     protocol.Stage
	FromStage protocol.Stage // set on routing events
	// GateIndex is the 0-based current gate index for the task within its
	// stage's serial gate sequence. It may also be set on non-gate events
	// like EventTaskCancelled when a task is cancelled mid gate-chain.
	GateIndex     int
	ExitCode      int
	RetryCount    int
	GateMode      string // "manual" or empty (default)
	GateResult    string // "approved", "rejected", "auto-approved"
	MessageID     string // NNTP message-ID of the stage result article
	GateMessageID string // NNTP message-ID of the gate review article
	Timestamp     time.Time
}

// Observer receives BrokerEvent notifications via a buffered channel.
// Events are delivered non-blocking — if the channel is full, the event
// is dropped rather than blocking the broker's event loop.
type Observer struct {
	ch chan BrokerEvent
}

// NewObserver creates an Observer with a channel buffered to bufSize events.
// Values below 1 are coerced to 1 to avoid negative-capacity panics and
// ensure non-blocking sends in emit() have at least one slot.
func NewObserver(bufSize int) *Observer {
	if bufSize < 1 {
		bufSize = 1
	}
	return &Observer{ch: make(chan BrokerEvent, bufSize)}
}

// Events returns the read-only channel of broker events.
func (o *Observer) Events() <-chan BrokerEvent {
	return o.ch
}
