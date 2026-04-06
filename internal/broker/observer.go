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
	EventRouting        BrokerEventType = "routing"
	EventRouteDecided   BrokerEventType = "route_decided"
)

// BrokerEvent is a snapshot emitted on every meaningful state transition.
type BrokerEvent struct {
	Type       BrokerEventType
	TaskID     string
	TicketID   string
	State      task.State
	Stage      protocol.Stage
	FromStage  protocol.Stage // set on routing events
	ExitCode   int
	RetryCount int
	GateResult string // "approved", "rejected", "auto-approved"
	Timestamp  time.Time
}

// Observer receives BrokerEvent notifications via a buffered channel.
// Events are delivered non-blocking — if the channel is full, the event
// is dropped rather than blocking the broker's event loop.
type Observer struct {
	ch chan BrokerEvent
}

// NewObserver creates an Observer with a channel buffered to bufSize events.
func NewObserver(bufSize int) *Observer {
	return &Observer{ch: make(chan BrokerEvent, bufSize)}
}

// Events returns the read-only channel of broker events.
func (o *Observer) Events() <-chan BrokerEvent {
	return o.ch
}
