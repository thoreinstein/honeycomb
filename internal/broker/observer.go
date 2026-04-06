package broker

import (
	"time"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// EventType identifies the kind of broker event.
type EventType string

const (
	EventStageStarted  EventType = "stage_started"
	EventStageComplete EventType = "stage_complete"
	EventStageFailed   EventType = "stage_failed"
	EventGateStarted   EventType = "gate_started"
	EventGateApproved  EventType = "gate_approved"
	EventGateRejected  EventType = "gate_rejected"
	EventTaskCompleted EventType = "task_completed"
)

// BrokerEvent is a point-in-time snapshot of a task state change.
type BrokerEvent struct {
	Type      EventType
	TaskID    string
	TicketID  string
	State     task.State
	Stage     protocol.Stage
	Timestamp time.Time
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
