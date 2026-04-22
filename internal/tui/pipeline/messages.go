package pipeline

import (
	"time"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/engine"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// BrokerEventMsg wraps a broker event for the Bubble Tea message bus.
type BrokerEventMsg struct {
	Event broker.BrokerEvent
}

// TickMsg fires every second to update elapsed timers on running stages.
type TickMsg struct {
	Time time.Time
}

// ArticleFetchedMsg carries the result of an NNTP article fetch for drill-in.
type ArticleFetchedMsg struct {
	Stage     protocol.Stage
	MessageID string
	Article   protocol.Article
	Err       error
	IsGate    bool // true when this fetch is for a gate review article
}

// SpinnerTickMsg fires every 100ms to advance the Braille spinner on active stages.
type SpinnerTickMsg struct {
	Time time.Time
}

// PipelineStartMsg tells the root model to show the pipeline panel.
type PipelineStartMsg struct {
	Config   engine.PipelineConfig
	Observer *broker.Observer
	RunID    string
	TicketID string
	NNTPAddr string
}

// PipelineDismissMsg tells the root model to hide the pipeline panel.
type PipelineDismissMsg struct{}

// GateApproveMsg triggers an immediate approval of a manual gate.
type GateApproveMsg struct{}

// GateRejectMsg triggers an immediate rejection of a manual gate.
type GateRejectMsg struct{}
