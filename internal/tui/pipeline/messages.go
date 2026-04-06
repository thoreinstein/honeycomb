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
	Stage   protocol.Stage
	Article protocol.Article
	Err     error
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
