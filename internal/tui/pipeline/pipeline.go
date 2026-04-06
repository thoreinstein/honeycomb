// Package pipeline provides a Bubble Tea model for visualising the pipeline
// stage progression in the TUI. It receives broker events, tracks per-stage
// state, and renders an overview or detail view.
package pipeline

import (
	"time"

	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/engine"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// StageState represents the current execution state of a pipeline stage.
type StageState string

const (
	StatePending   StageState = "pending"
	StateRunning   StageState = "running"
	StateGated     StageState = "gated"
	StateCompleted StageState = "completed"
	StateFailed    StageState = "failed"
)

// GateState represents the approval state of a review gate.
type GateState string

const (
	GateWaiting  GateState = "waiting"
	GateApproved GateState = "approved"
	GateRejected GateState = "rejected"
)

// ViewMode selects between the overview list and the detail drill-in.
type ViewMode int

const (
	ViewOverview ViewMode = iota
	ViewDetail
)

// StageInfo holds the runtime state of a single pipeline stage.
type StageInfo struct {
	Name        protocol.Stage
	Description string
	State       StageState
	HasGate     bool
	GateState   GateState
	StartedAt   time.Time
	FinishedAt  time.Time
	Elapsed     time.Duration
	MessageID   string
	TaskID      string
}

// Model is the Bubble Tea model for the pipeline viewer panel.
type Model struct {
	config      engine.PipelineConfig
	stages      []StageInfo
	stageIdx    map[protocol.Stage]int
	mode        ViewMode
	cursor      int
	detail      viewport.Model
	detailStage protocol.Stage //nolint:unused // wired in Phase 7 detail view
	runID       string
	ticketID    string
	nntpAddr    string
	observer    *broker.Observer
	width       int
	height      int
}

// New creates a pipeline Model from a resolved pipeline config and run context.
// Stages are initialised in topological order with state Pending and gates in
// the Waiting state.
func New(cfg engine.PipelineConfig, runID, ticketID, nntpAddr string, obs *broker.Observer) Model {
	stages := make([]StageInfo, 0, len(cfg.Order))
	idx := make(map[protocol.Stage]int, len(cfg.Order))

	for i, name := range cfg.Order {
		sc := cfg.Stages[name]
		si := StageInfo{
			Name:        name,
			Description: sc.Description,
			State:       StatePending,
			HasGate:     sc.Gate != nil,
			GateState:   GateWaiting,
		}
		stages = append(stages, si)
		idx[name] = i
	}

	vp := viewport.New()
	vp.SoftWrap = true

	return Model{
		config:   cfg,
		stages:   stages,
		stageIdx: idx,
		mode:     ViewOverview,
		cursor:   0,
		detail:   vp,
		runID:    runID,
		ticketID: ticketID,
		nntpAddr: nntpAddr,
		observer: obs,
	}
}

// SetSize updates the model dimensions and recalculates the detail viewport.
func (m Model) SetSize(w, h int) Model {
	m.width = w
	m.height = h
	m.detail.SetWidth(w)
	m.detail.SetHeight(h)
	return m
}

// Init returns commands to start listening for broker events and ticking the
// elapsed timers.
func (m Model) Init() tea.Cmd {
	return tea.Batch(StartListening(m.observer), tickCmd())
}

// Update processes incoming messages. Stubbed for Phase 5 — Phase 7 fills in
// the real event-handling logic.
func (m Model) Update(_ tea.Msg) (Model, tea.Cmd) {
	return m, nil
}

// View renders the pipeline viewer, delegating to the overview or detail
// renderer based on the current view mode.
func (m Model) View() string {
	switch m.mode {
	case ViewDetail:
		return m.renderDetail()
	default:
		return m.renderOverview()
	}
}
