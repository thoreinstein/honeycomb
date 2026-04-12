// Package pipeline provides a Bubble Tea model for visualising the pipeline
// stage progression in the TUI. It receives broker events, tracks per-stage
// state, and renders an overview or detail view.
package pipeline

import (
	"fmt"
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
	detailStage protocol.Stage
	runID       string
	ticketID    string
	nntpAddr    string
	observer    *broker.Observer
	done        chan struct{} // closed on dismiss to unblock StartListening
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
		done:     make(chan struct{}),
	}
}

// Close signals the listener goroutine to stop. Safe to call multiple times.
func (m Model) Close() {
	select {
	case <-m.done:
		// already closed
	default:
		close(m.done)
	}
}

// detailHeaderLines is the number of lines consumed by the detail view header
// (stage name + hint + blank line) before the viewport content.
const detailHeaderLines = 3

// SetSize updates the model dimensions and recalculates the detail viewport.
func (m Model) SetSize(w, h int) Model {
	m.width = w
	m.height = h
	// Border consumes 2 rows/cols; the detail header consumes additional lines.
	const borderH = 2
	vpWidth := w - borderH
	if vpWidth < 1 {
		vpWidth = 1
	}
	m.detail.SetWidth(vpWidth)
	vpHeight := h - borderH - detailHeaderLines
	if vpHeight < 1 {
		vpHeight = 1
	}
	m.detail.SetHeight(vpHeight)
	return m
}

// Init returns commands to start listening for broker events and ticking the
// elapsed timers.
func (m Model) Init() tea.Cmd {
	return tea.Batch(StartListening(m.observer, m.done), tickCmd())
}

// Update processes incoming messages — broker events drive the stage state
// machine, ticks update elapsed timers, and keyboard input handles navigation.
func (m Model) Update(msg tea.Msg) (Model, tea.Cmd) {
	switch msg := msg.(type) {

	case BrokerEventMsg:
		// Ignore events for other tickets.
		if msg.Event.TicketID != "" && msg.Event.TicketID != m.ticketID {
			return m, StartListening(m.observer, m.done)
		}
		idx, ok := m.stageIdx[msg.Event.Stage]
		if !ok {
			return m, StartListening(m.observer, m.done)
		}
		s := &m.stages[idx]

		switch msg.Event.Type {
		case broker.EventStageStarted:
			s.State = StateRunning
			s.StartedAt = msg.Event.Timestamp
			s.TaskID = msg.Event.TaskID
		case broker.EventStageCompleted:
			s.State = StateCompleted
			s.FinishedAt = msg.Event.Timestamp
			if !s.StartedAt.IsZero() {
				s.Elapsed = s.FinishedAt.Sub(s.StartedAt)
			}
			s.MessageID = msg.Event.MessageID
		case broker.EventStageFailed:
			s.State = StateFailed
			s.FinishedAt = msg.Event.Timestamp
			if !s.StartedAt.IsZero() {
				s.Elapsed = s.FinishedAt.Sub(s.StartedAt)
			}
			s.MessageID = msg.Event.MessageID
		case broker.EventGateStarted:
			s.State = StateGated
			s.GateState = GateWaiting
		case broker.EventGateApproved:
			s.State = StateCompleted
			s.GateState = GateApproved
		case broker.EventGateRejected:
			s.GateState = GateRejected
		case broker.EventTaskCompleted, broker.EventTaskFailed,
			broker.EventRouting, broker.EventRouteDecided:
			// No stage state change needed.
		}

		return m, StartListening(m.observer, m.done)

	case TickMsg:
		for i := range m.stages {
			if m.stages[i].State == StateRunning && !m.stages[i].StartedAt.IsZero() {
				m.stages[i].Elapsed = msg.Time.Sub(m.stages[i].StartedAt)
			}
		}
		return m, tickCmd()

	case ArticleFetchedMsg:
		// Ignore stale fetch results if user navigated away or drilled into
		// a different stage while the fetch was in-flight.
		if m.mode != ViewDetail || msg.Stage != m.detailStage {
			return m, nil
		}
		if msg.Err != nil {
			m.detail.SetContent(fmt.Sprintf("Error: %v", msg.Err))
		} else {
			m.detail.SetContent(msg.Article.Body)
		}
		m.detail.GotoTop()
		return m, nil

	case tea.KeyPressMsg:
		switch m.mode {
		case ViewOverview:
			switch msg.String() {
			case "j", "down":
				if m.cursor < len(m.stages)-1 {
					m.cursor++
				}
			case "k", "up":
				if m.cursor > 0 {
					m.cursor--
				}
			case "enter":
				if m.cursor < len(m.stages) && m.stages[m.cursor].MessageID != "" {
					m.mode = ViewDetail
					m.detailStage = m.stages[m.cursor].Name
					m.detail.SetContent("Loading\u2026")
					m.detail.GotoTop()
					return m, fetchArticleCmd(m.nntpAddr, m.stages[m.cursor].MessageID, m.stages[m.cursor].Name)
				}
			case "esc":
				if !m.Finished() {
					return m, nil
				}
				return m, func() tea.Msg { return PipelineDismissMsg{} }
			}

		case ViewDetail:
			switch msg.String() {
			case "esc":
				m.mode = ViewOverview
				return m, nil
			case "j", "down", "k", "up":
				var cmd tea.Cmd
				m.detail, cmd = m.detail.Update(msg)
				return m, cmd
			case "g":
				m.detail.GotoTop()
			case "G":
				m.detail.GotoBottom()
			}
		}
	}

	return m, nil
}

// Finished returns true if the pipeline has started (at least one stage
// moved past pending) and no stages are currently Running or Gated.
func (m Model) Finished() bool {
	started := false
	for _, s := range m.stages {
		if s.State == StateRunning || s.State == StateGated {
			return false
		}
		if s.State != StatePending {
			started = true
		}
	}
	return started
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

// PipelineStageStatus is a snapshot of a stage's state for external consumers.
type PipelineStageStatus struct {
	Name  string
	State string
}

// StageStatuses returns the current state of all pipeline stages.
func (m *Model) StageStatuses() []PipelineStageStatus {
	result := make([]PipelineStageStatus, 0, len(m.stages))
	for _, s := range m.stages {
		result = append(result, PipelineStageStatus{
			Name:  string(s.Name),
			State: string(s.State),
		})
	}
	return result
}

// TaskID returns the pipeline's task/run ID.
func (m *Model) TaskID() string { return m.runID }

// TicketID returns the pipeline's ticket ID.
func (m *Model) TicketID() string { return m.ticketID }
