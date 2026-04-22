// Package pipeline provides a Bubble Tea model for visualising the pipeline
// stage progression in the TUI. It receives broker events, tracks per-stage
// state, and renders an overview or detail view.
package pipeline

import (
	"fmt"
	"strings"
	"time"

	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/engine"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/tui/chat"
)

// StageState represents the current execution state of a pipeline stage.
type StageState string

const (
	StatePending   StageState = "pending"
	StateRunning   StageState = "running"
	StateGated     StageState = "gated"
	StateCompleted StageState = "completed"
	StateFailed    StageState = "failed"
	StateAborted   StageState = "aborted"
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

// DetailFocus indicates which pane is active in the detail view.
type DetailFocus int

const (
	FocusStage DetailFocus = iota
	FocusGate
)

// RowKind distinguishes stage rows from gate rows in the overview.
type RowKind int

const (
	RowStage RowKind = iota
	RowGate
)

// Row represents a selectable item in the overview list.
type Row struct {
	Kind       RowKind
	StageIndex int // index into Model.stages
}

// StageInfo holds the runtime state of a single pipeline stage.
type StageInfo struct {
	Name          protocol.Stage
	Description   string
	State         StageState
	Iteration     int
	HasGate       bool
	GateState     GateState
	GateMode      string // "manual" or empty (default)
	StartedAt     time.Time
	FinishedAt    time.Time
	Elapsed       time.Duration
	MessageID     string
	GateMessageID string
	TaskID        string
}

// Model is the Bubble Tea model for the pipeline viewer panel.
type Model struct {
	config           engine.PipelineConfig
	stages           []StageInfo
	stageIdx         map[protocol.Stage]int
	rows             []Row // selectable items in overview
	mode             ViewMode
	cursor           int
	detail           viewport.Model
	detailStageIndex int // index into m.stages for current detail view
	detailFocus      DetailFocus
	stageContent     string // fetched or status text for stage pane
	gateContent      string // fetched or status text for gate pane
	runID            string
	ticketID         string
	nntpAddr         string
	observer         *broker.Observer
	done             chan struct{} // closed on dismiss to unblock StartListening
	width            int
	height           int
	spinner          int            // current frame index into brailleFrames
	spinnerActive    bool           // true when a spinner tick loop is in-flight
	renderer         *chat.Renderer // shared markdown renderer for detail content
	focused          bool           // true when this panel has the outer keyboard focus
	dimmed           bool           // true when an overlay is masking the workspace; trumps the "normal" (unfocused) border
	// narrow flips the overview into a space-saving rendering: the
	// "Pipeline: <ticket>  [N/M stages done]" header drops the
	// "Pipeline: <ticket>" prefix so a constrained terminal's inner
	// width is dominated by the stage list, not metadata. The progress
	// counter is kept — operators need to see progress at any width.
	// Toggled by the root TUI from the LayoutNarrow tier.
	narrow bool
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
			HasGate:     len(sc.Gates) > 0,
			GateState:   GateWaiting,
		}
		stages = append(stages, si)
		idx[name] = i
	}

	vp := viewport.New()
	vp.SoftWrap = true

	m := Model{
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
		renderer: chat.NewRenderer(80),
	}
	m.rows = m.buildRows()
	return m
}

// buildRows computes the selectable row list from the current stages.
// Each stage produces a RowStage entry, and gated stages also produce
// a RowGate entry immediately after.
func (m Model) buildRows() []Row {
	rows := make([]Row, 0, len(m.stages)*2)
	for i, s := range m.stages {
		rows = append(rows, Row{Kind: RowStage, StageIndex: i})
		if s.HasGate {
			rows = append(rows, Row{Kind: RowGate, StageIndex: i})
		}
	}
	return rows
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
	if m.renderer != nil {
		m.renderer.SetWidth(vpWidth)
	}
	return m
}

// hasRunningStages reports whether any stage is currently in the Running state.
func (m Model) hasRunningStages() bool {
	for _, s := range m.stages {
		if s.State == StateRunning {
			return true
		}
	}
	return false
}

// Init returns commands to start listening for broker events and ticking the
// elapsed timers.
func (m Model) Init() tea.Cmd {
	// Only start the elapsed-timer tick and broker listener at init.
	// The spinner tick is demand-driven: it starts when a stage enters
	// StateRunning and stops when no stages are running.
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

		var s *StageInfo
		if msg.Event.Type == broker.EventStageStarted {
			s = m.findOrInsertStage(msg.Event)
			// findOrInsertStage returns nil when the event targets a stage
			// that isn't in the pipeline config (malformed or out-of-config
			// event). Previous behavior ignored unknown stages; preserve
			// that by skipping the event rather than panicking on a nil
			// dereference below.
			if s == nil {
				return m, StartListening(m.observer, m.done)
			}
		} else {
			idx, ok := m.stageIdx[msg.Event.Stage]
			if !ok {
				return m, StartListening(m.observer, m.done)
			}
			s = &m.stages[idx]
		}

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
			s.GateMode = msg.Event.GateMode
			if msg.Event.GateMessageID != "" {
				s.GateMessageID = msg.Event.GateMessageID
			}
		case broker.EventGateApproved:
			s.State = StateCompleted
			s.GateState = GateApproved
			// Only update GateMode when the event carries it — the broker
			// doesn't populate GateMode on Approved/Rejected events today,
			// so an unconditional assignment would clobber the "manual"
			// mode set by EventGateStarted.
			if msg.Event.GateMode != "" {
				s.GateMode = msg.Event.GateMode
			}
			if msg.Event.GateMessageID != "" {
				s.GateMessageID = msg.Event.GateMessageID
			}
		case broker.EventGateRejected:
			s.GateState = GateRejected
			if msg.Event.GateMode != "" {
				s.GateMode = msg.Event.GateMode
			}
			if msg.Event.GateMessageID != "" {
				s.GateMessageID = msg.Event.GateMessageID
			}
		case broker.EventTaskCancelled:
			s.State = StateAborted
			s.FinishedAt = msg.Event.Timestamp
			if !s.StartedAt.IsZero() {
				s.Elapsed = s.FinishedAt.Sub(s.StartedAt)
			}
		case broker.EventTaskCompleted, broker.EventTaskFailed,
			broker.EventRouting, broker.EventRouteDecided:
			// No stage state change needed.
		}

		cmds := []tea.Cmd{StartListening(m.observer, m.done)}
		// Start the spinner tick loop if a stage just entered running
		// and no spinner loop is already in-flight.
		if s.State == StateRunning && !m.spinnerActive {
			m.spinnerActive = true
			cmds = append(cmds, spinnerTickCmd())
		}
		return m, tea.Batch(cmds...)

	case SpinnerTickMsg:
		if m.hasRunningStages() {
			m.spinner = (m.spinner + 1) % len(brailleFrames)
			return m, spinnerTickCmd()
		}
		// No running stages — stop the spinner tick loop.
		m.spinnerActive = false
		return m, nil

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
		if m.mode != ViewDetail {
			return m, nil
		}
		// Defensive bounds check: findOrInsertStage is supposed to repair
		// detailStageIndex whenever it mutates m.stages, but a stale fetch
		// that arrives between mode flips (or a future mutation path that
		// forgets to call the repair) must not be allowed to panic here.
		if m.detailStageIndex < 0 || m.detailStageIndex >= len(m.stages) {
			return m, nil
		}
		si := m.stages[m.detailStageIndex]
		if msg.MessageID != si.MessageID && msg.MessageID != si.GateMessageID {
			return m, nil
		}

		var content string
		if msg.Err != nil {
			// NNTP 430 = "no such article" — gate article may not exist
			// yet (pre-generated ID before reviewer posts output).
			if msg.IsGate && strings.Contains(msg.Err.Error(), "430") {
				content = "No gate output yet"
			} else {
				content = fmt.Sprintf("Error: %v", msg.Err)
			}
		} else {
			// Render article body as styled markdown for visual consistency
			// with coordinator messages in the chat panel.
			if m.renderer != nil {
				content = m.renderer.RenderMarkdown(msg.Article.Body)
			} else {
				content = msg.Article.Body
			}
		}

		if msg.IsGate {
			m.gateContent = content
			if m.detailFocus == FocusGate {
				m.detail.SetContent(content)
				m.detail.GotoTop()
			}
		} else {
			m.stageContent = content
			if m.detailFocus == FocusStage {
				m.detail.SetContent(content)
				m.detail.GotoTop()
			}
		}
		return m, nil

	case tea.KeyPressMsg:
		// Direct actions for manual gates. Only active when a manual gate
		// is waiting.
		switch msg.String() {
		case "a", "r":
			for _, s := range m.stages {
				if s.State == StateGated && s.GateState == GateWaiting && s.GateMode == "manual" {
					if msg.String() == "a" {
						return m, func() tea.Msg { return GateApproveMsg{} }
					}
					return m, func() tea.Msg { return GateRejectMsg{} }
				}
			}
		}

		switch m.mode {
		case ViewOverview:
			switch msg.String() {
			case "j", "down":
				if m.cursor < len(m.rows)-1 {
					m.cursor++
				}
			case "k", "up":
				if m.cursor > 0 {
					m.cursor--
				}
			case "enter":
				if m.cursor < len(m.rows) {
					row := m.rows[m.cursor]
					s := m.stages[row.StageIndex]
					return m.enterDetail(row, s)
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
			case "left", "h":
				if m.detailFocus == FocusGate {
					return m.switchDetailFocus()
				}
			case "right", "l":
				if m.detailFocus == FocusStage {
					return m.switchDetailFocus()
				}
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

// enterDetail transitions from overview into the detail view for the given row.
// It fetches both stage and gate articles when available.
func (m Model) enterDetail(row Row, s StageInfo) (Model, tea.Cmd) {
	m.detailStageIndex = row.StageIndex

	// Determine initial content and focus.
	m.stageContent = ""
	m.gateContent = ""

	var cmds []tea.Cmd

	if s.MessageID != "" {
		m.stageContent = "Loading\u2026"
		cmds = append(cmds, fetchArticleCmd(m.nntpAddr, s.MessageID, s.Name, false))
	}

	if s.HasGate && s.GateMessageID != "" {
		m.gateContent = "Loading\u2026"
		cmds = append(cmds, fetchArticleCmd(m.nntpAddr, s.GateMessageID, s.Name, true))
	} else if s.HasGate {
		m.gateContent = "No gate output yet"
	}

	// Set focus based on which row was selected.
	if row.Kind == RowGate {
		m.detailFocus = FocusGate
	} else {
		m.detailFocus = FocusStage
	}

	// Determine what to show initially in the viewport.
	switch m.detailFocus {
	case FocusGate:
		if m.gateContent != "" {
			m.detail.SetContent(m.gateContent)
		} else {
			m.detail.SetContent("No gate output yet")
		}
	default:
		if m.stageContent != "" {
			m.detail.SetContent(m.stageContent)
		} else {
			m.detail.SetContent("No stage output yet")
		}
	}

	// Don't enter detail if there's nothing to show at all.
	if s.MessageID == "" && (s.GateMessageID == "" && !s.HasGate) {
		return m, nil
	}

	m.mode = ViewDetail
	m.detail.GotoTop()

	if len(cmds) == 0 {
		return m, nil
	}
	return m, tea.Batch(cmds...)
}

// switchDetailFocus toggles between stage and gate panes in the detail view.
// Only applicable for gated stages.
func (m Model) switchDetailFocus() (Model, tea.Cmd) {
	// Defensive bounds check mirroring renderDetail — the arrow/vim keys
	// are gated on m.mode == ViewDetail and findOrInsertStage keeps the
	// index repaired, but a stale handler firing in between should no-op
	// rather than panic.
	if m.detailStageIndex < 0 || m.detailStageIndex >= len(m.stages) {
		return m, nil
	}
	si := m.stages[m.detailStageIndex]
	if !si.HasGate {
		return m, nil
	}

	if m.detailFocus == FocusStage {
		m.detailFocus = FocusGate
		if m.gateContent != "" {
			m.detail.SetContent(m.gateContent)
		} else {
			m.detail.SetContent("No gate output yet")
		}
	} else {
		m.detailFocus = FocusStage
		if m.stageContent != "" {
			m.detail.SetContent(m.stageContent)
		} else {
			m.detail.SetContent("No stage output yet")
		}
	}
	m.detail.GotoTop()
	return m, nil
}

// Finished returns true if the pipeline has started (at least one stage
// moved past pending) and no stages are currently active.
//
// A stage is "active" (keeps Finished() returning false) if:
//   - State == StateRunning, or
//   - State == StateGated AND GateState == GateWaiting.
//
// A StateGated stage whose gate has already been approved or rejected is
// terminal for that iteration. Approved gates transition to StateCompleted
// in the EventGateApproved handler, but rejected gates are intentionally
// retained in StateGated so the historical row keeps its "this iteration
// was gated" affordance in the overview even after the retry iteration is
// inserted. Without the GateWaiting discriminator here, a rejected-gate
// retry path would leave Finished() returning false forever — no end-state
// could ever be reached once a gate was rejected.
//
// ManualGateActive and ActiveGatedStage already use the same
// StateGated+GateWaiting discriminator, so this keeps the "is anything
// still pending a decision" contract consistent across the three call
// sites.
func (m Model) Finished() bool {
	started := false
	for _, s := range m.stages {
		if s.State == StateRunning {
			return false
		}
		if s.State == StateGated && s.GateState == GateWaiting {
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

// NNTPAddr returns the NNTP server address the pipeline is using so callers
// that need to post feedback articles (e.g. the root TUI's /changes handler)
// don't have to thread the address through PipelineRun a second time.
func (m *Model) NNTPAddr() string { return m.nntpAddr }

// ManualGateActive returns true if any stage is currently gated with a
// manual gate in the waiting state.
func (m Model) ManualGateActive() bool {
	for _, s := range m.stages {
		if s.State == StateGated && s.GateState == GateWaiting && s.GateMode == "manual" {
			return true
		}
	}
	return false
}

// ActiveGatedStage returns a copy of the stage that is currently awaiting a
// manual gate decision, along with ok=true. Returns a zero-valued StageInfo
// and ok=false when no manual gate is waiting — callers must branch on ok
// before reading the StageInfo fields.
//
// This is the lookup backing the /changes command: the root TUI needs the
// pre-generated GateMessageID (to post the feedback article into the
// reviewer's slot) and the stage result MessageID (to thread the feedback
// under the output being rejected). Returning a StageInfo keeps that
// coupling in one place so callers can't drift out of sync with the
// pipeline's own record of what's gated.
func (m Model) ActiveGatedStage() (StageInfo, bool) {
	for _, s := range m.stages {
		if s.State == StateGated && s.GateState == GateWaiting && s.GateMode == "manual" {
			return s, true
		}
	}
	return StageInfo{}, false
}

// SetFocus toggles the panel's focus state so the next View uses the focused
// or muted border. Returns the updated model for call-site chaining.
func (m Model) SetFocus(focused bool) Model {
	m.focused = focused
	return m
}

// Focused reports whether the panel currently owns the outer keyboard focus.
// Exposed for tests and for the root TUI to reconcile focus transitions.
func (m Model) Focused() bool { return m.focused }

// SetDimmed toggles the panel's dim state so the next View() picks the
// subordinate border treatment when an overlay is masking the workspace.
// Mirrors the pattern on chat.Model and events.Model. The dim flag only
// affects rendering while the panel is unfocused — focused panels always
// render PanelFocusedBorderStyle. Returns the updated model for
// call-site chaining alongside SetFocus / SetSize.
func (m Model) SetDimmed(dimmed bool) Model {
	m.dimmed = dimmed
	return m
}

// Dimmed reports whether the panel is currently rendering with the dim
// treatment. Exposed for tests that need to verify overlay transitions
// without inspecting ANSI escape codes from View().
func (m Model) Dimmed() bool { return m.dimmed }

// SetNarrow toggles the narrow-mode overview rendering. When true, the
// "Pipeline: <ticket>  [N/M stages done]" header collapses to just the
// progress counter so a constrained terminal can prioritise the stage
// list itself. Returns the updated model for call-site chaining
// alongside SetFocus / SetSize / SetDimmed.
func (m Model) SetNarrow(narrow bool) Model {
	m.narrow = narrow
	return m
}

// Narrow reports whether the panel is currently rendering with the
// narrow header. Exposed for tests that need to verify the toggle without
// inspecting ANSI escape codes from View().
func (m Model) Narrow() bool { return m.narrow }

// RecommendedWidth returns the smallest panel width (including the two
// border columns) at which every visible overview row renders without
// truncation of the stage label, status indicator, or elapsed time.
// The auto-sizing trigger in the root TUI uses this to pick a splitRatio
// that gives the pipeline panel exactly the room it needs and no more —
// chat then expands into the residual width.
//
// The calculation walks the full row set (stage rows + gate rows + the
// header line) and takes the max natural width. We don't subtract for
// dot-leader compression: a panel sized to RecommendedWidth has at least
// one column of dots between label and right side, which is the minimum
// legible separator.
//
// Returns 0 when there are no rows yet (no pipeline started); callers
// fall back to the default split in that case.
func (m Model) RecommendedWidth() int {
	if len(m.rows) == 0 {
		return 0
	}

	// Header line baseline: " Pipeline: <ticket>  [N/M stages done]".
	// Computed even in narrow mode so the recommendation reflects the
	// panel's full-width potential — narrow rendering is a render-time
	// choice, not a sizing constraint. Width arithmetic uses ANSI-aware
	// helpers so embedded styles in completionRatio() don't inflate the
	// count.
	header := fmt.Sprintf(" Pipeline: %s  %s", m.ticketID, m.completionRatio())
	maxRow := lipgloss.Width(header)

	iterCounts := m.iterationCounts()

	// Build a worst-case spinner string so running stages don't under-
	// recommend during a frame where spinnerChar is empty (e.g. when
	// invoked from a test or before the first SpinnerTick lands).
	spinnerChar := "⏱" // stopwatch — same width category as Braille frames

	for _, row := range m.rows {
		si := m.stages[row.StageIndex]
		if row.Kind == RowStage {
			name := string(si.Name)
			if iterCounts[si.Name] > 1 && si.Iteration > 0 {
				name = fmt.Sprintf("%s (%d)", name, si.Iteration)
			}
			icon := stageIcon(si.State, spinnerChar)
			status := stageStatus(si.State)
			elapsed := formatDuration(si.Elapsed)
			right := ""
			if elapsed != "" {
				right = status + "  " + elapsed
			} else if si.State != StatePending {
				right = status
			}
			// Mirror renderOverview's exact row structure so the
			// recommendation is the smallest non-truncating width:
			//   prefix = "  " + icon + " "      (always)
			//   name                              (always)
			// and only when right is non-empty:
			//   " " + dots(>=1) + " " + right
			// An earlier version unconditionally added the dot-leader
			// columns even when renderOverview omits them (pending
			// stage with no status/elapsed), which over-recommended
			// and made the Alt+r auto-size shrink chat more than it
			// needed to.
			rowW := 2 + lipgloss.Width(icon) + 1 + lipgloss.Width(name)
			if right != "" {
				rowW += 1 + 1 + 1 + lipgloss.Width(right)
			}
			if rowW > maxRow {
				maxRow = rowW
			}
		} else {
			// Gate row layout: "  " + "  ├─ gate: " + state + " " + icon.
			text := fmt.Sprintf("  ├─ gate: %s %s", si.GateState, gateIcon(si.GateState, si.GateMode))
			rowW := 2 + lipgloss.Width(text)
			if rowW > maxRow {
				maxRow = rowW
			}
		}
	}

	// Add the panel's two border columns. The caller compares against
	// total terminal width to derive a split ratio.
	return maxRow + 2
}

// findOrInsertStage finds an existing pending stage for the given event or
// inserts a new iteration if the stage has already run. Returns a pointer
// to the StageInfo entry to be updated by the caller, or nil if the event
// targets a stage that is not in the pipeline config (the caller must skip
// the event in that case).
func (m *Model) findOrInsertStage(e broker.BrokerEvent) *StageInfo {
	// Reject events for stages not present in the pipeline config before
	// mutating any state. This matches the previous behavior of ignoring
	// unknown stages via stageIdx lookup misses.
	sc, ok := m.config.Stages[e.Stage]
	if !ok {
		return nil
	}

	// Compute the iteration number from observed history rather than
	// e.RetryCount. The broker's EventStageStarted does not populate
	// RetryCount (see broker.go:1242 — it's only set on EventGateRejected
	// and a couple of terminal events), so relying on it here would
	// stamp every start as Iteration=1 and render duplicate "(1)"
	// labels on real retries. Counting prior non-pending entries for
	// this stage name is authoritative: it reflects what the UI has
	// observed, independent of which broker events happen to carry
	// the counter.
	iteration := 1
	for _, existing := range m.stages {
		if existing.Name == e.Stage && existing.State != StatePending {
			iteration++
		}
	}

	// Find the first pending stage in the current list.
	firstPendingIdx := -1
	for i, s := range m.stages {
		if s.State == StatePending {
			firstPendingIdx = i
			break
		}
	}

	// If the event matches the very next pending stage, this is normal
	// forward progress. Just update it.
	if firstPendingIdx != -1 && m.stages[firstPendingIdx].Name == e.Stage {
		s := &m.stages[firstPendingIdx]
		s.Iteration = iteration
		m.stageIdx[e.Stage] = firstPendingIdx
		return s
	}

	// Otherwise, this is a loop-back or a retry of an already-started stage.
	// Capture the detail view's anchor before mutating m.stages so we can
	// re-pin (or invalidate) it against the rewritten list. The plain
	// index-into-m.stages coupling breaks as soon as we prune pending
	// placeholders below: the slice can shrink past detailStageIndex
	// (panic on next render/fetch) or slide a different stage under it
	// (silent content drift). Matching by (Name, Iteration) is stable
	// because non-pending stages carry a nonzero Iteration assigned when
	// they first ran, and pending placeholders deterministically carry
	// Iteration=0 — the same pair that will be present on the matching
	// placeholder in the rewritten list when the stage is restored.
	var detailName protocol.Stage
	var detailIteration int
	var trackDetail bool
	if m.mode == ViewDetail && m.detailStageIndex >= 0 && m.detailStageIndex < len(m.stages) {
		detailName = m.stages[m.detailStageIndex].Name
		detailIteration = m.stages[m.detailStageIndex].Iteration
		trackDetail = true
	}

	// 1. Remove all pending placeholders to refresh the upcoming plan.
	n := 0
	for _, s := range m.stages {
		if s.State != StatePending {
			m.stages[n] = s
			n++
		}
	}
	m.stages = m.stages[:n]

	// 2. Append the new iteration. Iteration was computed above from
	// observed history in m.stages; the prune above only removes
	// pending entries (iteration=0), so the count is unaffected.
	si := StageInfo{
		Name:        e.Stage,
		Description: sc.Description,
		Iteration:   iteration,
		State:       StatePending, // Will be set to Running by the caller
		HasGate:     len(sc.Gates) > 0,
		GateState:   GateWaiting,
	}
	m.stages = append(m.stages, si)

	// 3. Restore the rest of the pipeline as pending placeholders.
	found := false
	for _, name := range m.config.Order {
		if found {
			nextSc := m.config.Stages[name]
			m.stages = append(m.stages, StageInfo{
				Name:        name,
				Description: nextSc.Description,
				State:       StatePending,
				HasGate:     len(nextSc.Gates) > 0,
				GateState:   GateWaiting,
			})
		}
		if name == e.Stage {
			found = true
		}
	}

	// 4. Rebuild index and rows. The map is reset before the rebuild so
	// pruned stage names don't leave stale keys pointing at the wrong (or
	// out-of-range) slot. Two failure modes motivate this — both reachable
	// because the non-start branch in Update looks up stageIdx and then
	// dereferences m.stages[idx] without re-validating the index:
	//
	//   (1) Wrong-stage mutation. A loop-back that rewrites the list can
	//       end up with the target stage (and any restored placeholders)
	//       at the same index that a different, now-pruned stage occupied
	//       under the old layout. A stale EventStageCompleted for the
	//       pruned stage would then mutate the wrong stage — e.g., mark
	//       a fresh pending placeholder as Completed — and the UI would
	//       show invented progress for work that never ran.
	//
	//   (2) Out-of-range dereference. When pruning shrinks m.stages
	//       below the stale index, m.stages[idx] panics outright. With
	//       testModel()'s [refine, analyze, implement] config, a
	//       loop-back to implement while refine and analyze are both
	//       still pending drops the slice to a single entry, so the
	//       init-time stageIdx[analyze]=1 now addresses past the end.
	//
	// Allocating a fresh map is cheaper here than delete-ing each old
	// key; we're rewriting every entry anyway and the map stays tiny.
	m.stageIdx = make(map[protocol.Stage]int, len(m.stages))
	for i, s := range m.stages {
		m.stageIdx[s.Name] = i
	}
	m.rows = m.buildRows()

	// 5. Re-pin or invalidate the detail view. If the same (Name, Iteration)
	// pair survives the rewrite it keeps the user's drill-in anchored on
	// the conceptual row they were looking at (e.g., a pending "analyze"
	// placeholder that gets reinserted at a new index after a loop-back to
	// refine). If the pair doesn't match any stage in the rewritten list
	// — which happens when the viewed placeholder is consumed by the new
	// iteration itself, or when pruning drops the plan below the old index
	// — fall back to the overview so renderDetail and ArticleFetchedMsg
	// don't index into a stale (possibly out-of-bounds) slot.
	if trackDetail {
		newIdx := -1
		for i, s := range m.stages {
			if s.Name == detailName && s.Iteration == detailIteration {
				newIdx = i
				break
			}
		}
		if newIdx < 0 {
			m.mode = ViewOverview
			m.detailStageIndex = 0
			m.stageContent = ""
			m.gateContent = ""
		} else {
			m.detailStageIndex = newIdx
		}
	}

	// 6. Clamp the overview cursor to the rewritten rows slice. The cursor
	// indexes into m.rows, and a loop-back can shrink the row count (e.g.,
	// a loop-back to an ungated terminal stage that removes several gated
	// pending placeholders). An out-of-range cursor would silently land on
	// no row during render and, worse, dereference past the slice on the
	// next Enter keypress before the `m.cursor < len(m.rows)` guard there.
	if m.cursor >= len(m.rows) {
		if len(m.rows) == 0 {
			m.cursor = 0
		} else {
			m.cursor = len(m.rows) - 1
		}
	}

	return &m.stages[m.stageIdx[e.Stage]]
}
