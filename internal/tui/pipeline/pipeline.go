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
	// RowPR identifies the synthetic post-pipeline pseudo-stage row that
	// tracks PR lifecycle (push → open → triage → apply/reply → merge /
	// close). The row is independent of m.stages — it draws from
	// Model.pr — so its StageIndex is unused for routing/render lookups
	// (rendering reads m.pr directly).
	RowPR
)

// Row represents a selectable item in the overview list.
type Row struct {
	Kind       RowKind
	StageIndex int // index into Model.stages (unused for RowPR)
}

// PRSubstate is the lifecycle phase the synthetic PR pseudo-stage is in.
// The state machine starts at PRStatePushed when EventPRPushed fires after
// a successful compound stage and terminates at one of three end states:
// PRStateMerged (success), PRStateClosed (un-merged close), or
// PRStateOpenFailed (push or `gh pr create` failure). Intermediate states
// (PRStateOpened, PRStateTriaging, PRStateApplying, PRStateReplying) cycle
// as the PR Comments Agent processes reviewer feedback — applying and
// replying disambiguate from a single EventDispatchSucceeded by reading
// the event's TriageAction field.
type PRSubstate string

const (
	PRStatePushed     PRSubstate = "pushed"
	PRStateOpened     PRSubstate = "opened"
	PRStateTriaging   PRSubstate = "triaging"
	PRStateApplying   PRSubstate = "applying"
	PRStateReplying   PRSubstate = "replying"
	PRStateMerged     PRSubstate = "merged"
	PRStateClosed     PRSubstate = "closed"
	PRStateOpenFailed PRSubstate = "open-failed"
)

// IsTerminal reports whether this PR substate represents a terminal
// outcome — merged, closed, or failed-to-open. Centralised so the state
// machine can refuse to overwrite a terminal with a delayed activity
// event (e.g., a poller tick that lands after the PR was already merged).
func (s PRSubstate) IsTerminal() bool {
	switch s {
	case PRStateMerged, PRStateClosed, PRStateOpenFailed:
		return true
	}
	return false
}

// canReopen reports whether a PR-lifecycle event is permitted to flip
// the row out of a terminal substate. The broker contract reopens
// closed PRs (EventPRReopened on closed -> open transitions, and
// EventPROpened on baseline reset of a previously-closed run) but
// never resurrects merged or open-failed PRs. Centralised so
// applyPREvent and any future call site share one definition of the
// terminal-lock escape.
func canReopen(sub PRSubstate, t broker.BrokerEventType) bool {
	if sub != PRStateClosed {
		return false
	}
	return t == broker.EventPRReopened || t == broker.EventPROpened
}

// PRPanelState holds the state of the synthetic PR pseudo-stage rendered
// after the configured pipeline stages. Lifetime: nil before the first PR
// event lands (or the run is hydrated with an existing PRState); non-nil
// from then on for the duration of the run. A terminal substate freezes
// Elapsed so the duration column reads as the total wall time the PR
// activity took rather than ticking forever.
type PRPanelState struct {
	Substate   PRSubstate
	PRNumber   int
	Branch     string
	StartedAt  time.Time
	UpdatedAt  time.Time
	Elapsed    time.Duration
	BatchCount int // populated while Substate == PRStateApplying; "applying (N/M)" goes here
	BatchTotal int // populated while Substate == PRStateApplying
	// FailureReason carries the human-readable diagnostic for
	// PRStateOpenFailed so the renderer can surface "open-failed: gh exit
	// 1" without the operator having to flip to logs. Empty in every
	// non-failure substate.
	FailureReason string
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
	config   engine.PipelineConfig
	stages   []StageInfo
	stageIdx map[protocol.Stage]int
	rows     []Row // selectable items in overview
	mode     ViewMode
	cursor   int
	// overview wraps the scrollable stage list so the panel never grows
	// past its allotted m.height when the row count exceeds the visible
	// budget. The header (" Pipeline: <ticket> [N/M stages done]") and the
	// horizontal separator under it are rendered outside the viewport so
	// they always remain visible; only the body scrolls. SoftWrap is left
	// at the default false because every overview row is pre-formatted to
	// the panel's inner width — wrapping would push status / elapsed onto
	// a phantom second line and break the dot-leader alignment.
	overview         viewport.Model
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
	// pr tracks the synthetic post-pipeline PR pseudo-stage. Nil until
	// the first PR-related event lands (or HydratePRState is called from
	// the root TUI with a non-zero RunStore PRState); non-nil from then
	// on. See PRPanelState for the substate machine.
	pr *PRPanelState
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

	// The overview viewport wraps the scrollable stage list. SoftWrap is
	// disabled because rows are pre-sized to fit innerWidth — wrapping
	// would push status indicators onto a phantom second row.
	ov := viewport.New()

	m := Model{
		config:   cfg,
		stages:   stages,
		stageIdx: idx,
		mode:     ViewOverview,
		cursor:   0,
		overview: ov,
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
// a RowGate entry immediately after. A non-nil m.pr appends a single
// trailing RowPR entry that renders the synthetic post-pipeline PR
// pseudo-stage. StageIndex on the PR row is unused — the renderer reads
// m.pr directly — so it is left at 0 for layout purposes.
func (m Model) buildRows() []Row {
	rows := make([]Row, 0, len(m.stages)*2+1)
	for i, s := range m.stages {
		rows = append(rows, Row{Kind: RowStage, StageIndex: i})
		if s.HasGate {
			rows = append(rows, Row{Kind: RowGate, StageIndex: i})
		}
	}
	if m.pr != nil {
		rows = append(rows, Row{Kind: RowPR, StageIndex: 0})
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

// overviewHeaderLines is the number of lines the overview view reserves
// outside the scrolling viewport: one row for " Pipeline: <ticket>
// [N/M stages done]" and one for the horizontal separator beneath it. The
// stage list itself takes the remaining inner height.
const overviewHeaderLines = 2

// SetSize updates the model dimensions and recalculates both the detail
// and overview viewport sizes. The overview viewport is sized so that
// header (overviewHeaderLines) + viewport body == panel inner height,
// which keeps the rendered panel exactly m.height tall even when the
// stage list overflows.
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

	// The overview viewport gets the residual height after subtracting
	// the panel borders and the fixed header rows. Floor at 1 so a
	// pathologically short panel still has a single-row scrolling
	// surface rather than a zero-height viewport that returns "".
	m.overview.SetWidth(vpWidth)
	ovHeight := h - borderH - overviewHeaderLines
	if ovHeight < 1 {
		ovHeight = 1
	}
	m.overview.SetHeight(ovHeight)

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

// hasRunningPR reports whether the synthetic PR pseudo-stage is in a
// running substate (triaging, applying, or replying). The spinner tick
// loop honours this in addition to hasRunningStages so PR-only activity
// — which can happen long after every configured stage has completed —
// keeps the row's icon animated. Without it, prIcon falls back to the
// static ▶ glyph for triaging/applying/replying because spinnerChar is
// only refreshed while a SpinnerTickMsg is in flight.
//
// Pushed and opened are deliberately excluded: they map to the static
// "↗" glyph (work has left the local pipeline), not a Braille spinner,
// so animating them would render no visible change while paying for the
// 100ms tick cadence.
func (m Model) hasRunningPR() bool {
	if m.pr == nil {
		return false
	}
	switch m.pr.Substate {
	case PRStateTriaging, PRStateApplying, PRStateReplying:
		return true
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
		// Ignore events for other tickets. RunID is checked alongside
		// TicketID because some PR-lifecycle events (e.g. failure paths
		// in the translator) can leave TicketID empty; without the RunID
		// fallback the panel would silently drop them on a TicketID
		// mismatch check that compares "" to a non-empty m.ticketID.
		if msg.Event.TicketID != "" && msg.Event.TicketID != m.ticketID {
			return m, StartListening(m.observer, m.done)
		}
		if msg.Event.TicketID == "" && msg.Event.RunID != "" && msg.Event.RunID != m.runID {
			return m, StartListening(m.observer, m.done)
		}

		// PR-lifecycle events drive the synthetic post-pipeline pseudo-
		// stage. They never map into m.stages (the configured pipeline
		// stages) so dispatch them before the stage lookup, which would
		// otherwise drop them on a stageIdx miss.
		if isPREvent(msg.Event.Type) {
			m.applyPREvent(msg.Event)
			m.rows = m.buildRows()
			cmds := []tea.Cmd{StartListening(m.observer, m.done)}
			// Kick off the spinner tick loop when the PR enters a
			// running substate (triaging / applying / replying) and
			// no loop is already in-flight. Without this the PR row's
			// icon would freeze on the last frame the spinner happened
			// to be on when the configured pipeline finished — or on
			// the static "▶" fallback when the PR row is the only
			// running thing in the panel. SpinnerTickMsg's stop
			// condition (hasRunningStages || hasRunningPR) keeps the
			// loop alive across stage→PR handoffs and tears it down
			// once the PR reaches a terminal substate.
			if m.hasRunningPR() && !m.spinnerActive {
				m.spinnerActive = true
				cmds = append(cmds, spinnerTickCmd())
			}
			// Mirror the configured-stage branch's auto-scroll: PR
			// lifecycle transitions are also "most recent activity"
			// and the operator wants them in view when the row list
			// overflows the viewport.
			m = m.syncOverview()
			m.overview.GotoBottom()
			return m, tea.Batch(cmds...)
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
		// Refresh the overview viewport's content with the latest stage
		// state and pin scroll to the bottom so the most recent activity
		// — typically the stage that just transitioned — stays in view
		// even when the row list overflows the viewport. Per the plan,
		// every BrokerEventMsg auto-scrolls; manual j/k navigation
		// re-anchors the offset on the cursor's new position.
		m = m.syncOverview()
		m.overview.GotoBottom()
		return m, tea.Batch(cmds...)

	case SpinnerTickMsg:
		// Continue ticking while either a configured stage is running or
		// the synthetic PR row is in a running substate. The PR clause
		// is what keeps the row's Braille glyph animating during long
		// post-pipeline phases (triage cohort, apply backlog) — the
		// configured-stage clause has already gone idle by that point so
		// hasRunningStages alone would tear the loop down prematurely.
		if m.hasRunningStages() || m.hasRunningPR() {
			m.spinner = (m.spinner + 1) % len(brailleFrames)
			return m, spinnerTickCmd()
		}
		// Nothing running on either surface — stop the spinner tick loop.
		m.spinnerActive = false
		return m, nil

	case TickMsg:
		for i := range m.stages {
			if m.stages[i].State == StateRunning && !m.stages[i].StartedAt.IsZero() {
				m.stages[i].Elapsed = msg.Time.Sub(m.stages[i].StartedAt)
			}
		}
		// Advance the synthetic PR row's elapsed clock while it's in a
		// non-terminal substate. Terminal substates (merged / closed /
		// open-failed) freeze Elapsed at the value captured when the
		// terminal event landed so the duration column reads as the
		// total wall time the PR phase took rather than ticking forever.
		if m.pr != nil && !m.pr.Substate.IsTerminal() && !m.pr.StartedAt.IsZero() {
			m.pr.Elapsed = msg.Time.Sub(m.pr.StartedAt)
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
				m = m.scrollCursorIntoView()
			case "k", "up":
				if m.cursor > 0 {
					m.cursor--
				}
				m = m.scrollCursorIntoView()
			case "pgdown", "ctrl+d":
				// Pure scroll — leave the cursor where it is so the
				// operator can page through the list to inspect history
				// without losing their selection. Mirrors the pattern
				// used in internal/tui/events for the same chord.
				m = m.syncOverview()
				m.overview.PageDown()
			case "pgup", "ctrl+u":
				m = m.syncOverview()
				m.overview.PageUp()
			case "g":
				// Jump to the first row and pin the viewport at the top.
				m.cursor = 0
				m = m.syncOverview()
				m.overview.GotoTop()
			case "G":
				// Jump to the last row and pin the viewport at the
				// bottom. Mirrors the BrokerEventMsg auto-scroll target.
				if len(m.rows) > 0 {
					m.cursor = len(m.rows) - 1
				}
				m = m.syncOverview()
				m.overview.GotoBottom()
			case "enter":
				if m.cursor < len(m.rows) {
					row := m.rows[m.cursor]
					// The synthetic PR row has no NNTP article to drill
					// into — it's a status surface rendered from m.pr,
					// not a stage with a posted result. Swallow Enter
					// rather than landing the user on a misleading
					// detail view of an unrelated stage.
					if row.Kind == RowPR {
						return m, nil
					}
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
		switch row.Kind {
		case RowStage:
			si := m.stages[row.StageIndex]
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
		case RowGate:
			si := m.stages[row.StageIndex]
			// Gate row layout: "  " + "  ├─ gate: " + state + " " + icon.
			text := fmt.Sprintf("  ├─ gate: %s %s", si.GateState, gateIcon(si.GateState, si.GateMode))
			rowW := 2 + lipgloss.Width(text)
			if rowW > maxRow {
				maxRow = rowW
			}
		case RowPR:
			// Mirror renderPRRow's layout exactly so RecommendedWidth and
			// the renderer agree on the natural row width:
			//   prefix = cursor(2) + icon + " "(1)
			//   label  = prRowLabel(...)
			//   when prRowRight != "":  " "(1) + dots(>=1) + " "(1) + right
			// The earlier formula dropped the icon + space-after-icon and
			// counted only one inter-dot space, so a styled spinner row
			// could under-recommend the panel and let Alt+r auto-sizing
			// truncate the row. The renderer caps an open-failed reason
			// at print time, so the dynamic right width below is safe even
			// when the failure reason is long.
			rowW := 2 + lipgloss.Width(prIcon(m.pr.Substate, spinnerChar)) + 1 + lipgloss.Width(prRowLabel(m.pr, spinnerChar))
			if r := prRowRight(m.pr); r != "" {
				rowW += 1 + 1 + 1 + lipgloss.Width(r)
			}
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
	// Drop any synthetic PR pseudo-stage state from the previous iteration:
	// the configured pipeline is the active surface again, so a stale
	// "pr/applying #42" override would silently mask the new stage in both
	// the overview row list and the status bar. The next push event in
	// this iteration will re-allocate m.pr (with the same PR number, since
	// the run keeps its branch across iterations) so this is a transient
	// reset, not data loss. spinnerActive is left untouched — the new
	// stage's StateRunning transition below will already kick the loop
	// back into life via the existing post-switch dispatch.
	m.pr = nil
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

// PRState exposes a copy of the current PR pseudo-stage state (or false
// when no PR activity has been observed for this run). The status bar
// reads this on every render so it can drop into "ticket pr/<substate>
// [#N]" mode the moment EventPRPushed lands. Returning a copy keeps the
// caller from mutating the model's record by reference.
func (m Model) PRState() (PRPanelState, bool) {
	if m.pr == nil {
		return PRPanelState{}, false
	}
	return *m.pr, true
}

// HydratePRState seeds the synthetic PR pseudo-stage from a persisted
// runstore snapshot. The root TUI calls this at adoption time so a
// freshly-launched panel that joins a run with an already-open PR
// renders the PR row immediately rather than waiting for the next live
// event. Substate is mapped from the runstore's LastState string
// ("open" / "merged" / "closed"); empty / unrecognised values leave
// m.pr nil so an idle "no PR observed yet" run renders as before.
//
// number is the persisted PR number. A zero number alone is not a
// signal to skip — a hydrated closed/merged run can still legitimately
// surface its post-cycle substate even when the number was never
// captured (or has been stripped). The call is a no-op only when both
// number is zero AND lastState is empty. branch is the local branch
// name persisted on EventPRPushed, surfaced in the row label as a
// fallback when the PR number is missing. now is the wall-clock anchor
// used for Elapsed — the broker doesn't persist a "PR-phase started
// at" timestamp so the hydrated row treats the moment of adoption as
// t=0; live event-driven rows use the event's Timestamp instead.
func (m Model) HydratePRState(number int, lastState, branch string, now time.Time) Model {
	if number <= 0 && lastState == "" {
		return m
	}
	sub := prSubstateFromRunstore(lastState)
	if sub == "" && number > 0 {
		// A persisted PR with an unknown LastState is still meaningful —
		// surface it as "opened" so the row appears, then let the next
		// live event pin down the real substate.
		sub = PRStateOpened
	}
	if sub == "" {
		return m
	}
	pr := &PRPanelState{
		Substate:  sub,
		PRNumber:  number,
		Branch:    branch,
		StartedAt: now,
		UpdatedAt: now,
	}
	if sub.IsTerminal() {
		// Terminal at hydration time means the PR shipped before the TUI
		// joined; freeze Elapsed at zero rather than ticking the row up
		// from "now". A non-zero placeholder would lie about how long
		// the phase took.
		pr.Elapsed = 0
	}
	m.pr = pr
	m.rows = m.buildRows()
	return m
}

// prSubstateFromRunstore maps the runstore's PRState.LastState string
// into a TUI substate. Returns the empty PRSubstate when the persisted
// value is empty or unrecognised so the caller can decide whether to
// fabricate a default; this avoids a silent coercion of unknown shapes
// to an arbitrary state.
func prSubstateFromRunstore(s string) PRSubstate {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "open":
		return PRStateOpened
	case "merged":
		return PRStateMerged
	case "closed":
		return PRStateClosed
	}
	return ""
}

// isPREvent reports whether a broker event drives the synthetic PR
// pseudo-stage rather than a configured pipeline stage. Centralised so
// the Update dispatcher and unit tests share one definition — adding a
// new PR-lifecycle event is a one-place edit.
func isPREvent(t broker.BrokerEventType) bool {
	switch t {
	case broker.EventPRPushed,
		broker.EventPROpened,
		broker.EventPRReopened,
		broker.EventPRMerged,
		broker.EventPRClosed,
		broker.EventPRCreationFailed,
		broker.EventTriageVerdict,
		broker.EventDispatchSucceeded,
		broker.EventTriageDropped,
		broker.EventApplyBatchDispatched:
		return true
	}
	return false
}

// applyPREvent advances the synthetic PR pseudo-stage state machine in
// response to a single PR-lifecycle event. Mutates m.pr in-place
// (allocating it on the first event). Terminal substates (merged /
// closed / open-failed) refuse to advance to a non-terminal state on a
// late event — a poller tick that fires after the operator has already
// merged the PR must not silently revert the row to "triaging".
//
// One escape from the terminal lock: PRStateClosed is the only
// "terminal" state the broker contract considers reversible. The
// translator (internal/broker/translator.go) emits EventPRReopened on
// `closed -> open` transitions, and EventPROpened on a baseline reset
// of an adopted-as-closed run. Both events must be allowed to flip the
// substate back to PRStateOpened; otherwise a panel hydrated from
// `LastState=="closed"` (see internal/broker/doltstore_test.go's
// "Gated with a CLOSED-but-not-merged PR" adoption case) would stay
// stuck in `closed` forever and silently drop reviewer feedback that
// arrives after the reopen. PRStateMerged and PRStateOpenFailed have
// no broker-supported escape — a merged PR cannot be un-merged, and a
// failed creation has no PR to reopen — so they remain truly terminal.
//
// Substate disambiguation:
//   - EventDispatchSucceeded resolves to PRStateApplying when its
//     TriageAction is "APPLY", PRStateReplying when it is "REPLY", and
//     leaves the substate unchanged for any other action (e.g., DEFER).
//   - EventApplyBatchDispatched flushes a buffered apply cohort; it
//     reads BatchCount as the "applied N comments" counter so the row
//     can render "applying (N/N)" before the next triage tick rolls in.
//   - EventPRReopened is treated identically to EventPROpened — both
//     leave the row at PRStateOpened and let the next triage event
//     transition to PRStateTriaging.
func (m *Model) applyPREvent(e broker.BrokerEvent) {
	if m.pr == nil {
		m.pr = &PRPanelState{StartedAt: e.Timestamp}
	}
	if m.pr.StartedAt.IsZero() {
		m.pr.StartedAt = e.Timestamp
	}
	// Track the latest activity timestamp regardless of whether the
	// substate changes — operators want to see "something is happening"
	// even when the PR Comments Agent is replying to a thread it has
	// already engaged with.
	if !e.Timestamp.IsZero() {
		m.pr.UpdatedAt = e.Timestamp
	}
	if e.PRNumber > 0 {
		m.pr.PRNumber = e.PRNumber
	}
	if e.Branch != "" {
		m.pr.Branch = e.Branch
	}

	// Terminal lock: once we're at merged / closed / open-failed, the
	// only events worth honouring are the metadata refresh above (PR
	// number, branch). A late EventTriageVerdict — possible if a poller
	// tick was queued before the merge landed — must not regress the
	// substate. The plan's risk list calls this out explicitly.
	//
	// Exception: PRStateClosed must release on EventPRReopened or
	// EventPROpened so a hydrated-as-closed panel can recover when the
	// PR is reopened on GitHub. See the function-level docstring for
	// the broker-contract rationale.
	if m.pr.Substate.IsTerminal() && !canReopen(m.pr.Substate, e.Type) {
		return
	}

	switch e.Type {
	case broker.EventPRPushed:
		m.pr.Substate = PRStatePushed
	case broker.EventPROpened, broker.EventPRReopened:
		// If this transition is unsticking PRStateClosed, restart the
		// elapsed clock at the reopen event so the duration column
		// reflects "time spent in the new active phase" rather than
		// continuing to add to the original push-to-close duration.
		// The renderer's tick path will keep recomputing Elapsed off
		// StartedAt for as long as the substate stays non-terminal.
		if m.pr.Substate == PRStateClosed {
			if !e.Timestamp.IsZero() {
				m.pr.StartedAt = e.Timestamp
			}
			m.pr.Elapsed = 0
		}
		m.pr.Substate = PRStateOpened
		// Reset apply-batch counters when the PR transitions back to
		// "opened" — a stale (3/5) from a prior triage round would
		// otherwise read as live progress against fresh feedback.
		m.pr.BatchCount = 0
		m.pr.BatchTotal = 0
	case broker.EventTriageVerdict:
		m.pr.Substate = PRStateTriaging
	case broker.EventDispatchSucceeded:
		switch strings.ToUpper(strings.TrimSpace(e.TriageAction)) {
		case "APPLY":
			m.pr.Substate = PRStateApplying
		case "REPLY":
			m.pr.Substate = PRStateReplying
		}
		// DEFER (or any other action) leaves the substate alone — the
		// triage row remains the most informative thing to show until
		// the next live event arrives.
	case broker.EventApplyBatchDispatched:
		m.pr.Substate = PRStateApplying
		if e.BatchCount > 0 {
			m.pr.BatchCount = e.BatchCount
			// BatchTotal mirrors BatchCount for now — the broker batches
			// every triaged-APPLY cohort into a single dispatch, so
			// "applied (N/N)" is the only correct render. A future
			// streaming dispatcher could populate BatchTotal separately.
			m.pr.BatchTotal = e.BatchCount
		}
	case broker.EventPRMerged:
		m.pr.Substate = PRStateMerged
		if !e.Timestamp.IsZero() && !m.pr.StartedAt.IsZero() {
			m.pr.Elapsed = e.Timestamp.Sub(m.pr.StartedAt)
		}
	case broker.EventPRClosed:
		m.pr.Substate = PRStateClosed
		if !e.Timestamp.IsZero() && !m.pr.StartedAt.IsZero() {
			m.pr.Elapsed = e.Timestamp.Sub(m.pr.StartedAt)
		}
	case broker.EventPRCreationFailed:
		m.pr.Substate = PRStateOpenFailed
		m.pr.FailureReason = e.PRFailureReason
		if !e.Timestamp.IsZero() && !m.pr.StartedAt.IsZero() {
			m.pr.Elapsed = e.Timestamp.Sub(m.pr.StartedAt)
		}
	}
}
