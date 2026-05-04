package tui

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/charmbracelet/x/ansi"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/engine"
	"github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/nntp"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui/chat"
	"github.com/theappiary/honeycomb/internal/tui/events"
	"github.com/theappiary/honeycomb/internal/tui/headerbar"
	"github.com/theappiary/honeycomb/internal/tui/overlay"
	"github.com/theappiary/honeycomb/internal/tui/pipeline"
	"github.com/theappiary/honeycomb/internal/tui/statusbar"
	"github.com/theappiary/honeycomb/internal/tui/style"
	"github.com/theappiary/honeycomb/internal/tui/toast"
)

// PipelineRun holds the state needed to display and manage a running pipeline.
type PipelineRun struct {
	Config   engine.PipelineConfig
	Observer *broker.Observer
	TaskID   string
	TicketID string
	NNTPAddr string
	RunFunc  func(ctx context.Context) error // blocks until pipeline completes
	Cleanup  func()
	// Action callbacks for coordinator-driven operations.
	RetryFunc   func(ctx context.Context, stage string) error
	RerouteFunc func(ctx context.Context, targetStage string) error
	// ApproveFunc accepts an optional rationale string — empty means
	// "approve without justification", matching the shape of the /approve
	// slash command where rationale is optional. Non-empty values are
	// persisted in the VERDICT: PASS article posted to the gate slot before
	// this callback fires and are also logged at the broker for observability.
	ApproveFunc        func(ctx context.Context, rationale string) error
	RejectFunc         func(ctx context.Context) error
	RequestChangesFunc func(ctx context.Context) error // operator "request changes" path — retry/reroute with feedback
}

// pipelineActions holds broker action callbacks for the current pipeline run.
type pipelineActions struct {
	retry          func(ctx context.Context, stage string) error
	reroute        func(ctx context.Context, targetStage string) error
	approve        func(ctx context.Context, rationale string) error
	reject         func(ctx context.Context) error
	requestChanges func(ctx context.Context) error
	taskID         string
}

// PipelineSetupFunc creates and starts a pipeline for a ticket ID.
// The entry point (cmd/hc) constructs this by closing over SetupPipeline,
// config, and substrate manager so the TUI package stays decoupled.
type PipelineSetupFunc func(ctx context.Context, ticketID string) (*PipelineRun, error)

// PipelineCompleteMsg is sent when the broker event loop finishes successfully.
type PipelineCompleteMsg struct {
	TaskID   string
	TicketID string
}

// PipelineErrorMsg is sent when the broker event loop fails.
type PipelineErrorMsg struct {
	TicketID string
	Err      error
}

// ChatResponseMsg carries the coordinator's reply.
type ChatResponseMsg struct {
	Content  string
	Proposal *coordinator.ToolProposal
}

// ChatErrorMsg carries an error from the coordinator.
type ChatErrorMsg struct {
	Err error
}

// ToolResultMsg carries the result of executing a broker action.
type ToolResultMsg struct {
	Content string
	Err     error
}

// PipelineCancelRequestedMsg is emitted by executeProposalCmd when the
// operator confirms a cancel_pipeline proposal. The root model handles it
// by tearing down the active run (mirrors the PipelineErrorMsg cleanup
// path) and replacing the tool-loading placeholder with a done marker.
// Proposal confirmation needs the model's own cancelRun handle — which
// executeProposalCmd can't reach without widening pipelineActions — so
// the command hands control back to Update via this message.
type PipelineCancelRequestedMsg struct{}

// PipelineStartRequestedMsg is emitted by executeProposalCmd when the
// operator confirms a start_pipeline proposal. The root model handles it
// by reusing the existing chat.RunCommandMsg setup path so coordinator-
// initiated starts share the same lifecycle, toasts, and state wiring as
// operator-typed `/run <ticket>` invocations.
type PipelineStartRequestedMsg struct {
	TicketID string
}

// HealthTickMsg is the heartbeat that triggers a fresh substrate health
// fetch. It self-schedules on every HealthFetchedMsg so the loop keeps
// running for the lifetime of the TUI without explicit cancellation.
type HealthTickMsg struct{}

// HealthFetchedMsg carries the results of a substrate.Manager.Status() call
// back to the root model. Separated from the overlay package's
// StatusFetchedMsg so the two consumers (status bar and status overlay)
// don't race each other's updates.
type HealthFetchedMsg struct {
	Services []substrate.ServiceStatus
}

// healthCheckInterval controls how often the status bar refreshes substrate
// health. 10 seconds is long enough that the background fetches don't
// meaningfully compete with chat/pipeline work, and short enough that a
// service crash is visible within one conversational beat. Each fetch runs
// in a tea.Cmd goroutine so it never blocks the UI thread.
const healthCheckInterval = 10 * time.Second

// healthTickCmd schedules the next HealthTickMsg after healthCheckInterval.
// Returns nil (a no-op command) when the substrate manager isn't configured
// — tests construct the TUI without a manager and mustn't start the loop.
func healthTickCmd(mgr *substrate.Manager) tea.Cmd {
	if mgr == nil {
		return nil
	}
	return tea.Tick(healthCheckInterval, func(time.Time) tea.Msg {
		return HealthTickMsg{}
	})
}

// fetchHealthCmd runs mgr.Status() in a background goroutine. Status
// internally caps itself at a 5s context, so the command can't hang the
// message loop even if a service is wedged.
func fetchHealthCmd(mgr *substrate.Manager) tea.Cmd {
	if mgr == nil {
		return nil
	}
	return func() tea.Msg {
		return HealthFetchedMsg{Services: mgr.Status()}
	}
}

// Focus tracks which panel has keyboard focus.
type Focus int

const (
	FocusChat Focus = iota
	FocusPipeline
	FocusEvents
)

// LayoutMode classifies the terminal width into a tier of supported layouts.
// The TUI renders different combinations of panels per mode so the experience
// degrades gracefully on narrower screens rather than producing unreadable
// output. Centralising the tier as an enum lets View(), recalcSizes(), and
// the headerbar / statusbar / pipeline sub-models all branch on the same
// piece of state instead of each re-deriving width thresholds.
type LayoutMode int

const (
	// LayoutMinimal is reserved for terminals too narrow to render any
	// meaningful UI. The TUI shows a centred "too narrow" hint until the
	// operator widens the window.
	LayoutMinimal LayoutMode = iota
	// LayoutNarrow renders a single focused panel (chat by default). The
	// pipeline can be toggled via the existing pipeVisible flag, but the
	// two never sit on screen at once.
	LayoutNarrow
	// LayoutCompact renders chat and pipeline stacked vertically so both
	// panels remain visible without crushing either to a single column.
	LayoutCompact
	// LayoutFull renders chat and pipeline side-by-side — the historical
	// horizontal split.
	LayoutFull
)

// Layout-mode width thresholds. Each mode applies when m.width >= the
// corresponding value and below the next tier. The thresholds are picked to
// match common terminal sizes: 100 cols is a comfortable code window, 80 is
// the historical "standard" terminal, 60 is the floor for legible chat
// without aggressive truncation.
const (
	minWidthFull    = 100
	minWidthCompact = 80
	minWidthNarrow  = 60

	// ctrlCExitWindow is the duration after a Ctrl+C press arms the exit
	// window—either because input was already empty or because Ctrl+C just
	// cleared non-empty input—during which a second press will trigger an exit.
	ctrlCExitWindow = 1500 * time.Millisecond
)

// calculateLayoutMode returns the active LayoutMode for the supplied width.
// Centralised so the boundary semantics live in one place — a future tweak to
// the thresholds picks up automatically in every call site.
func calculateLayoutMode(width int) LayoutMode {
	switch {
	case width >= minWidthFull:
		return LayoutFull
	case width >= minWidthCompact:
		return LayoutCompact
	case width >= minWidthNarrow:
		return LayoutNarrow
	default:
		return LayoutMinimal
	}
}

// Model is the root TUI model. It owns the chat sub-model and an optional
// pipeline viewer panel, managing terminal dimensions and keyboard focus.
type Model struct {
	chat        chat.Model
	pipeline    *pipeline.Model // pipeline state, retained even when dismissed
	events      events.Model    // append-only broker events log
	pipeVisible bool            // true if the pipeline panel is shown in View
	focus       Focus
	width       int
	height      int
	// layoutMode tracks the active LayoutMode tier. Recomputed by
	// recalcSizes from the current width so View() can branch on a single
	// piece of state instead of re-deriving width thresholds inline.
	layoutMode LayoutMode
	// splitRatio is the chat fraction of the chat/pipeline split, used by
	// both splitWidths (horizontal Full) and verticalSplitHeights (Compact).
	// Operator-adjustable via the [/] keys. Default is defaultSplitRatio
	// (0.4); the value is clamped to [minSplitRatio, maxSplitRatio] in
	// effectiveSplitRatio so neither panel can be shrunk past unusable.
	splitRatio        float64
	ready             bool
	overlay           any                          // nil, *overlay.LogsModel, or *overlay.StatusModel
	ring              *log.RingHandler             // for log capture (may be nil in tests)
	subMgr            *substrate.Manager           // for status health checks (may be nil in tests)
	setupPipeline     PipelineSetupFunc            // creates pipeline from ticket ID (may be nil)
	cancelRun         context.CancelFunc           // cancels the running pipeline's context (nil when idle)
	cancelChat        context.CancelFunc           // cancels the in-flight LLM chat request (nil when idle)
	chatter           coordinator.Chatter          // LLM chat (may be nil)
	chatPending       bool                         // true while waiting for LLM response
	chatPlaceholderAt int                          // index of "..." placeholder in chat messages (-1 = none)
	toolPlaceholderAt int                          // index of tool-execution loading placeholder (-1 = none)
	pendingProposal   *coordinator.ToolProposal    // held during action confirmation
	activeBroker      *pipelineActions             // action callbacks from current pipeline run
	pipelineState     *coordinator.PipelineContext // pipeline state for coordinator, independent of UI panel
	cancelInFlight    bool                         // true between cancel_pipeline confirmation and the background runPipelineCmd settling; suppresses the duplicate "complete"/"failed" toast
	statusbar         statusbar.Model              // persistent bottom status row
	headerbar         headerbar.Model              // persistent top header row
	// repoName and branchName are displayed in the header bar's session
	// section ("repo @ branch"). Both are optional — the component
	// collapses gracefully when either or both are empty (see
	// internal/tui/headerbar for the truncation priority).
	repoName          string
	branchName        string
	coordinatorModel  string               // coordinator model name surfaced in the status bar
	gateActionPending bool                 // single-flight guard for approve/reject dispatch
	toasts            toast.Model          // transient severity-tagged overlay notifications
	lastCtrlC         time.Time            // timestamp of the last Ctrl+C press for exit windowing
	toolSet           *coordinator.ToolSet // optional tools for coordinator
	runStore          broker.RunStore      // optional run store for /history overlay (may be nil in tests)
	// nntpAddr is the host:port of the shared NNTP substrate, used by the
	// diagnostic run viewer to resolve stage result articles + discover
	// verbose-log children for historical runs. Empty means "no NNTP
	// enrichment available" — the viewer still renders the RunStore-derived
	// chain, just without article bodies or verbose placeholders.
	//
	// We thread the addr via a setter rather than NewWithDeps so the
	// existing Model constructor signature (already seven parameters)
	// doesn't grow again, and so tests that construct a bare Model can opt
	// out by simply not calling the setter.
	nntpAddr string
}

// New creates the root model.
func New() Model {
	return Model{
		chat:              chat.New(),
		events:            events.New(),
		chatPlaceholderAt: -1,
		toolPlaceholderAt: -1,
		statusbar:         statusbar.New(),
		headerbar:         headerbar.New(),
		toasts:            toast.New(),
		splitRatio:        defaultSplitRatio,
	}
}

// NewWithDeps creates the root model with optional dependencies for overlay
// panels and pipeline execution. ring, mgr, setupFn, chatter, and runStore
// may be nil (e.g. in tests); the corresponding features will simply not
// activate. coordinatorModel is the human-readable name surfaced in the
// status bar — pass an empty string when chat is disabled so the bar omits
// the label. runStore feeds the /history overlay; a nil store makes
// /history and Ctrl+Y no-op with a diagnostic log line, mirroring the
// gating pattern used for ring (logs) and subMgr (status).
func NewWithDeps(ring *log.RingHandler, mgr *substrate.Manager, setupFn PipelineSetupFunc, chatter coordinator.Chatter, toolSet *coordinator.ToolSet, coordinatorModel string, runStore broker.RunStore) Model {
	return Model{
		chat:              chat.New(),
		events:            events.New(),
		ring:              ring,
		subMgr:            mgr,
		setupPipeline:     setupFn,
		chatter:           chatter,
		toolSet:           toolSet,
		chatPlaceholderAt: -1,
		toolPlaceholderAt: -1,
		statusbar:         statusbar.New(),
		headerbar:         headerbar.New(),
		coordinatorModel:  coordinatorModel,
		toasts:            toast.New(),
		runStore:          runStore,
		splitRatio:        defaultSplitRatio,
	}
}

// WithNNTPAddr returns a copy of the model configured to use addr as
// the NNTP substrate endpoint for historical-run diagnostic lookups.
// Pass an empty string to disable NNTP enrichment — the diagnostic
// overlay will fall back to RunStore-only rendering.
//
// Setter-style so the caller chain stays readable even as the number
// of optional dependencies grows:
//
//	m := tui.NewWithDeps(...).WithNNTPAddr("localhost:11119")
func (m Model) WithNNTPAddr(addr string) Model {
	m.nntpAddr = addr
	return m
}

// WithRepoInfo returns a copy of the model configured to display repoName
// and branchName in the header bar. Both arguments are optional:
//
//   - Empty repoName suppresses the session section entirely, which is the
//     right behaviour when the TUI is started outside a known repository
//     (e.g. unit tests or greenfield invocations).
//   - Empty branchName renders the repo name without a trailing "@ branch",
//     which is the right behaviour in non-git environments where the branch
//     can't be determined.
//
// Setter-style mirrors WithNNTPAddr so the caller chain stays readable:
//
//	m := tui.NewWithDeps(...).WithRepoInfo("honeycomb", "main")
func (m Model) WithRepoInfo(repoName, branchName string) Model {
	m.repoName = repoName
	m.branchName = branchName
	return m
}

// Init initializes child models and resolves the terminal theme. Also
// triggers the first substrate health fetch when a manager is configured —
// the next fetch schedules itself from HealthFetchedMsg so the status-bar
// health dots light up within one fetch window without further plumbing.
func (m Model) Init() tea.Cmd {
	style.Init()
	// Start the toast-expiration tick alongside the chat and substrate
	// fetch commands. The tick re-arms itself from toast.TickMsg so this
	// single Init schedule keeps the expiration loop alive for the whole
	// TUI session without further plumbing.
	cmds := []tea.Cmd{m.chat.Init(), toast.TickCmd()}
	if c := fetchHealthCmd(m.subMgr); c != nil {
		cmds = append(cmds, c)
	}
	return tea.Batch(cmds...)
}

// minSplitWidth is the smallest total terminal width at which the side-by-side
// chat + pipeline layout can render both panels legibly. Each panel needs at
// least border overhead (2) plus a column of content (1), so 6 columns total
// is the absolute floor. We pick a slightly larger value so narrow panels
// don't render with one-column content areas. The layout-mode tier check in
// canSplit() supersedes this floor in normal operation, but splitWidths still
// honours it so callers that bypass canSplit (tests, future code) can't drive
// the renderer into a degenerate one-column panel.
const minSplitWidth = 10

// Default + bounds for the user-adjustable chat/pipeline split ratio. The
// default of 0.4 matches the historical 40/60 hardcoded split. The minimum
// is picked so the chat textarea and pipeline overview both have room to
// render readably — at minWidthFull (100 cols) a ratio of 0.2 still gives
// chat 20 cols of content, which is the floor recommended in the layout
// plan's risk list. The maximum is the symmetric upper bound.
const (
	defaultSplitRatio = 0.4
	minSplitRatio     = 0.2
	maxSplitRatio     = 0.8
	splitRatioStep    = 0.05
)

// canSplit reports whether the current terminal is wide enough to render the
// chat and pipeline panels together. The check is satisfied in LayoutFull
// (horizontal split) and LayoutCompact (vertical stack) — both lay out the
// two panels at once. LayoutNarrow shows a single panel and LayoutMinimal
// short-circuits View() entirely, so canSplit is false in both cases and
// callers fall back to the single-panel layout.
//
// The layout-mode floor here supersedes the historical minSplitWidth check —
// minSplitWidth still serves as a low-level safety floor inside splitWidths,
// but canSplit is the authoritative "show pipeline alongside chat" predicate.
func (m Model) canSplit() bool {
	return m.pipeVisible && m.pipeline != nil && m.layoutMode >= LayoutCompact
}

// narrowPipelineAvailable reports whether LayoutNarrow has a pipeline the
// operator can switch to via single-panel toggle. At widths 60–79 the
// terminal can't hold both panels on screen (canSplit is false), but
// making the pipeline unreachable would be a regression — pre-hc-k3t.14
// the same widths rendered a cramped horizontal split, so the pipeline
// was visible, just cramped. With this predicate, Tab at LayoutNarrow
// swaps the single visible panel between chat and pipeline instead of
// being a no-op.
func (m Model) narrowPipelineAvailable() bool {
	return m.layoutMode == LayoutNarrow && m.pipeVisible && m.pipeline != nil
}

// narrowShowsPipeline reports whether LayoutNarrow is currently rendering
// the pipeline panel instead of chat. Driven by m.focus so the operator
// keeps direct control over which panel owns the screen; the panels
// themselves still preserve their internal state while blurred.
func (m Model) narrowShowsPipeline() bool {
	return m.narrowPipelineAvailable() && m.focus == FocusPipeline
}

// splitWidths returns the chat and pipeline panel widths when the pipeline is
// visible side-by-side. Both panels render their own borders — the seam
// between them is formed by two adjacent border columns rather than a
// dedicated separator, so the widths sum to the full terminal width.
//
// The chat width is m.splitRatio of the total (default 0.4 = 40%), letting
// the operator widen or shrink chat with the [/] keys. Returns (0, 0) when
// the terminal is too narrow for a legible side-by-side layout; callers fall
// back to a single-panel layout in that case.
func (m Model) splitWidths() (chatWidth, pipeWidth int) {
	if m.width < minSplitWidth {
		return 0, 0
	}
	ratio := m.effectiveSplitRatio()
	chatWidth = int(float64(m.width) * ratio)
	if chatWidth < 1 {
		chatWidth = 1
	}
	pipeWidth = m.width - chatWidth
	if pipeWidth < 1 {
		pipeWidth = 1
		chatWidth = m.width - pipeWidth
	}
	return
}

// effectiveSplitRatio returns m.splitRatio clamped into the supported range,
// falling back to defaultSplitRatio when the field is unset (the zero value
// is 0.0, which would put chat at zero columns). Centralised so splitWidths
// and verticalSplitHeights both observe the same clamp without duplicating
// the bounds checks at every call site.
func (m Model) effectiveSplitRatio() float64 {
	if m.splitRatio <= 0 {
		return defaultSplitRatio
	}
	return clampSplitRatio(m.splitRatio)
}

// clampSplitRatio bounds r into [minSplitRatio, maxSplitRatio]. Used by both
// effectiveSplitRatio (read path) and the [/] key handler (write path) so a
// value persisted by an operator adjustment can never escape the legibility
// floor / ceiling, even if a future code path stores the raw step result
// directly.
func clampSplitRatio(r float64) float64 {
	if r < minSplitRatio {
		return minSplitRatio
	}
	if r > maxSplitRatio {
		return maxSplitRatio
	}
	return r
}

// verticalSplitHeights returns the chat and pipeline panel heights for the
// LayoutCompact vertical stack. Chat occupies the top portion sized to
// effectiveSplitRatio of the workspace; the pipeline takes the remainder so
// the two heights always sum to mainHeight. Both panels carry their own
// borders, so the seam is the two adjacent border rows.
func (m Model) verticalSplitHeights(mainHeight int) (chatHeight, pipeHeight int) {
	if mainHeight < 2 {
		// At fewer than 2 rows the vertical stack can't render both panels;
		// caller should fall back to a single-panel layout.
		return mainHeight, 0
	}
	ratio := m.effectiveSplitRatio()
	chatHeight = int(float64(mainHeight) * ratio)
	if chatHeight < 1 {
		chatHeight = 1
	}
	pipeHeight = mainHeight - chatHeight
	if pipeHeight < 1 {
		pipeHeight = 1
		chatHeight = mainHeight - pipeHeight
	}
	return
}

// overlayDimensions returns the width and height for overlay panels,
// approximately 80% x 70% of the compositing area, clamped to min 3x5 and
// capped at the workspace (terminal minus the header and status bar rows).
// Capping on workspace rather than terminal height prevents the overlay
// being drawn into either pinned row on very short terminals, which would
// otherwise clip it at render time.
func (m Model) overlayDimensions() (w, h int) {
	workspaceH := m.height - m.headerbar.Height() - m.statusbar.Height()
	if workspaceH < 0 {
		workspaceH = 0
	}
	w = m.width * 80 / 100
	h = workspaceH * 70 / 100
	// Overlays need room for borders (2) and headers (2-3 lines).
	if w < 3 {
		w = 3
	}
	if h < 5 {
		h = 5
	}
	// Never exceed the compositing area.
	if w > m.width {
		w = m.width
	}
	if h > workspaceH {
		h = workspaceH
	}
	return
}

// updateOverlay routes a message to the active overlay, dispatching to the
// correct concrete type. Returns the updated overlay and any command.
//
// Overlay sub-models are value types (LogsModel/StatusModel) whose Update
// methods return an updated value by convention (bubbletea idiom). We write
// the updated value back through the existing heap pointer rather than
// allocating a new one per tick. This avoids an allocation on every overlay
// update and keeps Model.overlay's pointer identity stable, which leaves
// room for future identity-based logic without an invisible refactor.
func updateOverlay(ov any, msg tea.Msg) (any, tea.Cmd) {
	switch o := ov.(type) {
	case *overlay.LogsModel:
		updated, cmd := o.Update(msg)
		*o = updated
		return o, cmd
	case *overlay.StatusModel:
		updated, cmd := o.Update(msg)
		*o = updated
		return o, cmd
	case *overlay.HistoryModel:
		updated, cmd := o.Update(msg)
		*o = updated
		return o, cmd
	case *overlay.DiagnosticModel:
		updated, cmd := o.Update(msg)
		*o = updated
		return o, cmd
	}
	return ov, nil
}

// viewOverlay renders the active overlay. Returns empty string if ov is nil.
func viewOverlay(ov any) string {
	switch o := ov.(type) {
	case *overlay.LogsModel:
		return o.View()
	case *overlay.StatusModel:
		return o.View()
	case *overlay.HistoryModel:
		return o.View()
	case *overlay.DiagnosticModel:
		return o.View()
	}
	return ""
}

// placeOverlay composites an overlay string on top of a background string,
// centering the overlay and preserving the surrounding background content.
// Uses ANSI-aware slicing to avoid corrupting styled output.
func placeOverlay(bg, fg string, width, height int) string {
	bgLines := strings.Split(bg, "\n")
	fgLines := strings.Split(fg, "\n")

	// Pad background to full height.
	for len(bgLines) < height {
		bgLines = append(bgLines, "")
	}

	fgWidth := lipgloss.Width(fg)
	fgHeight := len(fgLines)

	// Center the overlay, clamping non-negative so an overlay larger than
	// the surrounding viewport still anchors at (0, 0) rather than off-screen.
	startY := (height - fgHeight) / 2
	startX := (width - fgWidth) / 2
	if startY < 0 {
		startY = 0
	}
	if startX < 0 {
		startX = 0
	}

	// Overwrite background lines with overlay lines, preserving bg prefix and suffix.
	for i, fgLine := range fgLines {
		y := startY + i
		if y >= len(bgLines) {
			break
		}
		bgLine := bgLines[y]
		bgW := ansi.StringWidth(bgLine)

		// ANSI-aware prefix: bg content left of the overlay.
		prefix := ansi.Truncate(bgLine, startX, "")
		// Pad prefix if bg line is shorter than startX.
		if pw := ansi.StringWidth(prefix); pw < startX {
			prefix += strings.Repeat(" ", startX-pw)
		}

		// ANSI-aware suffix: bg content right of the overlay.
		suffixStart := startX + fgWidth
		suffix := ""
		if bgW > suffixStart {
			suffix = ansi.Cut(bgLine, suffixStart, bgW)
		}

		bgLines[y] = prefix + fgLine + suffix
	}

	return strings.Join(bgLines[:height], "\n")
}

// runPipelineCmd runs the broker event loop in a background goroutine.
// The context allows the TUI to cancel the pipeline on quit.
// Returns PipelineCompleteMsg or PipelineErrorMsg when done.
func runPipelineCmd(ctx context.Context, run *PipelineRun) tea.Cmd {
	return func() tea.Msg {
		defer run.Cleanup()
		if err := run.RunFunc(ctx); err != nil {
			return PipelineErrorMsg{TicketID: run.TicketID, Err: err}
		}
		return PipelineCompleteMsg{TaskID: run.TaskID, TicketID: run.TicketID}
	}
}

// chatCmd calls the Chatter in a background goroutine and returns the response
// as a ChatResponseMsg or ChatErrorMsg. The context allows the TUI to cancel
// the LLM request on quit or when a new chat is started.
func chatCmd(ctx context.Context, c coordinator.Chatter, toolSet *coordinator.ToolSet, req chat.ChatRequestMsg, pipelineState *coordinator.PipelineContext) tea.Cmd {
	return func() tea.Msg {
		var msgs []coordinator.ChatMessage
		for _, h := range req.History {
			msgs = append(msgs, coordinator.ChatMessage{Role: h.Role, Content: h.Content})
		}
		// Append the current input as the last user message.
		msgs = append(msgs, coordinator.ChatMessage{Role: "user", Content: req.Input})

		resp, err := c.Chat(ctx, coordinator.ChatRequest{
			Messages:      msgs,
			PipelineState: pipelineState,
		}, toolSet)
		if err != nil {
			return ChatErrorMsg{Err: err}
		}
		return ChatResponseMsg{Content: resp.Content, Proposal: resp.ToolProposal}
	}
}

// snapshotPipelineState returns a deep copy of the pipeline state, safe to
// pass to a background goroutine without racing the UI goroutine's mutations.
// Returns nil if ps is nil.
func snapshotPipelineState(ps *coordinator.PipelineContext) *coordinator.PipelineContext {
	if ps == nil {
		return nil
	}
	stages := make([]coordinator.StageStatus, len(ps.Stages))
	copy(stages, ps.Stages)
	return &coordinator.PipelineContext{
		TaskID:      ps.TaskID,
		TicketID:    ps.TicketID,
		Stages:      stages,
		ActiveStage: ps.ActiveStage,
	}
}

// updatePipelineState updates the coordinator's pipeline state from a broker
// event. This keeps pipeline state independent of the UI panel so the
// coordinator receives state even if the pipeline panel is dismissed.
func (m *Model) updatePipelineState(e broker.BrokerEvent) {
	if m.pipelineState == nil {
		return
	}
	stage := string(e.Stage)
	var state string
	switch e.Type {
	case broker.EventStageStarted:
		state = "running"
	case broker.EventStageCompleted:
		state = "completed"
	case broker.EventStageFailed:
		state = "failed"
	case broker.EventGateStarted:
		state = "gated"
	case broker.EventGateApproved:
		state = "completed"
	case broker.EventGateRejected:
		state = "failed"
	default:
		return
	}
	for i, s := range m.pipelineState.Stages {
		if s.Name == stage {
			m.pipelineState.Stages[i].State = state
			break
		}
	}
	if state == "running" {
		m.pipelineState.ActiveStage = stage
	} else if m.pipelineState.ActiveStage == stage {
		m.pipelineState.ActiveStage = ""
	}
}

// brokerEventStatusMessage returns a human-readable status string for broker
// events that should appear in the Events Log panel. Returns empty for
// events that don't warrant a surfaced line.
func brokerEventStatusMessage(msg pipeline.BrokerEventMsg) string {
	e := msg.Event
	stage := string(e.Stage)
	switch e.Type {
	case broker.EventStageStarted:
		return "stage started: " + stage
	case broker.EventStageCompleted:
		return "stage completed: " + stage
	case broker.EventStageFailed:
		return "stage failed: " + stage
	case broker.EventGateApproved:
		return "gate approved: " + stage
	case broker.EventGateRejected:
		return "gate rejected: " + stage
	case broker.EventTaskCompleted:
		return "pipeline completed: " + e.TicketID
	case broker.EventTaskFailed:
		return "pipeline failed: " + e.TicketID
	case broker.EventTaskCancelled:
		return "pipeline cancelled: " + e.TicketID
	case broker.EventPRPushed:
		// Operators see this fire right after the run's branch lands on
		// origin and just before gh pr create runs. Branch is the
		// load-bearing field — PR coordinates don't exist yet.
		if e.Branch != "" {
			return "branch pushed: " + e.Branch
		}
		return "branch pushed"
	case broker.EventPROpened:
		if e.PRNumber > 0 {
			return fmt.Sprintf("PR opened: #%d", e.PRNumber)
		}
		if e.Branch != "" {
			return "PR opened: " + e.Branch
		}
		return "PR opened"
	case broker.EventPRMerged:
		if e.PRNumber > 0 {
			return fmt.Sprintf("PR merged: #%d", e.PRNumber)
		}
		return "PR merged"
	case broker.EventPRClosed:
		if e.PRNumber > 0 {
			return fmt.Sprintf("PR closed: #%d", e.PRNumber)
		}
		return "PR closed"
	case broker.EventPRReopened:
		if e.PRNumber > 0 {
			return fmt.Sprintf("PR reopened: #%d", e.PRNumber)
		}
		return "PR reopened"
	case broker.EventPRCreationFailed:
		// Operator-facing diagnostic: surface the reason verbatim so they
		// can tell "auth failed" from "already merged" without opening a
		// log. Branch contextualises the failure when known.
		switch {
		case e.Branch != "" && e.PRFailureReason != "":
			return fmt.Sprintf("PR creation failed (%s): %s", e.Branch, e.PRFailureReason)
		case e.PRFailureReason != "":
			return "PR creation failed: " + e.PRFailureReason
		case e.Branch != "":
			return "PR creation failed: " + e.Branch
		default:
			return "PR creation failed"
		}
	case broker.EventTriageVerdict:
		action := strings.ToLower(e.TriageAction)
		root := e.ThreadRoot
		if len(root) > 7 {
			root = root[:7]
		}
		return fmt.Sprintf("triage %s: PR #%d — %s", action, e.PRNumber, root)
	case broker.EventDispatchSucceeded:
		msg := "dispatched " + e.Action
		if e.ArtifactRef != "" {
			ref := e.ArtifactRef
			if len(ref) > 7 {
				ref = ref[:7]
			}
			msg += ": " + ref
		}
		return msg
	case broker.EventDispatchFailed:
		return fmt.Sprintf("dispatch %s failed: %s", e.Action, e.Error)
	case broker.EventTriageDropped:
		// DROP is a successful no-op: the comment was recorded as
		// seen, but no reply / ticket / fix was produced. Surface
		// the truncated thread root so an operator can correlate
		// the drop with the originating EventTriageVerdict line.
		root := e.ThreadRoot
		if len(root) > 7 {
			root = root[:7]
		}
		return fmt.Sprintf("triage drop: PR #%d — %s", e.PRNumber, root)
	case broker.EventTriagerFallback:
		return triagerFallbackStatusMessage(e)
	case broker.EventRunResurrected:
		// AdoptRunByID reattached a previously-pruned terminal run.
		// Surface the run id (always populated) and the stage it parked
		// on so an operator scanning the Events Log can correlate the
		// resurrection with the retry proposal that caused it.
		if stage != "" {
			return fmt.Sprintf("run resurrected: %s (stage %s)", e.RunID, stage)
		}
		return "run resurrected: " + e.RunID
	default:
		return ""
	}
}

// triagerFallbackStatusMessage formats an EventTriagerFallback for the
// Events Log. The shape is "triager fallback: PR #<n> — <reason>"
// when both PR number and reason are populated, gracefully degrading
// when either piece is missing so the line stays parseable. Pulled
// out of brokerEventStatusMessage so the formatting is directly
// unit-testable.
//
// When the broker captured the model's raw stdout (parse-error and
// count-mismatch failure modes), a short trailing fragment is
// appended to the line so the operator can tell at a glance whether
// the model emitted prose, a half-formed JSON object, or refused
// outright — without flipping to structured logs. Newlines in the
// captured fragment are squashed to spaces so the Events Log stays
// one-line per entry.
func triagerFallbackStatusMessage(e broker.BrokerEvent) string {
	reason := strings.TrimSpace(e.FallbackReason)
	var base string
	switch {
	case e.PRNumber > 0 && reason != "":
		base = fmt.Sprintf("triager fallback: PR #%d — %s", e.PRNumber, reason)
	case e.PRNumber > 0:
		base = fmt.Sprintf("triager fallback: PR #%d", e.PRNumber)
	case reason != "":
		base = "triager fallback: " + reason
	default:
		base = "triager fallback"
	}
	if hint := triagerFallbackStdoutHint(e.FallbackStdoutTail); hint != "" {
		base += " — stdout: " + hint
	}
	return base
}

// triagerFallbackStdoutHintMax bounds the inline stdout fragment
// appended to the Events Log line. Sized to fit on a typical
// terminal width without wrapping the rest of the entry; the full
// FallbackStdoutTail (capped at the broker side) remains available
// to consumers reading the BrokerEvent directly.
const triagerFallbackStdoutHintMax = 80

// triagerFallbackStdoutHint returns a short, single-line snippet
// derived from a captured stdout tail. Empty input → empty hint.
// Newlines, carriage returns, and tabs are squashed to single
// spaces so the Events Log stays one-line per entry; runs of
// whitespace collapse to a single space; the result is then
// truncated (rune-safe) to triagerFallbackStdoutHintMax with a
// trailing ellipsis when truncation actually happens.
func triagerFallbackStdoutHint(tail string) string {
	if tail == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(tail))
	prevSpace := false
	for _, r := range tail {
		switch r {
		case '\n', '\r', '\t':
			r = ' '
		}
		if r == ' ' {
			if prevSpace {
				continue
			}
			prevSpace = true
		} else {
			prevSpace = false
		}
		b.WriteRune(r)
	}
	cleaned := strings.TrimSpace(b.String())
	if cleaned == "" {
		return ""
	}
	runes := []rune(cleaned)
	if len(runes) <= triagerFallbackStdoutHintMax {
		return cleaned
	}
	// Keep the trailing fragment — the parse-error landmark
	// (closing brace, model commentary) is at the END of the
	// captured tail, not the start. Prefix with "..." so the line
	// reader can tell the inline value is a fragment.
	return "..." + string(runes[len(runes)-triagerFallbackStdoutHintMax:])
}

// brokerEventToast returns a message + severity pair for surfacing a broker
// event as a transient toast. Returns an empty message when the event isn't
// worth surfacing so callers can skip the Add call unconditionally.
//
// The severity mapping matches the status-bar conventions: started,
// completed, and gate-approved events use Info; stage failures use Error
// (30s TTL) so operators have extra time to read them before the stack
// auto-dismisses; gate rejections use Warning — a rejection is a routine
// retry signal, not a crash, so it doesn't warrant the longer Error TTL.
// Task-level events (TaskCompleted/TaskFailed) are deliberately excluded —
// they're already delivered via PipelineCompleteMsg/PipelineErrorMsg and
// routing them here would double-toast the outcome.
//
// PR lifecycle events: EventPROpened and EventPRMerged are operator-
// facing milestones that justify a toast; EventPRPushed is also surfaced
// (Info) because the gap between push and gh pr create is exactly the
// place an operator wants visible feedback. EventPRClosed and
// EventPRReopened stay log-only — they're informational rather than
// actionable. EventPRCreationFailed is an Error: the pipeline succeeded
// but the PR didn't open, and the operator needs to act (push manually
// or fix auth) before the change ships.
func brokerEventToast(msg pipeline.BrokerEventMsg) (string, toast.Severity, bool) {
	e := msg.Event
	stage := string(e.Stage)
	switch e.Type {
	case broker.EventStageStarted:
		return "stage started: " + stage, toast.SeverityInfo, true
	case broker.EventStageCompleted:
		return "stage completed: " + stage, toast.SeverityInfo, true
	case broker.EventStageFailed:
		return "stage failed: " + stage, toast.SeverityError, true
	case broker.EventGateApproved:
		return "gate approved: " + stage, toast.SeverityInfo, true
	case broker.EventGateRejected:
		return "gate rejected: " + stage, toast.SeverityWarning, true
	case broker.EventPRPushed:
		if e.Branch != "" {
			return "branch pushed: " + e.Branch, toast.SeverityInfo, true
		}
		return "branch pushed", toast.SeverityInfo, true
	case broker.EventPROpened:
		if e.PRNumber > 0 {
			return fmt.Sprintf("PR opened: #%d", e.PRNumber), toast.SeverityInfo, true
		}
		return "PR opened", toast.SeverityInfo, true
	case broker.EventPRMerged:
		if e.PRNumber > 0 {
			return fmt.Sprintf("PR merged: #%d", e.PRNumber), toast.SeverityInfo, true
		}
		return "PR merged", toast.SeverityInfo, true
	case broker.EventPRCreationFailed:
		// Error severity: the change shipped but the PR didn't open, so
		// the operator needs to do something before review can start.
		// Reason is included verbatim so they can diagnose without
		// flipping to logs.
		if e.PRFailureReason != "" {
			return "PR creation failed: " + e.PRFailureReason, toast.SeverityError, true
		}
		return "PR creation failed", toast.SeverityError, true
	case broker.EventDispatchFailed:
		return fmt.Sprintf("dispatch %s failed: %s", e.Action, e.Error), toast.SeverityWarning, true
	case broker.EventDispatchSucceeded:
		if strings.EqualFold(e.Action, "apply") {
			return "auto-fix applied: " + e.ArtifactRef, toast.SeverityInfo, true
		}
		return "", toast.SeverityInfo, false
	case broker.EventTriagerFallback:
		// Warning (not Error) because the fallback path still
		// produces a verdict — the agent keeps draining events. The
		// operator should see the LLM is unhealthy without the 30s
		// Error TTL implying the pipeline itself is broken.
		return triagerFallbackStatusMessage(e), toast.SeverityWarning, true
	default:
		return "", toast.SeverityInfo, false
	}
}

// brokerEventLoadingText returns a progress-style status string suitable for
// the animated loading placeholder. Returns empty for events that don't
// represent forward progress worth surfacing in-place.
func brokerEventLoadingText(e broker.BrokerEvent) string {
	stage := string(e.Stage)
	switch e.Type {
	case broker.EventStageStarted:
		return "Running stage: " + stage + "..."
	case broker.EventStageCompleted:
		return "Completed stage: " + stage + "..."
	case broker.EventGateStarted:
		return "Awaiting gate: " + stage + "..."
	default:
		return ""
	}
}

// minEventsSplitHeight is the smallest main-workspace height at which the
// pipeline column can be split vertically into pipeline + events panels
// without either panel rendering illegibly. Each panel needs border (2) plus
// a header (2 for the events panel, 2 for pipeline) plus at least one row of
// content, so ~10 rows is the floor. Below this we collapse back to a
// pipeline-only column and route events elsewhere (the events panel still
// holds its accumulated log; it just isn't rendered until the terminal grows
// tall enough to show it again).
const minEventsSplitHeight = 10

// canSplitEvents reports whether the pipeline column can be split vertically
// to show both the pipeline overview and the events log. Stricter than
// canSplit: it additionally requires enough vertical room for both panels
// to carry a header, border, and viewport content, AND requires LayoutFull
// so the events panel isn't advertised in layouts that don't render it.
//
// Without the LayoutFull guard, LayoutCompact (chat above pipeline,
// vertical stack) would still report eventsVisible=true here because its
// canSplit() is true — causing deriveHints to suggest "Tab: events" and
// the Tab handler to cycle focus into an off-screen events panel.
func (m Model) canSplitEvents(mainHeight int) bool {
	return m.canSplit() && m.layoutMode == LayoutFull && mainHeight >= minEventsSplitHeight
}

// eventsHeights returns the pipeline and events panel heights when the
// pipeline column is split vertically. The events panel is sized to
// effectiveSplitRatio of the column so the same operator-adjustable ratio
// drives both axes — adjusting [/] tightens or loosens the smaller panel
// in both the horizontal (chat:pipeline) and vertical (events:pipeline)
// dimensions.
//
// The two heights always sum to mainHeight — the shared border columns form
// the seam between them exactly like the chat/pipeline horizontal split.
func (m Model) eventsHeights(mainHeight int) (pipelineH, eventsH int) {
	ratio := m.effectiveSplitRatio()
	eventsH = int(float64(mainHeight) * ratio)
	// Keep the events panel above the legibility floor (2 border + 2 header
	// + 1 content row) so a tight ratio doesn't crush its rendering. The
	// upper bound (half the column) keeps tall pipelines breathing room.
	if eventsH < 5 {
		eventsH = 5
	}
	if eventsH > mainHeight/2 {
		eventsH = mainHeight / 2
	}
	pipelineH = mainHeight - eventsH
	if pipelineH < 1 {
		pipelineH = 1
		eventsH = mainHeight - pipelineH
	}
	return
}

// recalcSizes sets child model sizes based on current dimensions and whether
// the pipeline panel is visible. Focus state is reconciled alongside sizing so
// the borders stay consistent with m.focus after every window-size or
// visibility change.
//
// The top row is reserved for the persistent header bar and the bottom row
// for the persistent status bar, so the main workspace renders into
// mainHeight rows — two less than the terminal. Both bars always span the
// full width even when the workspace is split.
//
// When the terminal is too short to hold both pinned bars plus a workspace
// row, mainHeight drops to 0 and the renderer omits the workspace section
// entirely (View() gates on workspaceHeight > 0). Child sub-models still
// get a 1-row floor on their SetSize calls so their internal layouts stay
// well-formed for the next resize — chat's viewport/textarea split, for
// instance, assumes an inner height of at least 1 — but that sizing is
// internal state only; it does not put rows on screen at degenerate heights.
func (m *Model) recalcSizes() {
	// Refresh the layout mode first so any downstream sizing or rendering
	// branches see a tier consistent with the current width. Cheap (an enum
	// lookup) and harmless to recompute on every call, so we do it
	// unconditionally rather than guarding on width changes.
	m.layoutMode = calculateLayoutMode(m.width)

	mainHeight := m.height - m.headerbar.Height() - m.statusbar.Height()
	if mainHeight < 0 {
		mainHeight = 0
	}
	m.statusbar = m.statusbar.SetWidth(m.width)
	m.headerbar = m.headerbar.SetWidth(m.width)

	// Children always get at least 1 row so their internal geometry
	// (borders, textarea+viewport split, …) doesn't have to handle a
	// zero-row case. View() decides whether that internal render
	// actually reaches the screen, so a 1-row child sized behind a
	// 0-row workspace is invisible rather than overlapping the bars.
	childH := mainHeight
	if childH < 1 {
		childH = 1
	}

	// Dim the workspace whenever an overlay is masking it so the three
	// panels render with the subordinate border treatment and the
	// operator's eye is drawn to the overlay. The sub-models enforce
	// focus-trumps-dim internally, so a panel that's still "focused"
	// (shouldn't happen here — overlay install paths blur chat — but we
	// don't assume it) keeps its bright border.
	dimmed := m.overlay != nil
	// narrow is the LayoutNarrow tier — used by the pipeline sub-model to
	// suppress the metadata header. Pushed via SetNarrow at every site
	// that mutates m.pipeline so a future addition of a narrow render
	// path can't get a stale flag.
	narrow := m.layoutMode == LayoutNarrow

	if !m.canSplit() {
		// LayoutNarrow single-panel toggle: when the pipeline is visible
		// and available, let m.focus pick which of chat/pipeline owns the
		// screen. Tab in the root handler cycles focus between them.
		// Events is never rendered at this tier, so snap off it first.
		if m.narrowPipelineAvailable() {
			if m.focus == FocusEvents {
				m.focus = FocusPipeline
			}
			m.events = m.events.SetFocus(false).SetDimmed(dimmed)
			if m.focus == FocusPipeline {
				m.chat = m.chat.SetSize(m.width, childH).SetFocus(false).SetDimmed(dimmed)
				p := m.pipeline.SetSize(m.width, childH).SetFocus(true).SetDimmed(dimmed).SetNarrow(narrow)
				m.pipeline = &p
				return
			}
			m.focus = FocusChat
			p := m.pipeline.SetFocus(false).SetDimmed(dimmed).SetNarrow(narrow)
			m.pipeline = &p
			m.chat = m.chat.SetSize(m.width, childH).SetFocus(true).SetDimmed(dimmed)
			return
		}

		// Pipeline hidden, missing, or terminal too narrow to even render
		// a single pipeline panel — chat owns the full width. Force focus
		// back to chat so keystrokes don't continue routing to an
		// invisible pipeline panel, and blur the pipeline and events
		// sub-models so they don't retain focused-border state when the
		// terminal is later widened.
		m.focus = FocusChat
		if m.pipeline != nil {
			p := m.pipeline.SetFocus(false).SetDimmed(dimmed).SetNarrow(narrow)
			m.pipeline = &p
		}
		m.events = m.events.SetFocus(false).SetDimmed(dimmed)
		m.chat = m.chat.SetSize(m.width, childH).SetFocus(true).SetDimmed(dimmed)
		return
	}

	if m.layoutMode == LayoutCompact {
		// LayoutCompact: chat sits on top, pipeline below, both at full
		// width. The events panel is dropped — at 80–99 cols a third
		// vertically-stacked panel would crush every section's content.
		// Focus snaps off events for the same reason canSplitEvents=false
		// branches it: Tab must not stop on an off-screen panel.
		if m.focus == FocusEvents {
			m.focus = FocusPipeline
		}
		chatH, pipeH := m.verticalSplitHeights(mainHeight)
		// verticalSplitHeights returns (mainHeight, 0) when mainHeight < 2
		// — the stack physically can't hold two panels with their own
		// borders. Forcing pipeH up to 1 here would make chatH+pipeH
		// exceed mainHeight and spill the alt-screen buffer; fall back
		// to chat-only rendering instead. The View() Compact branch has
		// the symmetric guard so the join path matches.
		if pipeH < 1 {
			m.chat = m.chat.SetSize(m.width, childH).SetFocus(m.focus == FocusChat).SetDimmed(dimmed)
			p := m.pipeline.SetFocus(false).SetDimmed(dimmed).SetNarrow(narrow)
			m.pipeline = &p
			m.events = m.events.SetFocus(false).SetDimmed(dimmed)
			return
		}
		if chatH < 1 {
			chatH = 1
		}
		m.chat = m.chat.SetSize(m.width, chatH).SetFocus(m.focus == FocusChat).SetDimmed(dimmed)
		p := m.pipeline.SetSize(m.width, pipeH).SetFocus(m.focus == FocusPipeline).SetDimmed(dimmed).SetNarrow(narrow)
		m.pipeline = &p
		m.events = m.events.SetFocus(false).SetDimmed(dimmed)
		return
	}

	cw, pw := m.splitWidths()
	m.chat = m.chat.SetSize(cw, childH).SetFocus(m.focus == FocusChat).SetDimmed(dimmed)

	// Split the pipeline column vertically when the terminal has room for
	// both the pipeline overview and the events log. Below minEventsSplitHeight
	// the events panel is hidden (but still holds its accumulated log) and the
	// pipeline takes the full column — same pattern as the horizontal collapse.
	// The split decision uses the real mainHeight (not childH) so a terminal
	// that genuinely has zero workspace rows doesn't falsely pass the split
	// threshold on the back of the 1-row child floor.
	if m.canSplitEvents(mainHeight) {
		pipelineH, eventsH := m.eventsHeights(mainHeight)
		p := m.pipeline.SetSize(pw, pipelineH).SetFocus(m.focus == FocusPipeline).SetDimmed(dimmed).SetNarrow(narrow)
		m.pipeline = &p
		m.events = m.events.SetSize(pw, eventsH).SetFocus(m.focus == FocusEvents).SetDimmed(dimmed)
	} else {
		// Events panel doesn't fit — snap focus off it so Tab doesn't drop
		// into an invisible panel, and let the pipeline own the full column.
		if m.focus == FocusEvents {
			m.focus = FocusPipeline
		}
		p := m.pipeline.SetSize(pw, childH).SetFocus(m.focus == FocusPipeline).SetDimmed(dimmed).SetNarrow(narrow)
		m.pipeline = &p
		m.events = m.events.SetFocus(false).SetDimmed(dimmed)
	}
}

// cycleFocus advances keyboard focus to the next visible panel and returns
// the updated model plus any cursor-blink command the newly-focused panel
// produces. The cycle order is Chat → Pipeline → Events → Chat; Events is
// skipped when eventsVisible is false so the focus ring never stops on an
// off-screen panel.
//
// Each branch reconciles the three sub-models' focus flags so only one
// renders the focused border at a time.
func (m Model) cycleFocus(eventsVisible bool) (tea.Model, tea.Cmd) {
	switch m.focus {
	case FocusChat:
		m.focus = FocusPipeline
		m.chat.Blur()
		p := m.pipeline.SetFocus(true)
		m.pipeline = &p
		m.events = m.events.SetFocus(false)
		return m, nil
	case FocusPipeline:
		if eventsVisible {
			m.focus = FocusEvents
			p := m.pipeline.SetFocus(false)
			m.pipeline = &p
			m.events = m.events.SetFocus(true)
			return m, nil
		}
		// Events not visible — wrap straight back to chat.
		m.focus = FocusChat
		cmd := m.chat.Focus()
		p := m.pipeline.SetFocus(false)
		m.pipeline = &p
		return m, cmd
	case FocusEvents:
		m.focus = FocusChat
		cmd := m.chat.Focus()
		m.events = m.events.SetFocus(false)
		return m, cmd
	}
	return m, nil
}

// openDiagnosticOverlay swaps the current overlay (typically the history
// overlay that just emitted the selection) for the diagnostic detail
// pane scoped to runID. Callers must have already null-checked
// m.runStore — the history → detail transition already guarantees this,
// but the pane is useless without a store, so callers who invoke this
// from a different path should add their own guard.
//
// Returns the updated model and the FetchDiagnosticCmd so the detail
// view kicks off its data retrieval on the same tick it opens. Mirrors
// openHistoryOverlay's shape for uniformity.
//
// The NNTP dialer is constructed inline and is nil when m.nntpAddr is
// unset — the fetcher gracefully falls back to a RunStore-only view in
// that case, so tests that omit WithNNTPAddr still render a useful
// overlay.
func (m Model) openDiagnosticOverlay(runID string) (tea.Model, tea.Cmd) {
	w, h := m.overlayDimensions()
	dm := overlay.NewDiagnostic(runID, w, h)
	m.overlay = &dm
	// recalcSizes propagates the new overlay presence into the workspace
	// panels so their borders drop to the dim treatment while the modal
	// is masking the view. Sizes themselves don't change, but the dim
	// flag only flows through the sync helper — without this call the
	// panels would stay on the normal border even with the overlay open.
	m.recalcSizes()
	slog.Info("diagnostic overlay opened",
		"run_id", runID,
		"overlay_w", w,
		"overlay_h", h,
		"nntp_addr_set", m.nntpAddr != "",
	)
	return m, overlay.FetchDiagnosticCmd(m.runStore, m.diagnosticDialer(), runID)
}

// diagnosticDialer returns a DiagnosticNNTPDialer for the current
// nntpAddr, or nil when no addr is configured. Extracted so the
// construction logic (timeout, wrapping the concrete client as an
// interface) lives in one place rather than inline at every caller.
//
// The returned dialer honors the fetch context: cancellation aborts
// the dial in flight. A dial failure returns an error to the fetcher,
// which logs-and-degrades rather than propagating the failure to the
// operator as a hard error.
func (m Model) diagnosticDialer() overlay.DiagnosticNNTPDialer {
	if m.nntpAddr == "" {
		return nil
	}
	addr := m.nntpAddr
	return func(ctx context.Context) (overlay.DiagnosticNNTPClient, error) {
		client, err := nntp.DialContext(ctx, addr)
		if err != nil {
			return nil, err
		}
		return client, nil
	}
}

// openHistoryOverlay is the shared entry point for /history and Ctrl+Y.
// Dedup prevents the two UI affordances from drifting apart and lets
// tests exercise a single code path. Callers must have already
// null-checked m.runStore. When the history overlay is already active
// the call is a no-op so re-triggering the keybind doesn't flicker the
// panel.
func (m Model) openHistoryOverlay() (tea.Model, tea.Cmd) {
	if _, ok := m.overlay.(*overlay.HistoryModel); ok {
		slog.Info("history overlay already active, no-op")
		return m, nil
	}
	w, h := m.overlayDimensions()
	hm := overlay.NewHistory(w, h)
	m.overlay = &hm
	m.recalcSizes()
	slog.Info("history overlay opened",
		"overlay_w", w,
		"overlay_h", h,
	)
	return m, overlay.FetchHistoryCmd(m.runStore)
}

// isCtrlKey reports whether a key-press event represents the bare
// Ctrl+<letter> combination (no additional modifiers). Different terminal
// emulators and bubbletea transport paths populate tea.KeyPressMsg
// differently — some set Text so String() resolves to "ctrl+l", some set
// Mod+Code with no Text, and some deliver the raw ASCII control byte in
// Code with neither Mod nor Text. A single String() check misses the
// latter two cases, so this matcher accepts any of the three
// representations:
//
//  1. msg.String() == str (Text populated, or Mod+Code round-trips through
//     Keystroke() to the same literal). Keystroke() prefixes every active
//     modifier, so "ctrl+shift+l" and "ctrl+alt+c" never compare equal to
//     the bare "ctrl+l" / "ctrl+c" literals — this branch is already
//     strict about extra modifiers.
//  2. msg.Mod is exactly ModCtrl (no Shift/Alt/Meta/etc.) and Code carries
//     the lowercase letter. Equality — not Contains — because Contains
//     would accept Ctrl+Shift+<letter> and Ctrl+Alt+<letter> as plain
//     Ctrl+<letter>, silently quitting or opening overlays on chords the
//     user didn't intend.
//  3. msg.Code carries the raw ASCII control byte (e.g. 0x0c for Ctrl+L)
//     AND no modifier flags are set. The raw-byte path exists for
//     transports that deliver the byte with Mod cleared; if Mod is
//     populated we want branch (2) to handle it instead, so requiring
//     Mod == 0 here prevents a Mod-carrying chord from slipping through
//     on Code alone.
//
// The letter argument is the lowercase rune ('l', 's', 'c'); rawCode is the
// matching control byte (0x0c, 0x13, 0x03); str is the canonical stringified
// form ("ctrl+l", "ctrl+s", "ctrl+c") used for the fast path.
func isCtrlKey(msg tea.KeyPressMsg, letter rune, rawCode rune, str string) bool {
	if msg.String() == str {
		return true
	}
	if msg.Mod == tea.ModCtrl && msg.Code == letter {
		return true
	}
	if msg.Mod == 0 && msg.Code == rawCode {
		return true
	}
	return false
}

// Update handles messages.
func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {

	// Overlay dismiss: close overlay and return focus to underlying panels.
	case overlay.OverlayDismissMsg:
		// Debug-level lifecycle trace — pairs with the Ctrl+L "overlay
		// assigned" log so the open/close edges are both visible under
		// --verbose without flooding the default log.
		slog.Debug("overlay dismissed",
			"had_overlay", m.overlay != nil,
		)
		m.overlay = nil
		// Lift the dim treatment off the workspace panels now that the
		// overlay is gone — recalcSizes re-reads m.overlay and pushes
		// dimmed=false through the SetDimmed sync.
		m.recalcSizes()
		return m, nil

	// Logs tick: forward to overlay if active.
	case overlay.LogsTickMsg:
		if m.overlay != nil {
			var cmd tea.Cmd
			m.overlay, cmd = updateOverlay(m.overlay, msg)
			return m, cmd
		}
		return m, nil

	// Status fetched: forward to overlay if active.
	case overlay.StatusFetchedMsg:
		if m.overlay != nil {
			var cmd tea.Cmd
			m.overlay, cmd = updateOverlay(m.overlay, msg)
			return m, cmd
		}
		return m, nil

	// History fetched: forward to overlay if active. A history fetch that
	// lands after the user has dismissed the overlay is simply dropped —
	// reopening Ctrl+Y issues a fresh fetch.
	case overlay.HistoryFetchedMsg:
		if m.overlay != nil {
			var cmd tea.Cmd
			m.overlay, cmd = updateOverlay(m.overlay, msg)
			return m, cmd
		}
		return m, nil

	// Run selected: swap the history overlay for the diagnostic detail
	// pane so the operator can drill into the stage history of the run
	// they highlighted. The history → detail transition is deliberately
	// synchronous — we don't dismiss + re-open with a fresh keystroke,
	// we rebind m.overlay in place so the selection feels seamless.
	//
	// Gated on m.runStore being non-nil for the same reason /history is
	// gated: the pane is useless without a backing store. In practice
	// this branch is unreachable with a nil store (you can't select from
	// a history overlay that never opened), but the guard makes the
	// invariant explicit for future refactors.
	case overlay.RunSelectedMsg:
		if m.runStore == nil {
			m.overlay = nil
			m.recalcSizes()
			return m, nil
		}
		return m.openDiagnosticOverlay(msg.RunID)

	// Diagnostic fetched: forward to overlay if active. A diagnostic
	// fetch that lands after the user has dismissed the overlay is
	// silently dropped — reopening from /history issues a fresh fetch.
	case overlay.DiagnosticFetchedMsg:
		if m.overlay != nil {
			var cmd tea.Cmd
			m.overlay, cmd = updateOverlay(m.overlay, msg)
			return m, cmd
		}
		return m, nil

	// Substrate health heartbeat: kick off a fresh fetch. The next tick is
	// scheduled from HealthFetchedMsg so a slow fetch never overlaps itself.
	case HealthTickMsg:
		return m, fetchHealthCmd(m.subMgr)

	// Substrate health results: push into the status bar and arm the next
	// tick. If the fetch returned no services (manager was nil), we still
	// drain the message but skip scheduling — the loop is effectively off.
	case HealthFetchedMsg:
		m.statusbar = m.statusbar.SetServices(msg.Services)
		return m, healthTickCmd(m.subMgr)

	// Toast expiration tick: forward to the sub-model, which prunes
	// expired toasts and returns the next TickCmd. Re-arming from here
	// keeps the loop alive even when the stack is empty — an empty
	// Update is cheap, and we don't want to lose the tick cadence and
	// then need to bootstrap it again when a toast is added.
	case toast.TickMsg:
		var cmd tea.Cmd
		m.toasts, cmd = m.toasts.Update(msg)
		return m, cmd

	case tea.WindowSizeMsg:
		// Terminals emit WindowSizeMsg unconditionally at startup and on
		// every SIGWINCH, including redundant ones where the reported size
		// matches what we already have. Only treat size changes as real
		// resizes — redundant messages must not dismiss overlays or
		// re-run layout math, otherwise pressing Ctrl+L right before a
		// stray resize event would make the overlay appear to flicker
		// closed on its own.
		resized := msg.Width != m.width || msg.Height != m.height
		if resized {
			m.width = msg.Width
			m.height = msg.Height
			// Dismiss overlay on a real resize — its panel was sized for
			// the old dimensions so the user reopens at the new size.
			// Clear the overlay BEFORE recalcSizes so the dim flag is
			// lifted off the workspace panels in the same pass;
			// otherwise the panels would stay dimmed after a resize
			// that killed the overlay.
			m.overlay = nil
			m.recalcSizes()
		}
		if !m.ready {
			m.ready = true
			m.chat = m.chat.AddMessage(chat.Message{
				Role:    "system",
				Content: "honeycomb — type /help for commands, or just start talking",
				Time:    time.Now(),
			})
		}
		return m, nil

	case chat.RunCommandMsg:
		// emitSystem writes a terminal system line for this /run attempt.
		// When a tool-execution placeholder is active (i.e. the operator
		// confirmed a start_pipeline proposal), the placeholder is
		// replaced in-place so the chat history shows a single line
		// ("done" or the failure reason) rather than leaving the
		// spinner orphaned next to a later failure message. Direct
		// /run invocations have no placeholder and simply append.
		emitSystem := func(content string) {
			final := chat.Message{Role: "system", Content: content, Time: time.Now()}
			if m.toolPlaceholderAt >= 0 {
				m.chat = m.chat.ReplaceMessageAt(m.toolPlaceholderAt, final)
				m.toolPlaceholderAt = -1
			} else {
				m.chat = m.chat.AddMessage(final)
			}
		}
		if m.setupPipeline == nil {
			emitSystem("pipeline not configured")
			return m, nil
		}
		// Use cancelRun to detect a running broker — pipeline panel may
		// persist after completion but the broker goroutine is what matters.
		if m.cancelRun != nil {
			emitSystem("pipeline already running")
			return m, nil
		}
		// Create the cancellable context before setup so both SetupPipeline
		// and Broker.Run share the same cancellation path.
		runCtx, cancel := context.WithCancel(context.Background())
		run, err := m.setupPipeline(runCtx, msg.TicketID)
		if err != nil {
			cancel() // release context resources
			emitSystem("pipeline setup failed: " + err.Error())
			return m, nil
		}
		// Setup succeeded. Only now is it safe to replace a pending
		// tool placeholder with a "done" marker — the coordinator's
		// start_pipeline proposal has actually succeeded. Direct /run
		// invocations skip this (placeholder index is -1) and rely on
		// the pipeline-started toast below for feedback instead.
		if m.toolPlaceholderAt >= 0 {
			emitSystem(fmt.Sprintf("Start a pipeline for ticket %s — done", msg.TicketID))
		}
		m.cancelRun = cancel
		// Pipeline lifecycle events go to the toast system instead of
		// chat so the conversation stays focused on operator/coordinator
		// exchanges. Toasts carry the same information with a shorter
		// visual lifetime.
		m.toasts = m.toasts.Add("pipeline started: "+run.TaskID, toast.SeverityInfo)
		// Reset the events log so the panel reflects only the new run's
		// broker events — stale stage-started/completed lines from prior
		// runs would otherwise confuse what progress belongs to what task.
		m.events = m.events.Clear()
		// Close old pipeline listener before replacing to prevent goroutine leak.
		if m.pipeline != nil {
			m.pipeline.Close()
		}
		p := pipeline.New(run.Config, run.TaskID, run.TicketID, run.NNTPAddr, run.Observer)
		m.pipeline = &p
		// Hydrate the synthetic PR pseudo-stage from the persisted PRState
		// so a TUI restart that re-attaches to a run with an already-open
		// PR shows the row immediately, before any live event lands. The
		// fetch is async (see hydratePRStateCmd) so a stalled Dolt read
		// can't block the Bubble Tea update path during adoption — the
		// row materialises a beat late if the store is slow rather than
		// freezing the TUI. The runstore is optional (nil in tests); the
		// cmd returns nil in that case, which tea.Batch tolerates.
		hydrateCmd := hydratePRStateCmd(m.runStore, run.TaskID)
		m.pipeVisible = true
		// Initialize pipeline state for coordinator, independent of UI panel.
		var initStages []coordinator.StageStatus
		for _, stage := range run.Config.Order {
			initStages = append(initStages, coordinator.StageStatus{Name: string(stage), State: "pending"})
		}
		m.pipelineState = &coordinator.PipelineContext{
			TaskID:   run.TaskID,
			TicketID: run.TicketID,
			Stages:   initStages,
		}
		if run.RetryFunc != nil || run.RerouteFunc != nil || run.ApproveFunc != nil || run.RejectFunc != nil || run.RequestChangesFunc != nil {
			m.activeBroker = &pipelineActions{
				retry:          run.RetryFunc,
				reroute:        run.RerouteFunc,
				approve:        run.ApproveFunc,
				reject:         run.RejectFunc,
				requestChanges: run.RequestChangesFunc,
				taskID:         run.TaskID,
			}
		}
		m.focus = FocusPipeline
		m.recalcSizes()
		m.chat.Blur()
		return m, tea.Batch(m.pipeline.Init(), runPipelineCmd(runCtx, run), hydrateCmd)

	case chat.PipelineCommandMsg:
		if m.pipeline == nil {
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "no pipeline active", Time: time.Now(),
			})
			return m, nil
		}
		m.pipeVisible = true
		m.focus = FocusPipeline
		m.recalcSizes()
		m.chat.Blur()
		return m, nil

	case chat.HistoryCommandMsg:
		// /history and Ctrl+Y share the same entry point so the path
		// taken — slash-command vs. keybinding — can't diverge in
		// behaviour. See openHistoryOverlay for the gating / dispatch.
		slog.Info("/history command entered",
			"overlay_nil", m.overlay == nil,
			"run_store_nil", m.runStore == nil,
		)
		if m.runStore == nil {
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "history unavailable: run store not configured", Time: time.Now(),
			})
			return m, nil
		}
		return m.openHistoryOverlay()

	case chat.ChangesCommandMsg:
		// /changes is only meaningful against a waiting manual gate — there
		// is nowhere to post feedback against a running or completed stage.
		// Guard on the pipeline model's own record of active gates so the
		// command can't silently no-op into a broker call that would fail
		// with a "not gated" error.
		if m.pipeline == nil {
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "no pipeline active", Time: time.Now(),
			})
			return m, nil
		}
		stage, ok := m.pipeline.ActiveGatedStage()
		if !ok {
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "/changes is only available when a manual gate is waiting", Time: time.Now(),
			})
			return m, nil
		}
		if m.activeBroker == nil || m.activeBroker.requestChanges == nil {
			// Defensive: the pipeline reports a waiting gate but we have no
			// request-changes callback wired through. This should be impossible
			// in a production setup (broker callbacks are installed alongside
			// the pipeline observer) but surfacing a clear error beats silently
			// posting an article the broker can't act on.
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "/changes: request-changes callback unavailable", Time: time.Now(),
			})
			return m, nil
		}
		if m.gateActionPending {
			// Single-flight: same guard as a/r so a second /changes while the
			// first is still in-flight doesn't double-post the article.
			return m, nil
		}
		m.gateActionPending = true
		m.chat = m.chat.AddMessage(chat.Message{
			Role:        "system",
			Time:        time.Now(),
			IsLoading:   true,
			LoadingText: "Requesting changes on " + string(stage.Name) + "...",
		})
		m.toolPlaceholderAt = m.chat.MessageCount() - 1
		requestChanges := m.activeBroker.requestChanges
		return m, tea.Batch(
			rejectWithFeedbackCmd(m.pipeline.NNTPAddr(), m.pipeline.TaskID(), m.pipeline.TicketID(), stage, msg.Feedback, requestChanges),
			m.chat.SpinnerTick(),
		)

	case PipelineCompleteMsg:
		if m.cancelRun != nil {
			m.cancelRun() // release context resources
			m.cancelRun = nil
		}
		m.pendingProposal = nil
		m.pipelineState = nil
		// activeBroker stays alive so operator post-mortem actions
		// (/retry, /reroute, /approve, /reject) can still reach the
		// broker, which resurrects the terminal run from the RunStore
		// via AdoptRunByID. The next /run replaces activeBroker with
		// the new run's callbacks, so stale handles don't leak.
		// Operator-initiated cancel already unwound state and toasted
		// "pipeline cancelled" — the broker's follow-up complete/error
		// signal is just the goroutine settling, not a new outcome.
		// Swallow the second toast so the user sees one lifecycle event.
		if m.cancelInFlight {
			m.cancelInFlight = false
			return m, nil
		}
		// Completion goes to the toast system (Info severity) instead of
		// chat; operators get a transient cue without the chat history
		// accumulating one line per pipeline run.
		m.toasts = m.toasts.Add("pipeline complete for "+msg.TicketID, toast.SeverityInfo)
		return m, nil

	case PipelineErrorMsg:
		if m.cancelRun != nil {
			m.cancelRun()
			m.cancelRun = nil
		}
		m.pendingProposal = nil
		m.pipelineState = nil
		// activeBroker stays alive — see PipelineCompleteMsg for the
		// rationale. Post-mortem approvals are the primary motivation:
		// after retries exhaust, the operator may want to override the
		// failed gate verdict, and the broker's ApproveGate resurrection
		// path needs a live callback handle to do so.
		// See PipelineCompleteMsg — same suppression for the error path,
		// since broker.Run may surface ctx.Err() as an error after a
		// user-initiated cancel.
		if m.cancelInFlight {
			m.cancelInFlight = false
			return m, nil
		}
		// Failures get Error severity so operators have the longer 30s
		// TTL to read the message before it dismisses — pipeline errors
		// are typically the cue to decide whether to retry or abandon.
		m.toasts = m.toasts.Add("pipeline failed: "+msg.Err.Error(), toast.SeverityError)
		return m, nil

	case PipelineCancelRequestedMsg:
		// Emitted by executeProposalCmd when the operator confirms a
		// cancel_pipeline proposal. Mirror the PipelineErrorMsg teardown
		// (cancelRun, clear activeBroker/pendingProposal/pipelineState) so
		// the running goroutine unwinds and future coordinator state-
		// sensitive branches reflect the idle pipeline. The Executing...
		// loading placeholder that the proposal-confirmation handler
		// appended is replaced in-place so the chat history reads
		// "Cancelled pipeline" rather than leaving an orphaned spinner.
		final := chat.Message{Role: "system", Time: time.Now()}
		if m.cancelRun == nil {
			// No active pipeline to cancel. Cancellation differs from
			// retry/reroute in that there is no /run handoff to suggest
			// — there's literally nothing to do — so the message stays
			// brief.
			final.Content = "action failed: no active pipeline to cancel"
		} else {
			m.cancelRun()
			m.cancelRun = nil
			m.activeBroker = nil
			m.pendingProposal = nil
			m.pipelineState = nil
			// Mark the follow-up PipelineCompleteMsg/PipelineErrorMsg as
			// stale so its toast (which would duplicate this one) is
			// dropped when the background runPipelineCmd finishes
			// unwinding.
			m.cancelInFlight = true
			// Info severity matches PipelineCompleteMsg — cancellation is
			// an expected lifecycle event, not a failure.
			m.toasts = m.toasts.Add("pipeline cancelled", toast.SeverityInfo)
			final.Content = "Cancel the running pipeline — done"
		}
		if m.toolPlaceholderAt >= 0 {
			m.chat = m.chat.ReplaceMessageAt(m.toolPlaceholderAt, final)
			m.toolPlaceholderAt = -1
		} else {
			m.chat = m.chat.AddMessage(final)
		}
		return m, nil

	case PipelineStartRequestedMsg:
		// Emitted by executeProposalCmd when the operator confirms a
		// start_pipeline proposal. Forward the ticket id to the /run
		// setup path verbatim — the chat.RunCommandMsg handler is
		// placeholder-aware and will replace the loading placeholder
		// with "done" on success or with the failure reason on any of
		// the "pipeline not configured" / "pipeline already running" /
		// "pipeline setup failed" branches. That ordering matters: the
		// previous implementation claimed "done" here before RunCommandMsg
		// ran, so a subsequent setup failure produced a false success
		// line in chat followed by the real failure. By deferring the
		// terminal message to after setupPipeline has actually
		// succeeded, the chat history matches reality.
		ticketID := msg.TicketID
		return m, func() tea.Msg { return chat.RunCommandMsg{TicketID: ticketID} }

	case chat.ChatRequestMsg:
		// Check for pending action confirmation.
		if m.pendingProposal != nil {
			proposal := m.pendingProposal
			m.pendingProposal = nil
			if strings.EqualFold(strings.TrimSpace(msg.Input), "yes") {
				m.chat = m.chat.AddMessage(chat.Message{
					Role:        "system",
					Time:        time.Now(),
					IsLoading:   true,
					LoadingText: "Executing: " + proposal.Description + "...",
				})
				m.toolPlaceholderAt = m.chat.MessageCount() - 1
				return m, tea.Batch(
					executeProposalCmd(m.activeBroker, proposal),
					m.chat.SpinnerTick(),
				)
			}
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "action cancelled", Time: time.Now(),
			})
			return m, nil
		}
		if m.chatPending {
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "waiting for response...", Time: time.Now(),
			})
			return m, nil
		}
		if m.chatter == nil {
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "chat not configured (set coordinator model in config)", Time: time.Now(),
			})
			return m, nil
		}
		// Cancel any previous in-flight chat request.
		if m.cancelChat != nil {
			m.cancelChat()
		}
		chatCtx, cancelChat := context.WithCancel(context.Background())
		m.cancelChat = cancelChat
		m.chatPending = true
		m.chat = m.chat.AddMessage(chat.Message{
			Role:        "coordinator",
			Time:        time.Now(),
			IsLoading:   true,
			LoadingText: "Thinking...",
		})
		m.chatPlaceholderAt = m.chat.MessageCount() - 1
		return m, tea.Batch(
			chatCmd(chatCtx, m.chatter, m.toolSet, msg, snapshotPipelineState(m.pipelineState)),
			m.chat.SpinnerTick(),
		)

	case ChatResponseMsg:
		m.chatPending = false
		m.cancelChat = nil
		m.chat = m.chat.ReplaceMessageAt(m.chatPlaceholderAt, chat.Message{
			Role: "coordinator", Content: msg.Content, Time: time.Now(),
		})
		m.chatPlaceholderAt = -1
		if msg.Proposal != nil {
			m.pendingProposal = msg.Proposal
			m.chat = m.chat.AddMessage(chat.Message{
				Role:    "system",
				Content: fmt.Sprintf("Proposed: %s. Type yes to confirm.", msg.Proposal.Description),
				Time:    time.Now(),
			})
		}
		return m, nil

	case ChatErrorMsg:
		m.chatPending = false
		m.cancelChat = nil
		m.chat = m.chat.ReplaceMessageAt(m.chatPlaceholderAt, chat.Message{
			Role: "system", Content: "chat error: " + msg.Err.Error(), Time: time.Now(),
		})
		m.chatPlaceholderAt = -1
		return m, nil

	case ToolResultMsg:
		final := chat.Message{Role: "system", Time: time.Now()}
		if msg.Err != nil {
			final.Content = "action failed: " + msg.Err.Error()
		} else {
			final.Content = msg.Content
		}
		// Prefer replacing the loading placeholder so the executing line
		// transitions in-place; fall back to appending if no placeholder
		// was tracked (e.g. proposals routed before the loading indicator
		// was wired through a given path).
		if m.toolPlaceholderAt >= 0 {
			m.chat = m.chat.ReplaceMessageAt(m.toolPlaceholderAt, final)
			m.toolPlaceholderAt = -1
		} else {
			m.chat = m.chat.AddMessage(final)
		}
		// Clear the single-flight flag set by gate approve/reject dispatch.
		// Harmless when cleared by other ToolResultMsg sources — the flag
		// is only set by gate actions.
		m.gateActionPending = false
		return m, nil

	case pipeline.PipelineStartMsg:
		if m.pipeline != nil {
			m.pipeline.Close()
		}
		// Mirror the /run path's lifecycle toast so coordinator-driven
		// starts get the same transient "pipeline started: <id>" cue that
		// chat-initiated runs do. Without this the operator has no visual
		// acknowledgement that a coordinator-requested run actually kicked
		// off — the panel appears, but nothing signals the transition.
		m.toasts = m.toasts.Add("pipeline started: "+msg.RunID, toast.SeverityInfo)
		// Reset the events log for the new run — same rationale as the
		// /run path, so stale events don't bleed across task boundaries.
		m.events = m.events.Clear()
		p := pipeline.New(msg.Config, msg.RunID, msg.TicketID, msg.NNTPAddr, msg.Observer)
		m.pipeline = &p
		// Mirror the /run path's PR-state hydration so coordinator-driven
		// starts that re-adopt an in-flight run also surface the PR row
		// immediately. Async via tea.Cmd so a stalled Dolt read can't
		// freeze the Bubble Tea update loop on adoption — see
		// hydratePRStateCmd for the bounded-timeout rationale.
		hydrateCmd := hydratePRStateCmd(m.runStore, msg.RunID)
		m.pipeVisible = true
		m.focus = FocusPipeline
		m.recalcSizes()
		m.chat.Blur()
		return m, tea.Batch(m.pipeline.Init(), hydrateCmd)

	case prHydrationFetchedMsg:
		// Hydration result from a background runstore.Get fired during
		// pipeline adoption. applyPRHydration drops the result if the
		// pipeline was replaced or torn down between issuing the fetch
		// and the message arriving so PR state from a prior run can't
		// bleed into the active panel.
		m = m.applyPRHydration(msg)
		return m, nil

	case pipeline.PipelineDismissMsg:
		m.pipeVisible = false
		m.focus = FocusChat
		m.recalcSizes()
		cmd := m.chat.Focus()
		return m, cmd

	case pipeline.BrokerEventMsg:
		// If a coordinator request is in-flight, overlay the stage status
		// onto the animated placeholder so the user sees forward progress
		// in-place without losing the Thinking... cue. We re-verify the
		// tracked index still points to a loading message before touching
		// it, guarding against unexpected insertions that stale the index.
		progress := brokerEventLoadingText(msg.Event)
		if progress != "" && m.chatPending {
			m.chat = m.chat.UpdateLoadingTextAt(m.chatPlaceholderAt, progress)
		}
		// Manual approval gates stall the pipeline until a human acts.
		// Surface them as a system message in the chat history so the
		// operator sees the prompt even when their attention is on the
		// chat viewport rather than the pipeline panel. Other gate modes
		// (auto-approve, etc.) don't need this — only "manual" requires
		// operator input.
		if msg.Event.Type == broker.EventGateStarted && msg.Event.GateMode == "manual" {
			// Fallback to ASCII "->" on non-UTF-8 locales so the prompt
			// stays legible — consistent with the chat prompt's glyph
			// handling (see chat.promptGlyph).
			arrow := "→"
			if !style.SupportsUTF8() {
				arrow = "->"
			}
			// Prefer the event's Timestamp so the chat message aligns
			// with the gate-start time the broker recorded; only fall
			// back to time.Now() if the event didn't carry a timestamp.
			ts := msg.Event.Timestamp
			if ts.IsZero() {
				ts = time.Now()
			}
			m.chat = m.chat.AddMessage(chat.Message{
				Role:    "system",
				Content: fmt.Sprintf("Gate waiting for approval on %s. Type yes/no or use Tab %s a/r.", string(msg.Event.Stage), arrow),
				Time:    ts,
			})
		}
		// Route stage progress to the Events Log panel instead of chat so
		// the chat history stays conversational. Empty strings (events that
		// aren't worth surfacing) are dropped by AddEvent itself.
		if statusMsg := brokerEventStatusMessage(msg); statusMsg != "" {
			m.events = m.events.AddEvent(statusMsg)
		}
		// Parallel toast: surface the same transition as a transient
		// overlay so the user sees progress at a glance without scrolling
		// the events log. Toasts dismiss automatically, so a busy pipeline
		// doesn't leave a trail of stale notifications behind.
		if toastMsg, severity, ok := brokerEventToast(msg); ok {
			m.toasts = m.toasts.Add(toastMsg, severity)
		}
		// Update pipeline state for coordinator (independent of UI panel).
		m.updatePipelineState(msg.Event)
		if m.pipeline != nil {
			var cmd tea.Cmd
			p := *m.pipeline
			p, cmd = p.Update(msg)
			m.pipeline = &p
			return m, cmd
		}
		return m, nil

	case pipeline.TickMsg:
		if m.pipeline != nil {
			var cmd tea.Cmd
			p := *m.pipeline
			p, cmd = p.Update(msg)
			m.pipeline = &p
			return m, cmd
		}
		return m, nil

	case pipeline.SpinnerTickMsg:
		// Forward the 100ms Braille-spinner tick to the pipeline sub-model so
		// it can advance the animation frame and re-issue the next tick. Without
		// this case the spinner stays frozen on frame 0 for the duration of a
		// run — the pipeline component schedules the first tick when a stage
		// enters StateRunning, but the tick never reaches it to either rotate
		// the frame or reschedule itself, so the loop dies on the first hop.
		if m.pipeline != nil {
			var cmd tea.Cmd
			p := *m.pipeline
			p, cmd = p.Update(msg)
			m.pipeline = &p
			return m, cmd
		}
		return m, nil

	case pipeline.ArticleFetchedMsg:
		if m.pipeline != nil {
			var cmd tea.Cmd
			p := *m.pipeline
			p, cmd = p.Update(msg)
			m.pipeline = &p
			return m, cmd
		}
		return m, nil

	case pipeline.GateApproveMsg:
		// `a` in the pipeline panel no longer dispatches approval directly;
		// instead it pivots into the chat pane and pre-fills the /approve
		// slash command so the operator can optionally add a rationale
		// before confirming with Enter. This keeps approval symmetric with
		// /changes (both route through chat) and gives manual approvals a
		// durable justification trail without forcing operators who have
		// nothing to add to type anything more than a + Enter.
		if m.activeBroker == nil || m.activeBroker.approve == nil {
			return m, nil
		}
		// Guard on a waiting manual gate so `a` pressed in a stale focus
		// state can't silently pre-fill the textarea against a gate that
		// already advanced — the command would then fire against a
		// non-gated task and the broker would reject it with a confusing
		// error. The ApproveCommandMsg handler re-checks the guard when
		// Enter fires, closing the race between prompt and dispatch.
		if m.pipeline == nil {
			return m, nil
		}
		if _, ok := m.pipeline.ActiveGatedStage(); !ok {
			return m, nil
		}
		// Single-flight: if a prior /approve is still in flight, don't
		// clobber the textarea or surface a second prompt.
		if m.gateActionPending {
			return m, nil
		}
		// Pivot focus to chat so the pre-filled command is immediately
		// editable. Blur the pipeline panel in the same transition so its
		// border reflects the new focus owner.
		m.focus = FocusChat
		p := m.pipeline.SetFocus(false)
		m.pipeline = &p
		focusCmd := m.chat.Focus()
		m.chat.SetInput("/approve ")
		m.chat = m.chat.AddMessage(chat.Message{
			Role: "system", Content: "Enter rationale for approval (optional), then press Enter to confirm.", Time: time.Now(),
		})
		return m, focusCmd

	case chat.ApproveCommandMsg:
		// /approve is only meaningful against a waiting manual gate —
		// mirrors the /changes guard rail. Without a pipeline or gated
		// stage there's nowhere to post the verdict article.
		if m.pipeline == nil {
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "no pipeline active", Time: time.Now(),
			})
			return m, nil
		}
		stage, ok := m.pipeline.ActiveGatedStage()
		if !ok {
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "/approve is only available when a manual gate is waiting", Time: time.Now(),
			})
			return m, nil
		}
		if m.activeBroker == nil || m.activeBroker.approve == nil {
			// Defensive: pipeline reports a waiting gate but no callback is
			// wired. Surface a clear error instead of silently posting an
			// article the broker can't act on.
			m.chat = m.chat.AddMessage(chat.Message{
				Role: "system", Content: "/approve: approve callback unavailable", Time: time.Now(),
			})
			return m, nil
		}
		if m.gateActionPending {
			// Single-flight: same guard as /changes and the old a/r path.
			return m, nil
		}
		m.gateActionPending = true
		m.chat = m.chat.AddMessage(chat.Message{
			Role:        "system",
			Time:        time.Now(),
			IsLoading:   true,
			LoadingText: "Approving " + string(stage.Name) + "...",
		})
		m.toolPlaceholderAt = m.chat.MessageCount() - 1
		approve := m.activeBroker.approve
		return m, tea.Batch(
			approveWithRationaleCmd(m.pipeline.NNTPAddr(), m.pipeline.TaskID(), m.pipeline.TicketID(), stage, msg.Rationale, approve),
			m.chat.SpinnerTick(),
		)

	case pipeline.GateRejectMsg:
		if m.activeBroker == nil || m.activeBroker.reject == nil {
			return m, nil
		}
		if m.gateActionPending {
			return m, nil
		}
		m.gateActionPending = true
		m.chat = m.chat.AddMessage(chat.Message{
			Role:        "system",
			Time:        time.Now(),
			IsLoading:   true,
			LoadingText: "Rejecting manual gate...",
		})
		m.toolPlaceholderAt = m.chat.MessageCount() - 1
		reject := m.activeBroker.reject
		return m, tea.Batch(
			func() tea.Msg {
				if err := reject(context.Background()); err != nil {
					return ToolResultMsg{Err: err}
				}
				return ToolResultMsg{Content: "Manual gate rejected. Stage routing will apply."}
			},
			m.chat.SpinnerTick(),
		)

	case tea.KeyPressMsg:
		// Ctrl+C handling follows a double-tap pattern:
		// 1. If chat input is non-empty, clear it and hint.
		// 2. If chat input is empty, the first tap starts a 1.5s window and hints.
		// 3. A second tap within the 1.5s window triggers the exit.
		if isCtrlKey(msg, 'c', 0x03, "ctrl+c") {
			now := time.Now()
			if m.chat.InputValue() != "" {
				m.chat.SetInput("")
				// Pin the toast lifetime to ctrlCExitWindow so the "press
				// again" instruction disappears alongside the window it
				// describes — a stale 10s default would keep the hint on
				// screen long after a second tap stops being honored.
				m.toasts = m.toasts.AddWithTTL("Press Ctrl+C again to exit", toast.SeverityInfo, ctrlCExitWindow)
				// Arm the exit window now: the toast just promised that the
				// next Ctrl+C will exit, so a second tap within ctrlCExitWindow
				// must actually quit. Resetting to the zero time here would
				// require a third press and silently break the prompt.
				m.lastCtrlC = now
				return m, nil
			}

			if now.Sub(m.lastCtrlC) < ctrlCExitWindow {
				if m.cancelChat != nil {
					m.cancelChat()
				}
				if m.cancelRun != nil {
					m.cancelRun()
				}
				return m, tea.Quit
			}

			m.lastCtrlC = now
			m.toasts = m.toasts.AddWithTTL("Press Ctrl+C again to exit", toast.SeverityInfo, ctrlCExitWindow)
			return m, nil
		}

		// Any non-Ctrl+C keypress resets the "pending exit" window.
		m.lastCtrlC = time.Time{}

		// Ctrl+L opens logs overlay (no-op if already showing logs).
		if isCtrlKey(msg, 'l', 0x0c, "ctrl+l") {
			// Debug-level so the trace is available under --verbose for
			// troubleshooting overlay lifecycle without polluting the
			// default operator log. Demoted in follow-up to hc-4wn.
			slog.Debug("Ctrl+L handler entered",
				"overlay_nil", m.overlay == nil,
				"ring_nil", m.ring == nil,
				"width", m.width,
				"height", m.height,
			)
			if _, ok := m.overlay.(*overlay.LogsModel); ok {
				slog.Debug("Ctrl+L no-op: logs overlay already active")
				return m, nil
			}
			if m.ring != nil {
				w, h := m.overlayDimensions()
				lm := overlay.NewLogs(m.ring, w, h)
				m.overlay = &lm
				m.recalcSizes()
				slog.Debug("Ctrl+L overlay assigned",
					"overlay_w", w,
					"overlay_h", h,
				)
				return m, lm.Init()
			}
			slog.Debug("Ctrl+L no-op: ring handler unavailable")
			return m, nil
		}

		// Ctrl+S opens status overlay (no-op if already showing status or no manager).
		if isCtrlKey(msg, 's', 0x13, "ctrl+s") {
			if _, ok := m.overlay.(*overlay.StatusModel); ok {
				return m, nil
			}
			if m.subMgr == nil {
				return m, nil
			}
			w, h := m.overlayDimensions()
			sm := overlay.NewStatus(w, h)
			m.overlay = &sm
			m.recalcSizes()
			return m, overlay.FetchStatusCmd(m.subMgr)
		}

		// Ctrl+Y opens the history overlay (no-op if already showing
		// history or no run store wired in). Mnemonic: histor"Y".
		//
		// Why not Ctrl+H: Ctrl+H sends ASCII BS (0x08), and the
		// ultraviolet decoder normalizes BS back to
		// {Code: 'h', Mod: ModCtrl} (see decoder.go:1133-1134). On
		// terminals configured to send BS for Backspace (xterm's
		// backspace-sends-BS mode, some tmux configs), pressing
		// Backspace becomes indistinguishable from Ctrl+H at the
		// KeyPressMsg layer — binding Ctrl+H would hijack backspace
		// in chat/filter inputs and break basic editing. Ctrl+Y's
		// raw byte is 0x19 (EM), which no common key emits, so the
		// binding is unambiguous across every terminal transport.
		if isCtrlKey(msg, 'y', 0x19, "ctrl+y") {
			slog.Info("Ctrl+Y handler entered",
				"overlay_nil", m.overlay == nil,
				"run_store_nil", m.runStore == nil,
				"width", m.width,
				"height", m.height,
			)
			if m.runStore == nil {
				slog.Info("Ctrl+Y no-op: run store unavailable")
				return m, nil
			}
			return m.openHistoryOverlay()
		}

		// When overlay is active, route all other keys to it.
		if m.overlay != nil {
			var cmd tea.Cmd
			m.overlay, cmd = updateOverlay(m.overlay, msg)
			return m, cmd
		}

		// Normal key handling (no overlay active).
		// a/r for manual gates are intentionally scoped to the pipeline
		// panel's own Update handler — a global handler here would steal
		// the letters 'a' and 'r' from chat text entry. Users tab to the
		// pipeline panel to approve/reject; the status-bar hints below
		// surface the shortcut only in that focus state.
		switch msg.String() {
		case "tab":
			// Tab toggles focus whenever the pipeline is reachable —
			// either both panels are on screen (canSplit) or
			// LayoutNarrow is rendering a single panel we can swing
			// between chat and pipeline (narrowPipelineAvailable). In
			// LayoutFull with events visible the cycle is
			// Chat → Pipeline → Events → Chat; everywhere else it's
			// Chat ↔ Pipeline. A narrow terminal that can't even render
			// a single pipeline panel still no-ops on Tab so focus
			// never slips into an unreachable pane.
			if m.canSplit() {
				// Workspace height matches what View and recalcSizes use —
				// terminal height minus BOTH the headerbar and statusbar
				// rows. An earlier version subtracted only the statusbar,
				// which made canSplitEvents think events was visible one
				// row sooner than it actually was (or vice versa) and
				// could cycle focus into an off-screen events pane.
				mainHeight := m.height - m.headerbar.Height() - m.statusbar.Height()
				if mainHeight < 1 {
					mainHeight = 1
				}
				eventsVisible := m.canSplitEvents(mainHeight)
				return m.cycleFocus(eventsVisible)
			}
			if m.narrowPipelineAvailable() {
				// Events never renders at LayoutNarrow, so pass
				// eventsVisible=false — cycleFocus already wraps
				// Chat → Pipeline → Chat in that case.
				return m.cycleFocus(false)
			}
		case "[", "]":
			// Operator-adjustable split ratio. Only fires when chat is NOT
			// focused, so plain `[`/`]` typed into the chat textarea pass
			// through to chat unaltered. canSplit must also be true: there
			// is no split to adjust in single-panel layouts.
			if m.focus != FocusChat && m.canSplit() {
				if msg.String() == "[" {
					m.splitRatio = clampSplitRatio(m.effectiveSplitRatio() - splitRatioStep)
				} else {
					m.splitRatio = clampSplitRatio(m.effectiveSplitRatio() + splitRatioStep)
				}
				m.recalcSizes()
				return m, nil
			}
		case "alt+r":
			// Auto-size: ask the pipeline panel for the smallest width
			// that renders every visible row without label / status
			// truncation, then derive a splitRatio that gives chat the
			// residual width. Only meaningful when canSplit is true (a
			// split exists to adjust) and the pipeline has rows to
			// measure (RecommendedWidth returns 0 before any pipeline
			// starts). On no-op the binding is silently ignored — we
			// don't want a stray Alt+r to fire a confusing toast.
			if m.canSplit() && m.pipeline != nil {
				rec := m.pipeline.RecommendedWidth()
				if rec > 0 && m.width > 0 {
					m.splitRatio = clampSplitRatio(float64(m.width-rec) / float64(m.width))
					m.recalcSizes()
					return m, nil
				}
			}
		}

		// Route to focused model. Guard on canSplit() rather than pipeVisible
		// alone: if the terminal shrank below minSplitWidth the pipeline
		// panel is not on screen, and keystrokes must fall through to chat
		// regardless of the stored focus value.
		if m.focus == FocusPipeline && m.canSplit() {
			var cmd tea.Cmd
			p := *m.pipeline
			p, cmd = p.Update(msg)
			m.pipeline = &p
			return m, cmd
		}
		// Events panel is only a keystroke target when it's actually on
		// screen — the vertical-split gate also checks main-workspace height.
		if m.focus == FocusEvents {
			mainHeight := m.height - m.statusbar.Height()
			if mainHeight < 1 {
				mainHeight = 1
			}
			if m.canSplitEvents(mainHeight) {
				var cmd tea.Cmd
				m.events, cmd = m.events.Update(msg)
				return m, cmd
			}
		}
	}

	var cmd tea.Cmd
	m.chat, cmd = m.chat.Update(msg)
	return m, cmd
}

// rejectFeedbackDialTimeout caps how long the NNTP dial for /changes may
// wait before the command bails. 5s is generous for a local substrate; a
// wedged server gets surfaced to the operator promptly rather than
// silently wedging the tea.Cmd goroutine. Declared as var (not const) so
// tests can shorten it per-case without patching every call site.
var rejectFeedbackDialTimeout = 5 * time.Second

// postingClient is the subset of *nntp.Client rejectWithFeedbackCmd
// actually calls. Narrowing the dependency makes the command testable
// without a live NNTP server — tests supply a scripted implementation.
type postingClient interface {
	ArticleByID(messageID string) (string, error)
	Post(article string) error
	Close() error
}

// nntpDialer is the hook point tests use to stand in a scripted client.
// Production delegates to nntp.DialContext; tests in the same package
// overwrite it per-case (via stubNNTPDialer) and restore it in a cleanup.
// Access is guarded by nntpDialerMu so callers reading the hook are
// synchronized against concurrent test cleanup that restores the
// production value.
//
// The ctx parameter is honoured: production (net.Dialer.DialContext)
// aborts the in-flight handshake on cancellation so no goroutine is
// left waiting for a wedged server. Test stubs are expected to either
// return promptly or respect ctx.Done() themselves.
var (
	nntpDialerMu sync.RWMutex
	nntpDialer   = func(ctx context.Context, addr string) (postingClient, error) {
		return nntp.DialContext(ctx, addr)
	}
)

// currentNNTPDialer returns the currently-installed dialer under the
// read lock. Callers pin the hook before invoking so concurrent test
// cleanup can't race the read — the race detector won't synthesise a
// happens-before edge between "test replaced the hook" and "caller
// observed the old value" on its own.
func currentNNTPDialer() func(context.Context, string) (postingClient, error) {
	nntpDialerMu.RLock()
	defer nntpDialerMu.RUnlock()
	return nntpDialer
}

// rejectWithFeedbackCmd posts an operator feedback article into the gate's
// pre-generated Message-ID slot and, on success, calls the broker
// request-changes callback so the task re-enters the retry/reroute loop
// with the feedback article wired in as the new stage input.
//
// The Message-ID of the posted article is the stage's GateMessageID — the
// same ID the broker pre-allocated when it emitted EventGateStarted. Using
// it lets the broker and retry agents address the feedback through the
// exact slot they already know about. Parent is set to the stage's result
// article so the feedback threads under the output being rejected, and
// Feedback self-references so downstream assignment articles can propagate
// X-Honeycomb-Feedback into the retry's context without an additional
// round trip. We also emit standard RFC 5322 In-Reply-To / References so
// any NNTP reader or federating relay sees the conventional parent chain.
//
// We fetch the stage result article first so Newsgroups and Repo come
// straight from the record the feedback is threading under — the TUI
// doesn't otherwise know the repo, and threading the article into the
// wrong newsgroup would defeat the whole backward-routing contract.
//
// On any failure (dial, fetch, format, post) the command returns a
// ToolResultMsg with the error and the broker is NOT invoked — the task
// must stay gated so the operator can try again after fixing the
// substrate.
func rejectWithFeedbackCmd(nntpAddr, runID, ticketID string, stage pipeline.StageInfo, feedback string, requestChanges func(context.Context) error) tea.Cmd {
	return func() tea.Msg {
		// Pre-flight: we need both the pre-generated gate slot (target
		// Message-ID) and the stage result (parent + newsgroup source) or
		// we can't form a well-formed article. Bail early rather than
		// posting something the broker can't route.
		if stage.GateMessageID == "" {
			return ToolResultMsg{Err: fmt.Errorf("no gate message-id available for %s", stage.Name)}
		}
		if stage.MessageID == "" {
			return ToolResultMsg{Err: fmt.Errorf("no stage result message-id available for %s", stage.Name)}
		}

		// Bound the dial with a context deadline. net.Dialer.DialContext
		// aborts the in-flight TCP handshake when the context expires, so
		// we don't leak a goroutine to a wedged server (which the previous
		// time.After-based timeout did, per its own comment).
		dialer := currentNNTPDialer()
		dialCtx, cancel := context.WithTimeout(context.Background(), rejectFeedbackDialTimeout)
		defer cancel()
		client, err := dialer(dialCtx, nntpAddr)
		if err != nil {
			if dialCtx.Err() == context.DeadlineExceeded {
				return ToolResultMsg{Err: fmt.Errorf("nntp dial timed out after %s: %w", rejectFeedbackDialTimeout, err)}
			}
			return ToolResultMsg{Err: fmt.Errorf("nntp dial: %w", err)}
		}
		defer client.Close() //nolint:errcheck // best-effort cleanup

		raw, err := client.ArticleByID(stage.MessageID)
		if err != nil {
			return ToolResultMsg{Err: fmt.Errorf("fetch stage result: %w", err)}
		}
		stageArticle, err := protocol.ParseArticle(raw)
		if err != nil {
			return ToolResultMsg{Err: fmt.Errorf("parse stage result: %w", err)}
		}

		// Build the feedback article. VERDICT: FAIL is the wire-level
		// signal the engine's verdict scanner picks up; the operator's
		// free text follows so the retry agent has actionable context.
		body := "VERDICT: FAIL\n\n" + feedback

		// RFC 5322 threading chain. If the stage article already has a
		// References header, extend it; otherwise seed with its
		// Message-ID so readers can walk back to the stage output.
		references := strings.TrimSpace(stageArticle.References)
		if references == "" {
			references = stage.MessageID
		} else {
			references = references + " " + stage.MessageID
		}

		// Surface any CATEGORIES: the operator included in their feedback
		// body (e.g. "CATEGORIES: verdict_inconsistent") on the article
		// header so the broker's routing evaluator can match
		// gate_category: rules from the manual /changes path, just like
		// the automated gate does. Without this the operator path would
		// always fall through to the generic exit:nonzero rule.
		categories := protocol.ParseCategoriesFromBody(body)

		feedbackArticle := protocol.Article{
			From:       fmt.Sprintf("operator@%s", protocol.MessageIDDomain),
			Newsgroups: stageArticle.Newsgroups,
			Subject:    fmt.Sprintf("[%s] %s gate-review", stage.Name, runID),
			MessageID:  stage.GateMessageID,
			Date:       time.Now().Format(time.RFC1123Z),
			InReplyTo:  stage.MessageID,
			References: references,
			Stage:      stage.Name,
			RunID:      runID,
			TicketID:   ticketID,
			Status:     protocol.StatusComplete,
			Parent:     stage.MessageID,
			Repo:       stageArticle.Repo,
			Feedback:   stage.GateMessageID,
			Categories: categories,
			Body:       body,
		}
		formatted, err := protocol.FormatArticle(feedbackArticle)
		if err != nil {
			return ToolResultMsg{Err: fmt.Errorf("format feedback article: %w", err)}
		}
		if err := client.Post(formatted); err != nil {
			return ToolResultMsg{Err: fmt.Errorf("post feedback article: %w", err)}
		}

		// Only call the broker after the feedback is durably posted — if
		// the broker transitions the task before the article is
		// queryable, downstream routing can't chain the retry off the
		// feedback.
		if err := requestChanges(context.Background()); err != nil {
			return ToolResultMsg{Err: fmt.Errorf("request changes: %w", err)}
		}
		return ToolResultMsg{Content: fmt.Sprintf("Changes requested on %s.", stage.Name)}
	}
}

// approveWithRationaleCmd posts an operator approval article into the gate's
// pre-generated Message-ID slot and, on success, calls the broker approve
// callback so the task advances (or cascades into the next gate).
//
// Mirrors rejectWithFeedbackCmd — same threading chain, same Message-ID
// slot, same ordering contract (article durable on the substrate before the
// broker transitions the task) — but emits VERDICT: PASS and carries an
// optional operator rationale. The rationale may be empty: the article is
// still posted so every manual gate decision leaves a persistent audit
// record, while broker-side logging only occurs when the rationale is
// non-empty.
//
// On any failure (dial, fetch, format, post) the command returns a
// ToolResultMsg with the error and the broker is NOT invoked — the task
// must stay gated so the operator can try again after fixing the
// substrate. Symmetric with the rejection path's failure handling.
func approveWithRationaleCmd(nntpAddr, runID, ticketID string, stage pipeline.StageInfo, rationale string, approve func(context.Context, string) error) tea.Cmd {
	return func() tea.Msg {
		// Pre-flight: need both the pre-generated gate slot (target
		// Message-ID) and the stage result (parent + newsgroup source) or
		// we can't form a well-formed article.
		if stage.GateMessageID == "" {
			return ToolResultMsg{Err: fmt.Errorf("no gate message-id available for %s", stage.Name)}
		}
		if stage.MessageID == "" {
			return ToolResultMsg{Err: fmt.Errorf("no stage result message-id available for %s", stage.Name)}
		}

		dialer := currentNNTPDialer()
		approveDialTimeout := rejectFeedbackDialTimeout
		dialCtx, cancel := context.WithTimeout(context.Background(), approveDialTimeout)
		defer cancel()
		client, err := dialer(dialCtx, nntpAddr)
		if err != nil {
			if dialCtx.Err() == context.DeadlineExceeded {
				return ToolResultMsg{Err: fmt.Errorf("nntp dial timed out after %s: %w", approveDialTimeout, err)}
			}
			return ToolResultMsg{Err: fmt.Errorf("nntp dial: %w", err)}
		}
		defer client.Close() //nolint:errcheck // best-effort cleanup

		raw, err := client.ArticleByID(stage.MessageID)
		if err != nil {
			return ToolResultMsg{Err: fmt.Errorf("fetch stage result: %w", err)}
		}
		stageArticle, err := protocol.ParseArticle(raw)
		if err != nil {
			return ToolResultMsg{Err: fmt.Errorf("parse stage result: %w", err)}
		}

		// Build the approval article. VERDICT: PASS is the wire-level
		// signal downstream scanners can use to distinguish a manual
		// approval from an automated pass; the operator's free-text
		// rationale follows (may be empty — the blank line still anchors
		// the separator so a later rationale append preserves format).
		body := "VERDICT: PASS\n\n" + rationale

		// RFC 5322 threading chain: extend the stage article's References
		// if present, otherwise seed with its Message-ID.
		references := strings.TrimSpace(stageArticle.References)
		if references == "" {
			references = stage.MessageID
		} else {
			references = references + " " + stage.MessageID
		}

		approvalArticle := protocol.Article{
			From:       fmt.Sprintf("operator@%s", protocol.MessageIDDomain),
			Newsgroups: stageArticle.Newsgroups,
			Subject:    fmt.Sprintf("[%s] %s gate-approval", stage.Name, runID),
			MessageID:  stage.GateMessageID,
			Date:       time.Now().Format(time.RFC1123Z),
			InReplyTo:  stage.MessageID,
			References: references,
			Stage:      stage.Name,
			RunID:      runID,
			TicketID:   ticketID,
			Status:     protocol.StatusComplete,
			Parent:     stage.MessageID,
			Repo:       stageArticle.Repo,
			Body:       body,
		}
		formatted, err := protocol.FormatArticle(approvalArticle)
		if err != nil {
			return ToolResultMsg{Err: fmt.Errorf("format approval article: %w", err)}
		}
		if err := client.Post(formatted); err != nil {
			return ToolResultMsg{Err: fmt.Errorf("post approval article: %w", err)}
		}

		// Only call the broker after the approval article is durably
		// posted — mirrors rejectWithFeedbackCmd so the gate event log and
		// the NNTP record stay consistent if the broker crashes between
		// the post and the transition.
		if err := approve(context.Background(), rationale); err != nil {
			return ToolResultMsg{Err: fmt.Errorf("approve gate: %w", err)}
		}
		return ToolResultMsg{Content: fmt.Sprintf("Approved %s.", stage.Name)}
	}
}

// errNoActivePipelineForRetry is the structured error returned when the
// coordinator confirms an action proposal but no pipelineActions handle
// is available — i.e. no pipeline has been started in this TUI session.
// The wording points the operator at /run as the supported next step.
// Post-mortem actions on terminal runs are reachable through the live
// activeBroker (broker-side resurrection via AdoptRunByID); this error
// only fires when there's no broker handle at all.
//
// The "action failed: " prefix is intentionally omitted here because the
// ToolResultMsg renderer prepends that string before printing the error;
// including it in the constant would produce "action failed: action
// failed: …" in chat.
const errNoActivePipelineForRetry = "no pipeline started in this session — start a run with /run <ticket_id>"

// executeProposalCmd runs a confirmed tool proposal against the broker.
//
// Most actions (retry_stage, reroute, approve_gate, reject_gate) call a
// pipelineActions callback directly and return a ToolResultMsg. The two
// lifecycle actions — cancel_pipeline and start_pipeline — need state
// that lives on the root Model (cancelRun, setupPipeline), so the command
// returns a dedicated request message and Update performs the work. That
// keeps executeProposalCmd a pure tea.Cmd (no Model capture) while still
// executing the confirmed proposal, closing the review-flagged no-op gap
// where cancel/start previously returned advisory text instead of acting.
//
// Error messaging: every action that needs a pipelineActions handle —
// retry_stage, reroute, approve_gate, reject_gate — surfaces
// errNoActivePipelineForRetry when actions == nil, so operators always
// see the same /run hint regardless of which action they tried.
func executeProposalCmd(actions *pipelineActions, proposal *coordinator.ToolProposal) tea.Cmd {
	return func() tea.Msg {
		ctx := context.Background()
		var err error
		switch proposal.Action {
		case "cancel_pipeline":
			return PipelineCancelRequestedMsg{}
		case "start_pipeline":
			ticketID := strings.TrimSpace(proposal.Params["ticket_id"])
			if ticketID == "" {
				return ToolResultMsg{Err: fmt.Errorf("start_pipeline: missing ticket_id param")}
			}
			return PipelineStartRequestedMsg{TicketID: ticketID}
		case "retry_stage":
			if actions == nil {
				return ToolResultMsg{Err: errors.New(errNoActivePipelineForRetry)}
			}
			stage := proposal.Params["stage"]
			if stage == "" {
				err = fmt.Errorf("retry_stage: missing stage param")
			} else if actions.retry != nil {
				err = actions.retry(ctx, stage)
			} else {
				err = fmt.Errorf("retry not available")
			}
		case "reroute":
			if actions == nil {
				return ToolResultMsg{Err: errors.New(errNoActivePipelineForRetry)}
			}
			stage := proposal.Params["stage"]
			if stage == "" {
				err = fmt.Errorf("reroute: missing stage param")
			} else if actions.reroute != nil {
				err = actions.reroute(ctx, stage)
			} else {
				err = fmt.Errorf("reroute not available")
			}
		case "approve_gate":
			if actions == nil {
				return ToolResultMsg{Err: errors.New(errNoActivePipelineForRetry)}
			}
			if actions.approve != nil {
				// Coordinator proposals don't carry operator rationale —
				// pass an empty string so the broker logs this as a
				// non-interactive approval. The interactive /approve path
				// in chat supplies rationale via ApproveCommandMsg.
				err = actions.approve(ctx, "")
			} else {
				err = fmt.Errorf("approve not available")
			}
		case "reject_gate":
			if actions == nil {
				return ToolResultMsg{Err: errors.New(errNoActivePipelineForRetry)}
			}
			if actions.reject != nil {
				err = actions.reject(ctx)
			} else {
				err = fmt.Errorf("reject not available")
			}
		default:
			err = fmt.Errorf("unknown action: %s", proposal.Action)
		}
		if err != nil {
			return ToolResultMsg{Err: err}
		}
		return ToolResultMsg{Content: proposal.Description + " — done"}
	}
}

// deriveHeaderBar returns the header bar model refreshed with the current
// mode label and session info. The session info comes from WithRepoInfo
// (set once at startup) so it survives every render; the mode is derived
// from focus/overlay state on every call so the bar always reflects the
// current view without Update branches having to push it manually.
//
// SetNarrow is wired off the LayoutNarrow tier so the centre "Mode" label
// drops automatically when the terminal can't justify the section's
// pixels — branding + session take precedence at the tier boundary.
func (m Model) deriveHeaderBar() headerbar.Model {
	return m.headerbar.
		SetWidth(m.width).
		SetMode(m.deriveMode()).
		SetSession(m.repoName, m.branchName).
		SetNarrow(m.layoutMode == LayoutNarrow)
}

// deriveMode maps the current focus + overlay state to a human-readable
// mode label for the header bar's centre section. Order matters: overlays
// are the most "modal" state the TUI can be in, so they take precedence
// over focus — when the user has opened Logs or Status the header should
// reflect that even though the underlying focus hasn't changed.
//
// Returns an empty string when no distinguishing mode is worth naming
// (e.g. the initial pre-ready frame); the component collapses that
// section when the label is empty so there's no dangling placeholder.
func (m Model) deriveMode() string {
	if !m.ready {
		return ""
	}
	// Overlays are strictly modal — name them first so operators have a
	// pointer back to what they opened.
	switch m.overlay.(type) {
	case *overlay.LogsModel:
		return "Logs"
	case *overlay.StatusModel:
		return "Status"
	case *overlay.HistoryModel:
		return "History"
	case *overlay.DiagnosticModel:
		return "Diagnostic"
	}
	// Pipeline takes precedence over focus so a coordinator kicking off a
	// run surfaces the run ID in the header even while the operator is
	// still typing in the chat column. Without this, the header would read
	// "Chat" during a pipeline, which is misleading — the pipeline is the
	// more consequential state.
	if m.pipeline != nil {
		if taskID := m.pipeline.TaskID(); taskID != "" {
			return "Pipeline: " + taskID
		}
		return "Pipeline"
	}
	switch m.focus {
	case FocusPipeline:
		return "Pipeline"
	case FocusEvents:
		return "Events"
	default:
		return "Chat"
	}
}

// deriveStatusBar returns the status bar model refreshed with hints and
// pipeline metadata derived from the current Model state. Service health and
// coordinator model name are preserved from the persistent status bar so
// external pushes (the health tick loop, initial NewWithDeps) aren't
// clobbered on every render.
//
// This is called during View so the bar always reflects the latest focus,
// overlay, and pipeline state without every Update branch having to remember
// to push those fields manually.
func (m Model) deriveStatusBar() statusbar.Model {
	bar := m.statusbar.
		SetWidth(m.width).
		SetHints(m.deriveHints()).
		SetCoordinatorModel(m.coordinatorModel).
		SetNarrow(m.layoutMode == LayoutNarrow)

	ticketID, stageLabel, stageIndex, total := m.derivePipelineProgress()
	bar = bar.SetPipeline(ticketID, stageLabel, stageIndex, total)

	// When the pipeline has reached the post-pipeline PR phase, surface
	// the substate in the centre section. The pipeline model only
	// allocates m.pr after the first PR-lifecycle event (or
	// HydratePRState on adoption), so this stays empty during pre-PR
	// runs and the bar falls back to the standard stage progress.
	if m.pipeline != nil {
		if pr, ok := m.pipeline.PRState(); ok {
			bar = bar.SetPR(string(pr.Substate), pr.PRNumber)
		} else {
			bar = bar.SetPR("", 0)
		}
	} else {
		bar = bar.SetPR("", 0)
	}
	return bar
}

// prHydrationTimeout bounds a single RunStore.Get call made for PR-row
// hydration. 2s is generous for a local Dolt query and short enough that
// a wedged store surfaces an error quickly rather than leaving the
// hydration goroutine pinned. The fetch already runs off the Bubble Tea
// update path, so this is defense-in-depth: it caps how long the
// background goroutine lives, not whether the UI blocks.
const prHydrationTimeout = 2 * time.Second

// prHydrationFetchedMsg carries the result of an asynchronous PR-state
// hydration fetch back to the root model's Update loop. RunID is the
// run the fetch was issued for; the Update handler compares it against
// the currently-attached pipeline before applying the hydration so a
// late result for a replaced run can't bleed PR state into the new
// panel. PRNumber and LastState carry the persisted PRState fields;
// when both are zero/empty the message is a no-op (the run has no
// observed PR yet, which is normal for fresh runs).
type prHydrationFetchedMsg struct {
	RunID     string
	PRNumber  int
	LastState string
}

// hydratePRStateCmd returns a tea.Cmd that fetches the run record from
// the runstore in a background goroutine and emits a
// prHydrationFetchedMsg with the persisted PRState (if any). Used at
// adoption time so a TUI restart that re-attaches to a run with an
// open or merged PR shows the row immediately, before any live event
// lands.
//
// Async by design: a stalled Dolt connection would otherwise block the
// Bubble Tea update loop during pipeline adoption — see the bounded
// timeout below for the goroutine-lifetime cap. The /run path's
// runCtx isn't threaded into the cmd because the fetch is independent
// of the pipeline's lifecycle (a cancelled run still benefits from a
// successful late hydration if the operator re-adopts it; conversely,
// if the run is replaced before the fetch returns, the Update handler
// drops the stale result via run-ID match).
//
// Best-effort: a nil runstore (tests, no-store deployments), an empty
// run ID, or a Get error (transient Dolt outage, ErrRunNotFound)
// silently emits a zero-valued message. The next live PR-lifecycle
// event will allocate m.pr if the run actually has a PR, so a
// hydration miss is at most a "row appears one event late" UX issue,
// not a panel error.
func hydratePRStateCmd(store broker.RunStore, runID string) tea.Cmd {
	if store == nil || runID == "" {
		return nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), prHydrationTimeout)
		defer cancel()
		rec, err := store.Get(ctx, runID)
		if err != nil {
			// ErrRunNotFound is the common "fresh run, no row yet" case —
			// don't log at WARN. Other errors (Dolt outage, decode failure,
			// timeout) are surfaced at DEBUG so an operator looking for
			// "why did the PR row not appear" has a breadcrumb without
			// polluting the default-INFO event log.
			slog.Debug("PR-state hydration: runstore Get failed",
				"run_id", runID, "err", err)
			return prHydrationFetchedMsg{RunID: runID}
		}
		if rec.PRState.IsZero() {
			return prHydrationFetchedMsg{RunID: runID}
		}
		return prHydrationFetchedMsg{
			RunID:     runID,
			PRNumber:  rec.PRState.PRNumber,
			LastState: rec.PRState.LastState,
		}
	}
}

// applyPRHydration folds a prHydrationFetchedMsg into the active
// pipeline panel. Guards against stale results: if the panel was
// replaced (different run ID) or torn down between issuing the fetch
// and the message arriving, the result is dropped so PR state from
// run A can't bleed into run B. A zero-valued message (empty PR number
// and last state) is also a no-op — see hydratePRStateCmd for why.
func (m Model) applyPRHydration(msg prHydrationFetchedMsg) Model {
	if m.pipeline == nil {
		return m
	}
	if msg.RunID == "" || m.pipeline.TaskID() != msg.RunID {
		return m
	}
	if msg.PRNumber == 0 && msg.LastState == "" {
		return m
	}
	updated := m.pipeline.HydratePRState(msg.PRNumber, msg.LastState, "", time.Now())
	m.pipeline = &updated
	return m
}

// deriveHints builds the keybinding-hint list for the current focus and
// overlay state. Order matters — the hints render left-to-right and the user
// should see the most contextually relevant shortcut first.
//
// In LayoutNarrow the hints are abbreviated to glyph-style shorthand
// (e.g. "⇥ pipe" for "Tab: pipeline", "^L log" for "Ctrl+L: logs") so the
// row stays legible without forcing the centre/right sections off the bar
// via composeRow's drop-fallback. The labels stay decipherable because
// the keybindings themselves don't change — only the surface text does.
//
// The Unicode shorthand glyphs (⇥ for Tab, ↕ for up/down, ✓/✗ for
// yes/no) all carry ASCII fallbacks selected by style.SupportsUTF8 so
// non-UTF-8 locales don't render replacement characters in the status
// bar. The fallbacks are slightly longer but still fit the narrow row.
func (m Model) deriveHints() []string {
	narrow := m.layoutMode == LayoutNarrow
	utf8 := style.SupportsUTF8()

	// Narrow-tier glyphs with UTF-8 fallbacks. Kept local so each hint
	// branch below can assemble the right shorthand without peppering
	// the branches with SupportsUTF8 checks.
	tabGlyph := "Tab"
	scrollGlyph := "u/d"
	checkGlyph := "ok"
	crossGlyph := "no"
	if utf8 {
		tabGlyph = "⇥"
		scrollGlyph = "↕"
		checkGlyph = "✓"
		crossGlyph = "✗"
	}

	// When an overlay is active, Esc is the only way back so it leads.
	if m.overlay != nil {
		if narrow {
			return []string{"Esc close", "^C q"}
		}
		return []string{"Esc: close", "Ctrl+C: quit"}
	}

	// When awaiting action confirmation, surface the yes/no affordance so
	// users don't lose track of what the coordinator proposed.
	if m.pendingProposal != nil {
		if narrow {
			return []string{"yes " + checkGlyph, "else " + crossGlyph, "^C q"}
		}
		return []string{"yes: confirm", "anything else: cancel", "Ctrl+C: quit"}
	}

	var hints []string
	// Tab does something meaningful whenever the pipeline is reachable —
	// either both panels are on screen (canSplit) or LayoutNarrow is
	// rendering a single panel we can swing between chat and pipeline.
	// When the events panel is also visible (LayoutFull only, since
	// canSplitEvents gates on it), Tab cycles Chat → Pipeline → Events →
	// Chat; otherwise it toggles Chat ↔ Pipeline.
	if m.canSplit() || m.narrowPipelineAvailable() {
		mainHeight := m.height - m.headerbar.Height() - m.statusbar.Height()
		if mainHeight < 1 {
			mainHeight = 1
		}
		eventsVisible := m.canSplitEvents(mainHeight)
		switch m.focus {
		case FocusChat:
			hints = append(hints, narrowOr(narrow, tabGlyph+" pipe", "Tab: pipeline"))
		case FocusPipeline:
			if eventsVisible {
				hints = append(hints, narrowOr(narrow, tabGlyph+" ev", "Tab: events"))
			} else {
				hints = append(hints, narrowOr(narrow, tabGlyph+" chat", "Tab: chat"))
			}
			// a/r only fire through the pipeline sub-model's handler, so
			// advertise the shortcut only when the pipeline panel is focused —
			// otherwise the letters would look actionable while actually
			// flowing into the chat textarea.
			if m.pipeline != nil && m.pipeline.ManualGateActive() {
				hints = append(hints,
					narrowOr(narrow, "a: approve", "a: approve"),
					narrowOr(narrow, "r: reject", "r: reject"))
			}
		case FocusEvents:
			hints = append(hints,
				narrowOr(narrow, tabGlyph+" chat", "Tab: chat"),
				narrowOr(narrow, "j/k "+scrollGlyph, "j/k: scroll"))
		}
	}
	if narrow {
		hints = append(hints, "^L log", "^S stat", "^C q")
	} else {
		hints = append(hints,
			"Ctrl+L: logs",
			"Ctrl+S: status",
			"Ctrl+C: quit",
		)
	}
	return hints
}

// narrowOr selects between a narrow-mode abbreviation and the full hint
// text. Tiny helper so the per-hint branches in deriveHints read as a
// straight ternary rather than burying the abbreviation/full split in a
// nested if at every site.
func narrowOr(narrow bool, narrowText, fullText string) string {
	if narrow {
		return narrowText
	}
	return fullText
}

// derivePipelineProgress extracts the centre-section fields from the active
// pipeline model. Returns zero values when no pipeline is running so the
// status bar hides the section.
//
// The active stage is chosen in priority order: running > gated > last
// completed. The first two are transient states so they take precedence
// over a stale "completed" marker left by the previous stage.
func (m Model) derivePipelineProgress() (ticketID, stageLabel string, stageIndex, total int) {
	if m.pipeline == nil {
		return "", "", 0, 0
	}
	ticketID = m.pipeline.TicketID()
	stages := m.pipeline.StageStatuses()
	total = len(stages)
	if total == 0 {
		return ticketID, "", 0, 0
	}

	// Prefer running, then gated, then the most recent non-pending stage.
	running, gated, lastAdvanced := -1, -1, -1
	for i, s := range stages {
		switch s.State {
		case string(pipeline.StateRunning):
			if running == -1 {
				running = i
			}
		case string(pipeline.StateGated):
			if gated == -1 {
				gated = i
			}
		case string(pipeline.StatePending):
			// Skip — not yet reached.
		default:
			lastAdvanced = i
		}
	}

	var active int
	switch {
	case running >= 0:
		active = running
	case gated >= 0:
		active = gated
	case lastAdvanced >= 0:
		active = lastAdvanced
	default:
		// All pending — no stage has actually started yet, so the status bar
		// must not claim one is active. Return just the ticket id and let the
		// centre section collapse its stage label/progress counter until a
		// broker event moves a stage out of pending.
		return ticketID, "", 0, 0
	}

	return ticketID, stages[active].Name, active + 1, total
}

// View renders the TUI. In bubbletea v2, View() returns a tea.View struct.
// AltScreen is set declaratively so the TUI always runs in the alternate
// screen buffer, including the initial loading state.
//
// Layout is stacked vertically: the header bar anchors the top, the main
// workspace (chat and optional pipeline panel) fills the middle, and the
// status bar anchors the bottom. Overlays composite on top of the workspace
// only so both pinned rows remain visible while logs/status overlays are
// open.
//
// When the terminal is too short to hold both pinned rows plus at least
// one row of workspace content (m.height < headerH + statusH + 1), the
// header is dropped first — the status bar carries the substrate health
// the operator needs most, and pinning either bar beyond the terminal
// height would cause the alt screen to scroll.
// minimalNoticeText returns the body of the LayoutMinimal "too narrow" notice.
// Two lines: a headline and a hint pointing at the threshold the operator
// needs to clear (minWidthNarrow). Centralised so both the renderer and the
// tests reference the same strings.
//
// The ≥ glyph falls back to ">=" in non-UTF-8 locales so the notice stays
// legible on terminals that can't render the Unicode sign — the Minimal
// tier is specifically the one where clarity matters most.
func minimalNoticeText() (headline, hint string) {
	op := ">="
	if style.SupportsUTF8() {
		op = "≥"
	}
	return "Terminal too narrow", fmt.Sprintf("(need %s %d cols)", op, minWidthNarrow)
}

// viewMinimal renders the LayoutMinimal placeholder view: a centred "Terminal
// too narrow" hint with no chat, pipeline, header, status bar, or overlays.
// Each line is centred horizontally; the block is centred vertically. Lines
// that don't fit the current width are truncated rather than wrapped so the
// notice still reads as a single coherent message even on a 5-column window.
//
// Returns AltScreen=true so this state composes with the rest of the runtime
// (Init/Update/View all share the alt buffer) — without it the terminal would
// flip back to the primary buffer the moment the window shrinks below
// minWidthNarrow, eating any scrollback the operator was about to inspect.
func (m Model) viewMinimal() tea.View {
	v := tea.NewView("")
	v.AltScreen = true

	if m.width <= 0 || m.height <= 0 {
		return v
	}

	headline, hint := minimalNoticeText()

	// Build one or two centred lines depending on whether the hint also
	// fits horizontally. We always include the headline (truncated if
	// necessary) so the user sees *some* explanation; the hint is a
	// convenience that drops first when space is tight.
	render := func(text string) string {
		if ansi.StringWidth(text) > m.width {
			return ansi.Truncate(text, m.width, "")
		}
		pad := (m.width - ansi.StringWidth(text)) / 2
		return strings.Repeat(" ", pad) + text
	}

	notice := []string{render(headline)}
	if m.height >= 2 {
		notice = append(notice, render(hint))
	}

	// Pad above and below so the block sits in the vertical centre.
	topPad := (m.height - len(notice)) / 2
	if topPad < 0 {
		topPad = 0
	}
	lines := make([]string, 0, m.height)
	for i := 0; i < topPad; i++ {
		lines = append(lines, "")
	}
	lines = append(lines, notice...)
	for len(lines) < m.height {
		lines = append(lines, "")
	}
	if len(lines) > m.height {
		lines = lines[:m.height]
	}

	v = tea.NewView(strings.Join(lines, "\n"))
	v.AltScreen = true
	return v
}

func (m Model) View() tea.View {
	// LayoutMinimal: the terminal is too narrow for the regular workspace
	// to render anything meaningful. Skip the chat / pipeline / overlay /
	// toast composition entirely and render a centred "too narrow" hint so
	// the operator sees a single actionable message instead of a stack of
	// crushed panels. The header / status bars are skipped too — at this
	// width even one line of substrate dots would visually dominate the
	// hint, undercutting the "resize me" cue.
	if m.layoutMode == LayoutMinimal {
		return m.viewMinimal()
	}

	headerH := m.headerbar.Height()
	statusH := m.statusbar.Height()
	showHeader := m.height >= headerH+statusH+1
	if !showHeader {
		headerH = 0
	}
	workspaceHeight := m.height - headerH - statusH
	if workspaceHeight < 0 {
		workspaceHeight = 0
	}

	content := "loading..."
	if m.ready {
		switch {
		case m.canSplit() && m.layoutMode == LayoutCompact && workspaceHeight >= 2:
			// LayoutCompact: chat on top, pipeline below. Both panels carry
			// their own borders so the seam is the two adjacent border rows
			// — symmetric with the horizontal split's seam columns. The
			// events panel is omitted at this width tier; recalcSizes
			// already blurred it.
			//
			// The workspaceHeight >= 2 guard mirrors the same fallback in
			// recalcSizes: when the terminal reports fewer than 2 usable
			// rows, the vertical stack can't hold both panels' borders and
			// forcing it would overflow. Fall through to the chat-only
			// default branch below.
			content = lipgloss.JoinVertical(lipgloss.Left, m.chat.View(), m.pipeline.View())
		case m.canSplit() && m.layoutMode == LayoutFull:
			// LayoutFull horizontal split. The pipeline column may further
			// split vertically into pipeline + events log when the
			// workspace has room.
			//
			// The explicit LayoutFull gate matters because canSplit() is
			// also true at LayoutCompact. Without this, LayoutCompact
			// with workspaceHeight < 2 — where recalcSizes falls back to
			// chat-only — would still match canSplit() here and render a
			// horizontal split that includes the (blurred, zero-height)
			// pipeline. Gating on LayoutFull directly keeps View and
			// recalcSizes agreeing on which tier routes where.
			var rightCol string
			if m.canSplitEvents(workspaceHeight) {
				rightCol = lipgloss.JoinVertical(lipgloss.Left, m.pipeline.View(), m.events.View())
			} else {
				rightCol = m.pipeline.View()
			}
			content = lipgloss.JoinHorizontal(lipgloss.Top, m.chat.View(), rightCol)
		default:
			// Single-panel fallback: LayoutNarrow with focus on pipeline
			// shows the pipeline full-width; everything else shows chat.
			// The narrow-toggle check lets the operator swing Tab between
			// chat and pipeline at 60–79 cols without losing either
			// sub-model's state.
			if m.narrowShowsPipeline() {
				content = m.pipeline.View()
			} else {
				content = m.chat.View()
			}
		}
	}

	// Composite overlay on top of base content when active. Overlay sizing
	// uses the workspace height (not full height) so it never occludes the
	// status bar — the user should always be able to see substrate health.
	if m.overlay != nil {
		overlayContent := viewOverlay(m.overlay)
		content = placeOverlay(content, overlayContent, m.width, workspaceHeight)
	}

	// Composite toasts on top of the workspace content, anchored to the
	// bottom-right. Clipping to workspaceHeight (not full height) keeps
	// the stack above the status bar so health dots stay visible even
	// when a burst of notifications fills the overlay area. When no
	// toasts are active PlaceToasts returns the background unchanged.
	if toastView := m.toasts.View(); toastView != "" {
		content = toast.PlaceToasts(content, toastView, m.width, workspaceHeight)
	}

	// Clamp workspace content to its allocation before joining so an
	// oversized child (chat's textarea + separator run at the minimum
	// innerHeight of 1 already consume 2 rows) can't push the pinned
	// status bar off-screen. When workspaceHeight is 0 the section is
	// omitted entirely — the pinned bars are the whole view at that
	// point.
	if workspaceHeight > 0 {
		lines := strings.SplitN(content, "\n", workspaceHeight+1)
		if len(lines) > workspaceHeight {
			lines = lines[:workspaceHeight]
			content = strings.Join(lines, "\n")
		}
	}

	sections := make([]string, 0, 3)
	if showHeader {
		sections = append(sections, m.deriveHeaderBar().View())
	}
	if workspaceHeight > 0 {
		sections = append(sections, content)
	}
	sections = append(sections, m.deriveStatusBar().View())
	full := lipgloss.JoinVertical(lipgloss.Left, sections...)

	// Paranoia backstop: the pre-join clamp above should hold for every
	// well-behaved child, but if some future view emits embedded
	// newlines that SplitN didn't catch, still guarantee the rendered
	// output fits in m.height — and do it in a way that preserves the
	// pinned rows. Trim the workspace (middle) rather than tail-slicing
	// the assembled view, since the tail is where the status bar lives.
	if m.height > 0 {
		lines := strings.Split(full, "\n")
		if len(lines) > m.height {
			switch {
			case m.height == 1:
				// Only room for one row — keep the status bar.
				lines = lines[len(lines)-1:]
			case showHeader:
				// Keep the header on top and the tail (ending in status
				// bar) on the bottom; drop workspace rows from the middle.
				tailStart := len(lines) - (m.height - 1)
				if tailStart < 1 {
					tailStart = 1
				}
				lines = append([]string{lines[0]}, lines[tailStart:]...)
			default:
				// No header shown — keep the bottom m.height rows so the
				// status bar stays pinned to the final row.
				lines = lines[len(lines)-m.height:]
			}
			full = strings.Join(lines, "\n")
		}
	} else {
		full = ""
	}

	v := tea.NewView(full)
	v.AltScreen = true
	return v
}
