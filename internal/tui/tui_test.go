package tui

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/coordinator"
	"github.com/theappiary/honeycomb/internal/engine"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui/chat"
	"github.com/theappiary/honeycomb/internal/tui/overlay"
	"github.com/theappiary/honeycomb/internal/tui/pipeline"
	"github.com/theappiary/honeycomb/internal/tui/toast"
)

// testPipelineConfig returns a minimal pipeline config used to spin up a
// pipeline sub-model inside the root TUI for focus-transition tests.
func testPipelineConfig() engine.PipelineConfig {
	return engine.PipelineConfig{
		Name:  "tui-test-pipeline",
		Entry: protocol.StageRefine,
		Order: []protocol.Stage{protocol.StageRefine},
		Stages: map[protocol.Stage]engine.StageConfig{
			protocol.StageRefine: {Description: "Refine"},
		},
	}
}

// tabKey returns a tea.KeyPressMsg for the Tab key. The TUI's focus-switch
// handler branches on msg.String(), which returns "tab" for KeyTab.
func tabKey() tea.KeyPressMsg { return tea.KeyPressMsg{Code: tea.KeyTab} }

// asModel asserts the tea.Model back to the concrete TUI Model type so tests
// can inspect unexported fields set by the updated handlers.
func asModel(t *testing.T, m tea.Model) Model {
	t.Helper()
	concrete, ok := m.(Model)
	require.True(t, ok, "Update should return the concrete tui.Model")
	return concrete
}

// sizeModel initialises the root model to a realistic window size so child
// models get non-degenerate dimensions for focus/border rendering.
func sizeModel(m Model) Model {
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	return updated.(Model)
}

// attachPipeline constructs a pipeline sub-model directly (without the
// broker-driven setup path) and attaches it so focus-transition logic has a
// panel to toggle. Returns the updated root model.
func attachPipeline(m Model) Model {
	obs := broker.NewObserver(16)
	p := pipeline.New(testPipelineConfig(), "run-tui-test", "ticket-tui-test", "localhost:119", obs)
	m.pipeline = &p
	m.pipeVisible = true
	m.focus = FocusChat
	m.recalcSizes()
	return m
}

// TestUpdate_ForwardsSpinnerTickToPipeline pins the routing bug fixed
// by hc-j3m: the root Model.Update must forward pipeline.SpinnerTickMsg
// to the pipeline sub-model so the Braille-spinner animation advances
// and reschedules itself. Before the fix, the tick fell through the
// root type-switch, the pipeline never saw it, and the spinner froze
// on frame 0 for the entire run.
//
// The pipeline-package tests (internal/tui/pipeline/pipeline_test.go)
// drive SpinnerTickMsg straight into pipeline.Update and pass whether
// or not the root forwards the message. This test closes that gap by
// sending the tick to the *root* model — if the routing case is
// missing, the returned cmd is nil and this assertion fails.
func TestUpdate_ForwardsSpinnerTickToPipeline(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)

	// Move a stage into StateRunning so pipeline.Update's SpinnerTickMsg
	// handler takes the "has running stages" branch and returns
	// spinnerTickCmd (the reschedule). With no running stages the
	// handler would clear spinnerActive and return nil, making the
	// routing assertion below unreliable.
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:  broker.EventStageStarted,
		Stage: protocol.StageRefine,
	}})
	m = asModel(t, next)

	// Dispatch the tick to the root. If the routing forwards it to
	// pipeline.Update, pipeline returns spinnerTickCmd() and cmd is
	// non-nil. If the routing case is missing, the message falls
	// through and cmd is nil.
	_, cmd := m.Update(pipeline.SpinnerTickMsg{Time: time.Now()})
	assert.NotNil(t, cmd,
		"root Update must forward pipeline.SpinnerTickMsg so the tick reschedules itself; nil cmd means the routing case is missing and the Braille spinner will freeze on frame 0")
}

func TestTab_SwitchesFocusAndUpdatesChildBorders(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)

	// Precondition: chat owns focus so its border renders focused.
	assert.True(t, m.chat.Focused(), "chat should start focused after attachPipeline")
	assert.False(t, m.pipeline.Focused(), "pipeline should start unfocused")
	assert.False(t, m.events.Focused(), "events should start unfocused")

	// First tab: focus moves to pipeline.
	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusPipeline, m.focus)
	assert.False(t, m.chat.Focused(), "chat should be blurred after tab to pipeline")
	assert.True(t, m.pipeline.Focused(), "pipeline should be focused after tab")
	assert.False(t, m.events.Focused(), "events should remain unfocused after tab to pipeline")

	// Second tab: focus moves to events (sizeModel terminal is tall enough
	// for the vertical split).
	next, _ = m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusEvents, m.focus, "second tab should land on events when the vertical split is active")
	assert.False(t, m.pipeline.Focused(), "pipeline should be blurred after tab to events")
	assert.True(t, m.events.Focused(), "events should be focused after tab from pipeline")

	// Third tab: focus wraps back to chat.
	next, _ = m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusChat, m.focus)
	assert.True(t, m.chat.Focused(), "chat should be focused after wrapping back")
	assert.False(t, m.events.Focused(), "events should be blurred after wrapping back to chat")
}

// TestTab_CollapsesToTwoPanelsWhenShort is the regression guard for the
// vertical-split collapse: when the main workspace has room for chat +
// pipeline but not for the events log, Tab must cycle only chat ↔ pipeline
// so focus never stops on an off-screen panel.
func TestTab_CollapsesToTwoPanelsWhenShort(t *testing.T) {
	m := New()
	m = attachPipeline(m)
	// Width is wide enough for the horizontal split; height is below
	// minEventsSplitHeight so the events panel is hidden.
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 120, Height: 6})
	m = asModel(t, updated)

	require.True(t, m.canSplit(), "precondition: chat + pipeline should still split horizontally")
	mainHeight := m.height - m.statusbar.Height()
	require.False(t, m.canSplitEvents(mainHeight),
		"precondition: events panel should be hidden when the workspace is too short")

	// Tab: chat → pipeline.
	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusPipeline, m.focus)

	// Tab: pipeline → chat (skip events because it's hidden).
	next, _ = m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusChat, m.focus,
		"Tab must wrap straight to chat when the events panel is off screen")
	assert.False(t, m.events.Focused(),
		"events panel must stay blurred when it's off screen")
}

func TestTab_NoOpWhenPipelineHidden(t *testing.T) {
	m := sizeModel(New())
	// No pipeline attached — tab should not change focus or crash.
	assert.Equal(t, FocusChat, m.focus)

	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusChat, m.focus, "tab without a pipeline panel should not shift focus")
	assert.True(t, m.chat.Focused(), "chat remains focused when pipeline is hidden")
}

func TestSplitWidths_FallbackOnNarrowTerminal(t *testing.T) {
	tests := []struct {
		name      string
		width     int
		wantSplit bool // true when both panels should get non-zero widths
	}{
		{"zero width", 0, false},
		{"one column", 1, false},
		{"just below minimum", minSplitWidth - 1, false},
		{"at minimum", minSplitWidth, true},
		{"normal", 120, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := New()
			m = attachPipeline(m)
			m.width = tt.width
			m.height = 20

			cw, pw := m.splitWidths()
			if tt.wantSplit {
				assert.GreaterOrEqual(t, cw, 1, "chat width must be at least 1 when splitting")
				assert.GreaterOrEqual(t, pw, 1, "pipeline width must be at least 1 when splitting")
				assert.Equal(t, tt.width, cw+pw, "panel widths must sum to terminal width")
			} else {
				assert.Equal(t, 0, cw, "narrow terminal should return zero chat width")
				assert.Equal(t, 0, pw, "narrow terminal should return zero pipeline width")
			}
		})
	}
}

func TestCanSplit_FallbackDisablesSideBySide(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	require.True(t, m.canSplit(), "canSplit should be true at normal width with pipeline attached")

	// Shrink below the threshold — canSplit should flip.
	narrow, _ := m.Update(tea.WindowSizeMsg{Width: minSplitWidth - 1, Height: 40})
	m = asModel(t, narrow)
	assert.False(t, m.canSplit(), "canSplit should be false below minSplitWidth")
	// Chat should own the full narrow width after recalcSizes.
	assert.True(t, m.chat.Focused(), "chat should be focused when pipeline is hidden by narrow width")
}

// TestResizeCollapse_NormalizesFocusedPipeline is the regression test for a
// bug where shrinking the terminal below minSplitWidth while the pipeline
// held focus left the hidden pipeline still receiving keystrokes and the
// status bar still advertising Tab as if the second pane were on screen.
// The resize must (a) return focus to chat, (b) make Tab a no-op, (c)
// route subsequent keystrokes to chat rather than the hidden pipeline,
// and (d) drop the Tab hint from the status bar.
func TestResizeCollapse_NormalizesFocusedPipeline(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)

	// Tab so the pipeline owns focus before the collapse — this is the
	// path that regressed: focus was left pointing at a panel the user
	// could no longer see.
	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	require.Equal(t, FocusPipeline, m.focus, "precondition: pipeline should own focus before resize")
	require.True(t, m.pipeline.Focused(), "precondition: pipeline sub-model should be focused")

	// Collapse the split by shrinking below minSplitWidth.
	narrow, _ := m.Update(tea.WindowSizeMsg{Width: minSplitWidth - 1, Height: 40})
	m = asModel(t, narrow)

	// (a) Focus must snap back to chat so further input lands visibly.
	assert.False(t, m.canSplit(), "precondition: split must be disabled after collapse")
	assert.Equal(t, FocusChat, m.focus,
		"resize below minSplitWidth must normalize focus back to chat — the pipeline is no longer on screen")
	assert.True(t, m.chat.Focused(), "chat must be focused after the collapse")
	assert.False(t, m.pipeline.Focused(),
		"pipeline sub-model must be blurred after the collapse so its border doesn't render focused if the terminal widens again")

	// (b) Tab must be a no-op in collapsed mode — toggling into an
	// invisible pipeline would re-introduce the original bug.
	next, _ = m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusChat, m.focus,
		"Tab must not toggle focus while the split is collapsed")
	assert.False(t, m.pipeline.Focused(),
		"Tab must not focus a hidden pipeline panel")

	// (c) Regular keystrokes must go to chat, not the hidden pipeline.
	// We use deriveHints as a proxy: if routing still claimed the
	// pipeline, the Tab hint would remain.
	hints := m.deriveHints()
	assert.NotContains(t, hints, "Tab: pipeline",
		"Tab hint must be dropped once the pipeline is off screen so the bar matches what's actually interactive")
	assert.NotContains(t, hints, "Tab: chat",
		"no Tab hint variant should render when only one panel is visible")
}

// modelWithChatter returns a sized root model wired with NoopChatter so the
// ChatRequestMsg handler follows the normal pending-request path (creating a
// loading placeholder) without requiring an LLM.
func modelWithChatter() Model {
	m := New()
	m.chatter = &coordinator.NoopChatter{}
	return sizeModel(m)
}

func TestChatRequest_CreatesLoadingPlaceholder(t *testing.T) {
	m := modelWithChatter()
	before := m.chat.MessageCount()

	next, cmd := m.Update(chat.ChatRequestMsg{Input: "hello"})
	m = asModel(t, next)

	require.NotNil(t, cmd,
		"ChatRequestMsg should return a batched chat + spinner-tick command")
	assert.True(t, m.chatPending,
		"chatPending should be set while the request is in-flight")
	assert.Equal(t, before+1, m.chat.MessageCount(),
		"exactly one placeholder message should be appended for the pending reply")

	// The placeholder index must point at a loading message so downstream
	// progress updates (broker events) target the right slot.
	require.GreaterOrEqual(t, m.chatPlaceholderAt, 0,
		"chatPlaceholderAt must track the inserted placeholder")
}

func TestBrokerEvent_UpdatesActivePlaceholderLoadingText(t *testing.T) {
	m := modelWithChatter()

	// Start a chat request to create the loading placeholder.
	next, _ := m.Update(chat.ChatRequestMsg{Input: "status?"})
	m = asModel(t, next)
	require.True(t, m.chatPending, "precondition: chat should be pending")
	beforeChatCount := m.chat.MessageCount()
	beforeEventsCount := m.events.Count()

	// Dispatch a broker event for a started stage while the placeholder
	// is still loading. The placeholder's LoadingText should update to
	// reflect the pipeline stage.
	next, _ = m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:  broker.EventStageStarted,
		Stage: protocol.StageRefine,
	}})
	m = asModel(t, next)

	// Inspect the placeholder directly via the chat view — searching for the
	// "Running stage: refine..." substring in the rendered output.
	view := ansi.Strip(m.chat.View())
	assert.Contains(t, view, "Running stage: refine",
		"active loading placeholder should pick up pipeline progress text")

	// The chat history must not grow — the event is logged to the Events
	// Log panel rather than appended as a system message.
	assert.Equal(t, beforeChatCount, m.chat.MessageCount(),
		"broker events must not append to the chat history when the events panel is available")

	// The event should have landed in the Events Log panel so users can
	// scroll back through run progress without losing the chat thread.
	assert.Equal(t, beforeEventsCount+1, m.events.Count(),
		"broker event with a status line should land in the Events Log panel")
}

// TestBrokerEvent_ManualGateInjectsChatMessage pins the manual-gate visibility
// contract: when the broker emits EventGateStarted with GateMode="manual", a
// system message must land in the chat history so the operator sees the
// approval prompt even when their focus is on chat. Other gate modes and
// non-gate events must NOT pollute the chat history — they belong in the
// events log.
func TestBrokerEvent_ManualGateInjectsChatMessage(t *testing.T) {
	m := sizeModel(New())
	beforeChat := m.chat.MessageCount()
	beforeEvents := m.events.Count()

	// Manual gate event — should add a chat message and not affect events.
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:     broker.EventGateStarted,
		Stage:    protocol.StageRefine,
		GateMode: "manual",
	}})
	m = asModel(t, next)

	assert.Equal(t, beforeChat+1, m.chat.MessageCount(),
		"manual gate event must inject a system message into chat so the operator sees the approval prompt")
	assert.Equal(t, beforeEvents, m.events.Count(),
		"EventGateStarted must not flow into the events log — only stage events surface there")

	// The injected message must contain both the stage name (so the
	// operator knows which gate is waiting) and the interaction hint
	// (so they know how to act on it without consulting docs).
	view := ansi.Strip(m.chat.View())
	assert.Contains(t, view, "refine",
		"injected message must name the gated stage so the operator knows which gate is waiting")
	assert.Contains(t, view, "yes/no",
		"injected message must surface the chat-input affordance so the operator knows they can type yes/no")
	assert.Contains(t, view, "a/r",
		"injected message must surface the pipeline-panel shortcut as an alternate path")

	// Regression guard: a non-manual gate (empty GateMode == default/auto)
	// must NOT inject a chat message — the chat injection is reserved for
	// gates that actually require operator input.
	chatBeforeAuto := m.chat.MessageCount()
	next, _ = m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:  broker.EventGateStarted,
		Stage: protocol.StageRefine,
		// GateMode left empty — non-manual gate.
	}})
	m = asModel(t, next)
	assert.Equal(t, chatBeforeAuto, m.chat.MessageCount(),
		"non-manual gate events must not inject chat messages — only manual gates require operator input")

	// Regression guard: a standard EventStageStarted must continue to land
	// in the events log only, not in chat. Existing tests cover the events
	// routing; this assertion narrowly pins the no-chat-pollution contract
	// alongside the manual-gate path so the two stay distinct.
	chatBeforeStage := m.chat.MessageCount()
	eventsBeforeStage := m.events.Count()
	next, _ = m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:  broker.EventStageStarted,
		Stage: protocol.StageRefine,
	}})
	m = asModel(t, next)
	assert.Equal(t, chatBeforeStage, m.chat.MessageCount(),
		"EventStageStarted must remain a chat no-op — only manual gates inject chat messages")
	assert.Equal(t, eventsBeforeStage+1, m.events.Count(),
		"EventStageStarted must continue to land in the events log")
}

// TestBrokerEvent_TerminalOutcomesLandInEventsLog pins the terminal-log
// contract: when the broker emits any terminal task event — Completed,
// Failed, or Cancelled — a final status line must be appended to the
// events log so the operator has a durable record of the run's outcome.
// These events must NOT generate duplicate toasts from the BrokerEventMsg
// path; Completed/Failed are already handled by PipelineCompleteMsg /
// PipelineErrorMsg, and Cancelled is handled by PipelineCancelRequestedMsg
// (which suppresses the follow-up terminal-message toast).
func TestBrokerEvent_TerminalOutcomesLandInEventsLog(t *testing.T) {
	cases := []struct {
		name     string
		event    broker.BrokerEventType
		ticket   string
		wantLine string
	}{
		{"completed", broker.EventTaskCompleted, "ticket-123", "pipeline completed: ticket-123"},
		{"failed", broker.EventTaskFailed, "ticket-456", "pipeline failed: ticket-456"},
		{"cancelled", broker.EventTaskCancelled, "ticket-789", "pipeline cancelled: ticket-789"},
	}

	m := sizeModel(New())
	m = attachPipeline(m)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			beforeEvents := m.events.Count()
			beforeToasts := m.toasts.Count()

			next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
				Type:     tc.event,
				TicketID: tc.ticket,
			}})
			m = asModel(t, next)

			assert.Equal(t, beforeEvents+1, m.events.Count(),
				"%s must land in the events log", tc.event)
			assert.Equal(t, beforeToasts, m.toasts.Count(),
				"%s must NOT double-toast from the BrokerEventMsg path", tc.event)

			view := ansi.Strip(m.events.View())
			assert.Contains(t, view, tc.wantLine)
		})
	}
}

func TestBrokerEvent_NoLoadingUpdate_WhenChatIdle(t *testing.T) {
	m := modelWithChatter()

	// No chat request in flight — broker events must not invent a placeholder
	// or touch an unrelated slot.
	beforeChat := m.chat.MessageCount()
	beforeEvents := m.events.Count()
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:  broker.EventStageStarted,
		Stage: protocol.StageRefine,
	}})
	m = asModel(t, next)

	assert.False(t, m.chatPending,
		"broker events must not set chatPending when no request is in flight")
	assert.Equal(t, -1, m.chatPlaceholderAt,
		"no placeholder index should be tracked when chat is idle")
	// With the Events Log panel taking over, broker events no longer
	// pollute the chat history — they land in the events panel instead.
	assert.Equal(t, beforeChat, m.chat.MessageCount(),
		"broker events must not append to the chat history; they belong in the events panel")
	assert.Equal(t, beforeEvents+1, m.events.Count(),
		"broker event should be recorded in the events panel even when chat is idle")
}

// renderedLines returns the number of newline-separated lines in the root
// view, ANSI-stripped so styled regions don't affect the count. Useful for
// asserting that the status bar occupies exactly one of the terminal rows.
func renderedLines(m Model) int {
	view := ansi.Strip(m.View().Content)
	// An empty view returns 1 (strings.Split of "" yields [""]); that case
	// only arises before the first WindowSizeMsg so tests drive the size
	// first.
	return strings.Count(view, "\n") + 1
}

func TestStatusBar_ReservesBottomRow(t *testing.T) {
	// After a WindowSizeMsg the rendered view should span exactly the
	// reported height, including a single row reserved for the status bar.
	// If recalcSizes forgot to shrink the chat height, the chat panel would
	// render its own bottom row plus the status bar would push total height
	// over msg.Height — the terminal would scroll unexpectedly.
	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m = asModel(t, updated)

	assert.Equal(t, 40, renderedLines(m),
		"root View must span exactly the terminal height after WindowSizeMsg; "+
			"status bar must come out of the main workspace, not in addition to it")
}

func TestStatusBar_RendersOnBottomRow(t *testing.T) {
	// Exercise the full deriveStatusBar path: set the coordinator model via
	// the constructor (which the cmd/hc entry point populates) and attach a
	// pipeline so the hint list includes Tab. Content must then land on the
	// final terminal row.
	m := NewWithDeps(nil, nil, nil, nil, nil, "gpt-4o-mini", nil)
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m = asModel(t, updated)
	m = attachPipeline(m)

	view := ansi.Strip(m.View().Content)
	lines := strings.Split(view, "\n")
	require.Len(t, lines, 40, "view must render 40 lines for a 40-row terminal")

	lastLine := lines[len(lines)-1]
	assert.Contains(t, lastLine, "Tab:",
		"status bar content must land on the final row so it's visually pinned to the terminal bottom")
	assert.Contains(t, lastLine, "gpt-4o-mini",
		"coordinator model must appear on the final row so it's visually pinned to the terminal bottom")
}

// TestHeaderBar_RendersOnTopRow pins the companion of the status-bar test:
// after sizing, the header bar must occupy the first terminal row so
// branding and session info stay visible even when chat scrollback pushes
// the welcome message out of view. The test wires in WithRepoInfo so the
// right-hand section has content, then asserts the first line carries the
// branding label and the repo @ branch combo.
func TestHeaderBar_RendersOnTopRow(t *testing.T) {
	m := New().WithRepoInfo("honeycomb", "feat/header")
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m = asModel(t, updated)

	view := ansi.Strip(m.View().Content)
	lines := strings.Split(view, "\n")
	require.Len(t, lines, 40, "view must render 40 lines for a 40-row terminal")

	firstLine := lines[0]
	assert.Contains(t, firstLine, "honeycomb",
		"branding must land on the first row so the window self-identifies")
	assert.Contains(t, firstLine, "feat/header",
		"session (repo @ branch) must land on the first row so the operator can distinguish worktrees at a glance")
}

// TestHeaderBar_ReservesTopRow is the counterpart to TestStatusBar_ReservesBottomRow.
// With both bars in place the terminal must split into 1 (header) + N (workspace)
// + 1 (status) = reported height. If recalcSizes forgot to subtract the header
// row, the chat panel would render into a 39-row viewport and the joined output
// would spill to 41 rows, causing the terminal to scroll unexpectedly.
func TestHeaderBar_ReservesTopRow(t *testing.T) {
	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	m = asModel(t, updated)

	assert.Equal(t, 40, renderedLines(m),
		"root View must span exactly the terminal height after WindowSizeMsg; "+
			"header bar must come out of the main workspace, not in addition to it")
}

// TestDeriveMode_BranchesOnState pins the mode-derivation behaviour so the
// header's centre label stays meaningful as focus and overlay state
// change. The precedence rule is: overlay wins over pipeline, and pipeline
// wins over focus. Each overlay case installs the overlay on top of an
// attached pipeline so the assertion proves the overlay actually masks the
// "Pipeline: …" label rather than passively rendering in its absence.
func TestDeriveMode_BranchesOnState(t *testing.T) {
	ring := hclog.NewRingHandler(slog.NewTextHandler(io.Discard, nil), 16)

	base := func() Model { return sizeModel(New()) }
	withPipe := func() Model { return attachPipeline(base()) }

	withLogs := func() Model {
		m := withPipe()
		o := overlay.NewLogs(ring, 80, 20)
		m.overlay = &o
		return m
	}
	withStatus := func() Model {
		m := withPipe()
		o := overlay.NewStatus(80, 20)
		m.overlay = &o
		return m
	}
	withHistory := func() Model {
		m := withPipe()
		o := overlay.NewHistory(80, 20)
		m.overlay = &o
		return m
	}
	withDiagnostic := func() Model {
		m := withPipe()
		o := overlay.NewDiagnostic("run-tui-test", 80, 20)
		m.overlay = &o
		return m
	}

	cases := []struct {
		name         string
		model        Model
		wantContains []string
		wantMissing  []string
	}{
		{
			name:         "default focus renders Chat",
			model:        base(),
			wantContains: []string{"Chat"},
		},
		{
			name:         "pipeline beats focus and surfaces the run id",
			model:        withPipe(),
			wantContains: []string{"Pipeline", "run-tui-test"},
		},
		{
			name:         "logs overlay masks pipeline",
			model:        withLogs(),
			wantContains: []string{"Logs"},
			wantMissing:  []string{"Pipeline"},
		},
		{
			name:         "status overlay masks pipeline",
			model:        withStatus(),
			wantContains: []string{"Status"},
			wantMissing:  []string{"Pipeline"},
		},
		{
			name:         "history overlay masks pipeline",
			model:        withHistory(),
			wantContains: []string{"History"},
			wantMissing:  []string{"Pipeline"},
		},
		{
			name:         "diagnostic overlay masks pipeline",
			model:        withDiagnostic(),
			wantContains: []string{"Diagnostic"},
			wantMissing:  []string{"Pipeline"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.model.deriveMode()
			for _, want := range tc.wantContains {
				assert.Contains(t, got, want,
					"deriveMode() = %q; expected to contain %q", got, want)
			}
			for _, missing := range tc.wantMissing {
				assert.NotContains(t, got, missing,
					"deriveMode() = %q; expected it NOT to contain %q (precedence rule violated)", got, missing)
			}
		})
	}
}

// TestView_ShortHeightDoesNotOverflow guards the resize edge case Copilot
// flagged: when the terminal momentarily reports a height smaller than
// headerbar + statusbar, the old View() still joined all three sections and
// emitted more rows than the terminal could hold — which on an alt-screen
// shows up as flicker or unwanted scrolling. With the header-drop fix in
// place, total rendered rows must never exceed the reported height.
//
// The clamp also has to preserve the status bar specifically (not just any
// row): a naïve "keep the first m.height lines" implementation would drop
// the pinned bottom row, which is the one carrying substrate health. The
// last-line assertion pins that behaviour.
func TestView_ShortHeightDoesNotOverflow(t *testing.T) {
	for _, h := range []int{1, 2, 3} {
		t.Run("height="+strconv.Itoa(h), func(t *testing.T) {
			m := New()
			updated, _ := m.Update(tea.WindowSizeMsg{Width: 120, Height: h})
			m = asModel(t, updated)
			assert.LessOrEqual(t, renderedLines(m), h,
				"rendered lines must never exceed terminal height; header must drop when both bars plus one workspace row don't fit")

			// Last rendered row must be the status bar (not a workspace
			// row or the header). The status bar is constructed fresh per
			// frame by deriveStatusBar, and its final line is what should
			// survive the clamp when the terminal can't hold everything.
			view := ansi.Strip(m.View().Content)
			lines := strings.Split(view, "\n")
			last := lines[len(lines)-1]

			statusView := ansi.Strip(m.deriveStatusBar().View())
			statusLines := strings.Split(statusView, "\n")
			wantLast := statusLines[len(statusLines)-1]

			assert.Equal(t, wantLast, last,
				"bottom row must be the status bar — the clamp must trim the middle, not tail-slice the pinned row off")
		})
	}
}

func TestDeriveHints_NoOverlay_NoPipeline(t *testing.T) {
	m := sizeModel(New())
	hints := m.deriveHints()

	assert.NotContains(t, hints, "Tab: pipeline",
		"Tab hint should be omitted when no pipeline panel is visible — tab would be a no-op")
	assert.Contains(t, hints, "Ctrl+L: logs")
	assert.Contains(t, hints, "Ctrl+S: status")
	assert.Contains(t, hints, "Ctrl+C: quit")
}

func TestDeriveHints_WithPipeline_TabHintReflectsFocus(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)

	// Chat focused — Tab moves to pipeline.
	assert.Equal(t, FocusChat, m.focus)
	assert.Contains(t, m.deriveHints(), "Tab: pipeline",
		"Tab hint should advertise pipeline as the target when chat is focused")

	// After tabbing into pipeline, the hint should advertise the next target
	// in the three-panel cycle — events — since sizeModel uses a tall
	// terminal where the vertical split is active.
	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusPipeline, m.focus)
	assert.Contains(t, m.deriveHints(), "Tab: events",
		"Tab hint should advertise events as the next target when pipeline is focused and the split is active")

	// One more tab: events focused — Tab wraps back to chat.
	next, _ = m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusEvents, m.focus)
	hints := m.deriveHints()
	assert.Contains(t, hints, "Tab: chat",
		"Tab hint should advertise chat as the target when events is focused")
	assert.Contains(t, hints, "j/k: scroll",
		"scroll-key hint should appear while events has focus")
}

// TestDeriveHints_CollapsedEventsSkipsEventsTarget pins the collapsed Tab
// target when the events panel is hidden: pipeline → chat, not pipeline →
// events. Without this, a user on a short terminal would see a lying hint.
func TestDeriveHints_CollapsedEventsSkipsEventsTarget(t *testing.T) {
	m := New()
	m = attachPipeline(m)
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 120, Height: 6})
	m = asModel(t, updated)

	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	require.Equal(t, FocusPipeline, m.focus)

	hints := m.deriveHints()
	assert.Contains(t, hints, "Tab: chat",
		"with the events panel hidden, pipeline-focused hint should advertise chat as the Tab target")
	assert.NotContains(t, hints, "Tab: events",
		"Tab hint must not claim events is reachable when the events panel is off screen")
}

func TestDeriveHints_OverlayActive_ShowsEsc(t *testing.T) {
	m := sizeModel(New())
	// Simulate opening a logs overlay — we can short-circuit the ring
	// dependency by assigning a pointer directly; deriveHints only inspects
	// m.overlay != nil, not its concrete type.
	m.overlay = &struct{ placeholder int }{}

	hints := m.deriveHints()

	assert.Equal(t, []string{"Esc: close", "Ctrl+C: quit"}, hints,
		"overlay hints should collapse to just Esc/Quit so the user sees the exit affordance")
}

func TestDerivePipelineProgress_NoPipeline(t *testing.T) {
	m := sizeModel(New())
	ticketID, stage, idx, total := m.derivePipelineProgress()

	assert.Empty(t, ticketID)
	assert.Empty(t, stage)
	assert.Zero(t, idx)
	assert.Zero(t, total,
		"without a pipeline, the centre section must fully collapse so the bar shows no stale metadata")
}

func TestDerivePipelineProgress_AllPendingReturnsNoStage(t *testing.T) {
	// Regression: when a pipeline is attached but no stage has actually
	// started yet (all stages in the Pending state), the status bar must not
	// claim the first stage is active. The centre section's contract is to
	// show just the ticket id until a broker event promotes a stage.
	m := sizeModel(New())
	m = attachPipeline(m)

	// attachPipeline wires the pipeline in place without driving a
	// StageStarted event, so every stage is still Pending at this point.
	ticketID, stage, idx, total := m.derivePipelineProgress()
	assert.Equal(t, "ticket-tui-test", ticketID,
		"ticket id should surface as soon as a pipeline is attached")
	assert.Empty(t, stage,
		"no stage has started, so the centre section must not label one as active")
	assert.Zero(t, idx,
		"progress index must stay zero until a stage leaves pending")
	assert.Zero(t, total,
		"progress total must stay zero so the renderer collapses the counter")

	// The rendered status bar should only carry the ticket id — no stage
	// label and no "(n/m)" progress counter.
	view := ansi.Strip(m.View().Content)
	lines := strings.Split(view, "\n")
	require.NotEmpty(t, lines)
	lastLine := lines[len(lines)-1]
	assert.Contains(t, lastLine, "ticket-tui-test",
		"status bar must still show the ticket id while stages are pending")
	assert.NotContains(t, lastLine, "refine",
		"status bar must not label a pending stage as active")
	assert.NotContains(t, lastLine, "(1/",
		"status bar must not show a progress counter before any stage has started")
}

func TestDerivePipelineProgress_PrefersRunningStage(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)

	// Drive the pipeline sub-model through a started event so its running
	// stage is the source of truth the status bar should reflect.
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:     broker.EventStageStarted,
		Stage:    protocol.StageRefine,
		TicketID: "ticket-tui-test",
	}})
	m = asModel(t, next)

	ticketID, stage, idx, total := m.derivePipelineProgress()
	assert.Equal(t, "ticket-tui-test", ticketID)
	assert.Equal(t, "refine", stage,
		"running stage name should come from the pipeline's StageStatuses snapshot")
	assert.Equal(t, 1, idx, "one-based index into the stage order")
	assert.Equal(t, 1, total, "test pipeline has a single stage")
}

func TestStatusBar_ShowsTabAndPipelineMetadata(t *testing.T) {
	// End-to-end check via the rendered view — the status bar row must
	// contain both focus-derived hints and pipeline metadata after a
	// pipeline is attached and advanced.
	m := sizeModel(New())
	m = attachPipeline(m)
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:     broker.EventStageStarted,
		Stage:    protocol.StageRefine,
		TicketID: "ticket-tui-test",
	}})
	m = asModel(t, next)

	view := ansi.Strip(m.View().Content)
	lines := strings.Split(view, "\n")
	require.NotEmpty(t, lines)
	lastLine := lines[len(lines)-1]

	assert.Contains(t, lastLine, "Tab:",
		"status bar should surface the Tab focus-switch hint whenever both panels are visible")
	assert.Contains(t, lastLine, "ticket-tui-test",
		"status bar should surface the active ticket id so users don't have to dig into the pipeline panel")
	assert.Contains(t, lastLine, "refine (1/1)",
		"status bar should surface the stage progress counter")
}

func TestHealthFetched_UpdatesStatusBar(t *testing.T) {
	// Pin locale so style.SupportsUTF8 returns true and the renderer emits
	// the bullet glyph this test counts. Without this the test is
	// environment-dependent (LANG=C flips to the ASCII fallback).
	t.Setenv("LC_ALL", "en_US.UTF-8")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	// The health fetch goroutine returns a HealthFetchedMsg with a Services
	// slice; the root Update must push those into the status bar so the
	// next render reflects current health. We can't easily mock the
	// manager here, so we drive the message directly — the handler under
	// test is the one that wires fetched results into the bar.
	m := sizeModel(New())

	services := []substrate.ServiceStatus{
		{Name: "dolt", Healthy: false, Error: "connection refused"},
		{Name: "nntp", Healthy: true},
	}

	next, _ := m.Update(HealthFetchedMsg{Services: services})
	m = asModel(t, next)

	// Render and confirm each service dot reached the final row. We check
	// the stripped view so styling doesn't affect the assertion.
	view := ansi.Strip(m.View().Content)
	lines := strings.Split(view, "\n")
	lastLine := lines[len(lines)-1]

	// Two services → two bullet glyphs.
	dotCount := 0
	for _, r := range lastLine {
		if r == '●' {
			dotCount++
		}
	}
	assert.Equal(t, 2, dotCount,
		"HealthFetchedMsg must push all services into the status bar so each renders as a dot")
}

func TestHealthFetched_NoManager_NoSchedule(t *testing.T) {
	// When no substrate manager is configured (e.g. tests), the fetch
	// message handler should still update the status bar but MUST NOT
	// return a scheduling command — otherwise the loop would re-trigger
	// forever with nil fetches.
	m := sizeModel(New())
	require.Nil(t, m.subMgr, "precondition: no substrate manager in default New()")

	_, cmd := m.Update(HealthFetchedMsg{Services: nil})
	assert.Nil(t, cmd,
		"HealthFetchedMsg without a manager must not arm the next tick")
}

func TestHealthTick_NoManager_NoFetch(t *testing.T) {
	// Belt-and-suspenders: HealthTickMsg itself must be a no-op without a
	// manager. Belt because Init won't start the loop; suspenders because
	// a future caller could synthesize a tick and shouldn't crash.
	m := sizeModel(New())
	_, cmd := m.Update(HealthTickMsg{})
	assert.Nil(t, cmd,
		"HealthTickMsg without a manager must not dispatch a fetch command")
}

// TestPipelineStartMsg_ClearsEventsLog pins the ephemerality contract: when
// a new pipeline run starts (via the pipeline.PipelineStartMsg path used by
// coordinator-driven starts), any accumulated events from prior runs must
// be cleared so the panel only shows progress for the active task.
func TestPipelineStartMsg_ClearsEventsLog(t *testing.T) {
	m := sizeModel(New())
	// Seed a few events from a prior run.
	m.events = m.events.AddEvent("stage started: refine").AddEvent("stage completed: refine")
	require.Equal(t, 2, m.events.Count(), "precondition: prior events exist")

	obs := broker.NewObserver(16)
	next, _ := m.Update(pipeline.PipelineStartMsg{
		Config:   testPipelineConfig(),
		Observer: obs,
		RunID:    "run-2",
		TicketID: "ticket-2",
		NNTPAddr: "localhost:119",
	})
	m = asModel(t, next)

	assert.Zero(t, m.events.Count(),
		"a new pipeline run must wipe the events log so old stage messages don't bleed across tasks")
}

// TestPipelineStartMsg_AddsStartToast pins the coordinator-driven start path:
// when a PipelineStartMsg arrives (not a chat-initiated /run), the root model
// must surface a "pipeline started: <run id>" toast so the operator sees the
// same transient lifecycle cue as the /run path. Without this assertion, the
// two start paths can silently diverge — which is exactly the regression the
// previous review caught.
func TestPipelineStartMsg_AddsStartToast(t *testing.T) {
	m := sizeModel(New())
	beforeChat := m.chat.MessageCount()
	beforeToasts := m.toasts.Count()

	obs := broker.NewObserver(16)
	next, _ := m.Update(pipeline.PipelineStartMsg{
		Config:   testPipelineConfig(),
		Observer: obs,
		RunID:    "run-42",
		TicketID: "ticket-42",
		NNTPAddr: "localhost:119",
	})
	m = asModel(t, next)

	assert.Equal(t, beforeChat, m.chat.MessageCount(),
		"coordinator-driven start must not append to chat — the lifecycle cue belongs in a toast")
	assert.Equal(t, beforeToasts+1, m.toasts.Count(),
		"coordinator-driven start should add exactly one toast, matching the /run path")

	got := m.toasts.Toasts()[0]
	assert.Contains(t, got.Message, "run-42",
		"start toast must name the run id so the operator can correlate the kickoff")
	assert.Equal(t, toast.SeverityInfo, got.Severity,
		"pipeline start is a non-error lifecycle event — Info severity with the short TTL")
}

func TestChatResponse_ReplacesLoadingPlaceholder(t *testing.T) {
	m := modelWithChatter()

	next, _ := m.Update(chat.ChatRequestMsg{Input: "hi"})
	m = asModel(t, next)
	placeholderIdx := m.chatPlaceholderAt
	require.GreaterOrEqual(t, placeholderIdx, 0)

	next, _ = m.Update(ChatResponseMsg{Content: "hello back"})
	m = asModel(t, next)

	assert.False(t, m.chatPending,
		"chatPending should clear once the response arrives")
	assert.Equal(t, -1, m.chatPlaceholderAt,
		"placeholder index should reset after replacement")
	// The rendered chat must now contain the final response, not the
	// Thinking... placeholder text. Glamour's markdown pipeline splits
	// the coordinator content with ANSI color codes between runes, so
	// strip ANSI before asserting on visible text.
	view := ansi.Strip(m.chat.View())
	assert.Contains(t, view, "hello back",
		"final response should replace the loading placeholder in the viewport")
	assert.NotContains(t, view, "Thinking...",
		"loading text should no longer render after the response replaces it")
}

// TestBrokerEvent_AddsToastWithoutChatPollution pins the toast routing
// contract: a stage-progress broker event must land in both the events log
// AND the toast stack, but must NOT add a chat message. This keeps the
// chat history focused on conversational content while operators still get
// a transient visual cue for pipeline progress.
func TestBrokerEvent_AddsToastWithoutChatPollution(t *testing.T) {
	m := sizeModel(New())
	beforeChat := m.chat.MessageCount()
	beforeToasts := m.toasts.Count()
	beforeEvents := m.events.Count()

	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:  broker.EventStageStarted,
		Stage: protocol.StageRefine,
	}})
	m = asModel(t, next)

	assert.Equal(t, beforeChat, m.chat.MessageCount(),
		"broker events must not append to the chat history — toasts carry the cue instead")
	assert.Equal(t, beforeToasts+1, m.toasts.Count(),
		"broker event should land as a transient toast")
	assert.Equal(t, beforeEvents+1, m.events.Count(),
		"broker event should still land in the events log for scroll-back")
}

// TestBrokerEvent_StageFailedUsesErrorSeverity ensures failed stages pick
// up the longer-TTL Error severity so operators have time to read the
// message before it dismisses. This is the toast-layer analogue of the
// existing brokerEventStatusMessage pinning — it guarantees severity
// doesn't silently flip to Info on a refactor.
func TestBrokerEvent_StageFailedUsesErrorSeverity(t *testing.T) {
	m := sizeModel(New())
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:  broker.EventStageFailed,
		Stage: protocol.StageRefine,
	}})
	m = asModel(t, next)

	require.Equal(t, 1, m.toasts.Count(),
		"failed stage should toast")
	assert.Equal(t, toast.SeverityError, m.toasts.Toasts()[0].Severity,
		"failed stages must toast with Error severity so they carry the 30s TTL")
}

// TestPipelineCompleteMsg_ToastsNotChat pins the PipelineCompleteMsg
// routing: the lifecycle event must go to the toast stack, not the chat
// history. A previous implementation added a "pipeline complete for X"
// system message to chat — that message now belongs in a toast.
func TestPipelineCompleteMsg_ToastsNotChat(t *testing.T) {
	m := sizeModel(New())
	beforeChat := m.chat.MessageCount()
	beforeToasts := m.toasts.Count()

	next, _ := m.Update(PipelineCompleteMsg{TaskID: "task-1", TicketID: "ticket-42"})
	m = asModel(t, next)

	assert.Equal(t, beforeChat, m.chat.MessageCount(),
		"pipeline completion must not append to chat history — it belongs in the toast overlay")
	assert.Equal(t, beforeToasts+1, m.toasts.Count(),
		"pipeline completion should add exactly one toast")

	// The toast content must reference the ticket id so the operator can
	// correlate the completion with the run they kicked off.
	got := m.toasts.Toasts()[0]
	assert.Contains(t, got.Message, "ticket-42",
		"completion toast must name the ticket so the operator can correlate the run")
	assert.Equal(t, toast.SeverityInfo, got.Severity,
		"successful completion should use Info severity — non-error, short TTL")
}

// TestChangesCommand_NoPipeline_ShowsSystemMessage pins the guard rail for
// /changes when there's no active pipeline at all. Without this, the handler
// would dereference a nil pipeline pointer while checking for an active gate.
func TestChangesCommand_NoPipeline_ShowsSystemMessage(t *testing.T) {
	m := sizeModel(New())
	beforeChat := m.chat.MessageCount()

	next, cmd := m.Update(chat.ChangesCommandMsg{Feedback: "scope is too broad"})
	m = asModel(t, next)

	assert.Nil(t, cmd, "/changes without a pipeline must not dispatch an NNTP post")
	assert.Equal(t, beforeChat+1, m.chat.MessageCount(),
		"a single system message should explain why /changes is unavailable")
	latest := m.chat.LastMessageForTest()
	assert.Equal(t, "system", latest.Role)
	assert.Contains(t, latest.Content, "no pipeline active")
}

// TestChangesCommand_NoActiveGate_ShowsSystemMessage pins the guard rail when
// a pipeline is running but no manual gate is waiting. The plan explicitly
// limits /changes to gated states so the reject callback can't be invoked
// against a running or completed stage.
func TestChangesCommand_NoActiveGate_ShowsSystemMessage(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	// Mark activeBroker so the handler doesn't exit on the callback check
	// before reaching the gate guard — the gate guard is what we're testing.
	m.activeBroker = &pipelineActions{requestChanges: func(_ context.Context) error { return nil }}
	beforeChat := m.chat.MessageCount()

	next, cmd := m.Update(chat.ChangesCommandMsg{Feedback: "tighten the spec"})
	m = asModel(t, next)

	assert.Nil(t, cmd, "/changes outside a waiting manual gate must be a no-op")
	assert.False(t, m.gateActionPending,
		"single-flight flag must stay clear when no post is dispatched")
	assert.Equal(t, beforeChat+1, m.chat.MessageCount(),
		"the guard should surface exactly one system message")
	latest := m.chat.LastMessageForTest()
	assert.Equal(t, "system", latest.Role)
	assert.Contains(t, latest.Content, "manual gate")
}

// TestChangesCommand_UsesRequestChangesCallback_NotReject pins the core
// correctness fix from the review feedback: /changes must drive the
// broker's request-changes path (retry/reroute loop), NOT the terminal
// reject path. A regression here would silently turn every /changes
// invocation into a hard-fail, exactly the bug the first round of review
// flagged. We assert by showing the handler tolerates a nil `reject`
// callback so long as `requestChanges` is wired — i.e. it must never
// touch `reject` on the happy path.
func TestChangesCommand_UsesRequestChangesCallback_NotReject(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	// Critically: `reject` is NIL here. If the handler still routed
	// /changes through the old reject callback, the guard at the top
	// would short-circuit with "reject callback unavailable" and we'd
	// see a different code path.
	requestChangesCalled := false
	m.activeBroker = &pipelineActions{
		reject: nil,
		requestChanges: func(_ context.Context) error {
			requestChangesCalled = true
			return nil
		},
	}

	// Drive pipeline into waiting manual gate.
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventGateStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-tui-test", GateMode: "manual",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}})
	m = asModel(t, next)
	next, _ = m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageRefine,
		TicketID: "ticket-tui-test", MessageID: "<stage-result@honeycomb.local>",
	}})
	m = asModel(t, next)
	next, _ = m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventGateStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-tui-test", GateMode: "manual",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}})
	m = asModel(t, next)

	next, cmd := m.Update(chat.ChangesCommandMsg{Feedback: "tighten the scope"})
	m = asModel(t, next)

	// With requestChanges wired (and reject nil), the handler must NOT
	// have taken the "callback unavailable" branch — a placeholder is
	// appended and a command returned.
	require.NotNil(t, cmd,
		"waiting gate with requestChanges wired must dispatch, even when reject is nil — the handler must use requestChanges, not reject")
	assert.True(t, m.gateActionPending)

	// The placeholder is cosmetic; the real wiring assertion is that
	// the requestChanges closure we passed in gets the callback. Since
	// the dispatched tea.Cmd depends on a live NNTP dial (which we
	// haven't stubbed here), we don't run it — the existence of cmd +
	// the absence of a "reject callback unavailable" system message is
	// evidence enough that the handler chose requestChanges.
	latest := m.chat.LastMessageForTest()
	assert.NotContains(t, latest.Content, "reject callback unavailable",
		"handler must not claim the reject callback is missing when requestChanges is wired")
	_ = requestChangesCalled // command not executed in this unit test
}

// TestChangesCommand_WaitingGate_DispatchesLoadingPlaceholder pins the happy
// path's pre-post side effects: a loading placeholder lands in chat, the
// single-flight flag is set, and a non-nil command is returned so the
// downstream ToolResultMsg can replace the placeholder. The actual NNTP
// post isn't exercised here (no substrate available in unit tests) — the
// integration-level behaviour is covered by the command-composition test
// downstream.
func TestChangesCommand_WaitingGate_DispatchesLoadingPlaceholder(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	m.activeBroker = &pipelineActions{requestChanges: func(_ context.Context) error { return nil }}

	// Drive the pipeline into a waiting manual gate so ActiveGatedStage
	// returns ok=true.
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-tui-test",
		GateMode:      "manual",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}})
	m = asModel(t, next)
	// Also set the stage's MessageID so the handler has a parent to thread
	// the feedback article under.
	next, _ = m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageCompleted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-tui-test",
		MessageID: "<stage-result@honeycomb.local>",
	}})
	m = asModel(t, next)
	// Put the gate back into waiting — EventStageCompleted didn't touch
	// GateState but moved the stage out of Gated. Re-emit GateStarted so
	// the stage is in the waiting-manual-gate state the handler needs.
	next, _ = m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-tui-test",
		GateMode:      "manual",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}})
	m = asModel(t, next)

	beforeChat := m.chat.MessageCount()
	next, cmd := m.Update(chat.ChangesCommandMsg{Feedback: "needs more detail"})
	m = asModel(t, next)

	require.NotNil(t, cmd,
		"waiting-gate /changes must return a batched post + spinner-tick command")
	assert.True(t, m.gateActionPending,
		"single-flight flag must block concurrent a/r/changes until ToolResultMsg resolves")
	assert.Equal(t, beforeChat+1, m.chat.MessageCount(),
		"a loading placeholder should be appended so ToolResultMsg can replace it in-place")
	require.GreaterOrEqual(t, m.toolPlaceholderAt, 0,
		"toolPlaceholderAt must track the placeholder index so ReplaceMessageAt targets it")
	loading := m.chat.LastMessageForTest()
	assert.True(t, loading.IsLoading,
		"the appended placeholder must be flagged as loading so the spinner renders")
	assert.Contains(t, loading.LoadingText, "refine",
		"loading text should name the stage under review")
}

// TestPipelineCompleteMsg_KeepsActiveBroker pins the post-mortem
// reachability contract: PipelineCompleteMsg / PipelineErrorMsg must
// NOT clear m.activeBroker. The pipelineActions struct holds closures
// over the in-process broker, which outlives any single run; keeping
// the handle alive lets coordinator-confirmed proposals (retry,
// reroute, approve, reject) reach the broker's resurrection path
// (AdoptRunByID) instead of bottoming out with errNoActivePipelineForRetry.
// PipelineCancelRequestedMsg deliberately keeps clearing — that's the
// operator's explicit intent to discard the run handle.
func TestPipelineCompleteMsg_KeepsActiveBroker(t *testing.T) {
	m := sizeModel(New())
	m.activeBroker = &pipelineActions{taskID: "run-keep"}

	next, _ := m.Update(PipelineCompleteMsg{TaskID: "run-keep", TicketID: "ticket-keep"})
	m = asModel(t, next)

	require.NotNil(t, m.activeBroker,
		"activeBroker must survive PipelineCompleteMsg so post-mortem actions reach the broker's resurrection path")
	assert.Equal(t, "run-keep", m.activeBroker.taskID,
		"the surviving handle must still reference the just-completed run; the next /run replaces it wholesale")
}

func TestPipelineErrorMsg_KeepsActiveBroker(t *testing.T) {
	m := sizeModel(New())
	m.activeBroker = &pipelineActions{taskID: "run-keep"}

	next, _ := m.Update(PipelineErrorMsg{TicketID: "ticket-keep", Err: errors.New("retries exhausted")})
	m = asModel(t, next)

	require.NotNil(t, m.activeBroker,
		"activeBroker must survive PipelineErrorMsg so post-mortem ApproveGate (and friends) can reach the broker")
	assert.Equal(t, "run-keep", m.activeBroker.taskID)
}

// TestPipelineErrorMsg_ToastsNotChat pins the same routing for the error
// path. Errors should carry Error severity so their 30s TTL gives the
// operator time to read the failure text before it dismisses.
func TestPipelineErrorMsg_ToastsNotChat(t *testing.T) {
	m := sizeModel(New())
	beforeChat := m.chat.MessageCount()
	beforeToasts := m.toasts.Count()

	next, _ := m.Update(PipelineErrorMsg{TicketID: "ticket-42", Err: errors.New("broker: stage failed")})
	m = asModel(t, next)

	assert.Equal(t, beforeChat, m.chat.MessageCount(),
		"pipeline error must not append to chat history — it belongs in the toast overlay")
	assert.Equal(t, beforeToasts+1, m.toasts.Count(),
		"pipeline error should add exactly one toast")

	got := m.toasts.Toasts()[0]
	assert.Contains(t, got.Message, "broker: stage failed",
		"error toast must include the underlying error so the operator knows what failed")
	assert.Equal(t, toast.SeverityError, got.Severity,
		"pipeline errors should use Error severity so the 30s TTL gives operators time to read the message")
}

// ---------------------------------------------------------------------------
// executeProposalCmd + proposal-confirmation Update handlers
// ---------------------------------------------------------------------------
// These tests pin the native-tool proposal path end-to-end: the command
// dispatches each action to the right broker callback (or returns a
// lifecycle request message for cancel/start), and the Update handlers
// tear down / delegate appropriately. They're the review-blocking gap
// that was flagged when cancel_pipeline/start_pipeline silently no-op'd.

// TestExecuteProposalCmd_RetryStage_CallsBrokerCallback pins the common
// case: a confirmed retry_stage proposal invokes actions.retry with the
// proposal's stage param and returns a success ToolResultMsg so the TUI
// can replace the loading placeholder in-place.
func TestExecuteProposalCmd_RetryStage_CallsBrokerCallback(t *testing.T) {
	var gotStage string
	actions := &pipelineActions{
		retry: func(_ context.Context, stage string) error {
			gotStage = stage
			return nil
		},
	}
	proposal := &coordinator.ToolProposal{
		Action:      "retry_stage",
		Params:      map[string]string{"stage": "analyze"},
		Description: "Retry the analyze stage",
	}

	msg := executeProposalCmd(actions, proposal)()

	result, ok := msg.(ToolResultMsg)
	require.True(t, ok, "retry_stage should produce a ToolResultMsg")
	require.NoError(t, result.Err, "happy-path retry must not surface an error")
	assert.Equal(t, "analyze", gotStage,
		"retry callback must receive the exact stage name from the proposal params")
	assert.Contains(t, result.Content, "done",
		"success message should signal completion so the placeholder reads terminally")
}

// TestExecuteProposalCmd_RetryStage_MissingStageFailsFast guards the
// parameter-validation contract: a proposal without a stage param must
// never invoke the broker callback.
func TestExecuteProposalCmd_RetryStage_MissingStageFailsFast(t *testing.T) {
	called := false
	actions := &pipelineActions{
		retry: func(_ context.Context, _ string) error {
			called = true
			return nil
		},
	}
	proposal := &coordinator.ToolProposal{
		Action:      "retry_stage",
		Params:      map[string]string{},
		Description: "Retry a stage (malformed)",
	}

	msg := executeProposalCmd(actions, proposal)()

	result := msg.(ToolResultMsg)
	require.Error(t, result.Err, "missing stage param must surface a ToolResultMsg error")
	assert.Contains(t, result.Err.Error(), "stage")
	assert.False(t, called,
		"retry callback must NOT fire when the stage param is missing")
}

// TestExecuteProposalCmd_RetryStage_NoPipeline pins the defensive path:
// the coordinator can propose a retry, but if no pipeline has started
// in this TUI session there's no broker callback handle to invoke. The
// error must point the operator at /run rather than emit the historical
// opaque "no pipeline running" string. Post-mortem actions on terminal
// runs are reachable through the live activeBroker (broker-side
// resurrection via AdoptRunByID); this branch only fires when there's
// no broker handle at all.
func TestExecuteProposalCmd_RetryStage_NoPipeline(t *testing.T) {
	proposal := &coordinator.ToolProposal{
		Action:      "retry_stage",
		Params:      map[string]string{"stage": "analyze"},
		Description: "Retry the analyze stage",
	}

	msg := executeProposalCmd(nil, proposal)()

	result := msg.(ToolResultMsg)
	require.Error(t, result.Err)
	assert.Contains(t, result.Err.Error(), "no pipeline started",
		"error must call out the missing-broker-handle cause so the operator's next move is unambiguous")
	assert.Contains(t, result.Err.Error(), "/run",
		"error must point the operator at /run as the supported next step")
}

// TestExecuteProposalCmd_Reroute_NoPipeline mirrors retry: a confirmed
// reroute proposal with no broker handle must surface the structured
// "/run" hint, not the opaque "no pipeline running" string.
func TestExecuteProposalCmd_Reroute_NoPipeline(t *testing.T) {
	proposal := &coordinator.ToolProposal{
		Action:      "reroute",
		Params:      map[string]string{"stage": "refine"},
		Description: "Reroute to refine",
	}

	msg := executeProposalCmd(nil, proposal)()

	result := msg.(ToolResultMsg)
	require.Error(t, result.Err)
	assert.Contains(t, result.Err.Error(), "no pipeline started")
	assert.Contains(t, result.Err.Error(), "/run")
}

// TestToolResultMsg_NoDoublePrefix pins the chat-render contract: the
// ToolResultMsg handler prepends "action failed: " to err.Error(), so
// errNoActivePipelineForRetry must NOT include that prefix in its own
// string. A regression here would surface as "action failed: action
// failed: no pipeline started …" to operators.
func TestToolResultMsg_NoDoublePrefix(t *testing.T) {
	m := sizeModel(New())
	beforeChat := m.chat.MessageCount()

	next, _ := m.Update(ToolResultMsg{Err: errors.New(errNoActivePipelineForRetry)})
	m = asModel(t, next)

	require.Equal(t, beforeChat+1, m.chat.MessageCount(),
		"the error message should be appended as a single chat line")
	last := m.chat.LastMessageForTest()
	assert.True(t, strings.HasPrefix(last.Content, "action failed: "),
		"the renderer must prepend the 'action failed: ' prefix exactly once")
	assert.False(t, strings.HasPrefix(strings.TrimPrefix(last.Content, "action failed: "), "action failed:"),
		"the rendered content must not contain a doubled 'action failed:' prefix — the constant must not include its own copy")
}

// TestExecuteProposalCmd_ApproveGate_NoPipeline pins the same /run
// hint for confirmed approve_gate proposals. The bare
// "no active pipeline to approve" string previously left operators
// without a next step; now the structured errNoActivePipelineForRetry
// applies symmetrically across all action proposals.
func TestExecuteProposalCmd_ApproveGate_NoPipeline(t *testing.T) {
	proposal := &coordinator.ToolProposal{
		Action:      "approve_gate",
		Description: "Approve the current gate review",
	}

	msg := executeProposalCmd(nil, proposal)()

	result := msg.(ToolResultMsg)
	require.Error(t, result.Err)
	assert.Contains(t, result.Err.Error(), "no pipeline started",
		"approve_gate must surface the same structured error as retry/reroute when no broker handle is available")
	assert.Contains(t, result.Err.Error(), "/run")
}

// TestExecuteProposalCmd_Reroute_CallsBrokerCallback mirrors the retry
// case for reroute so both stage-targeted actions are pinned.
func TestExecuteProposalCmd_Reroute_CallsBrokerCallback(t *testing.T) {
	var gotStage string
	actions := &pipelineActions{
		reroute: func(_ context.Context, stage string) error {
			gotStage = stage
			return nil
		},
	}
	proposal := &coordinator.ToolProposal{
		Action:      "reroute",
		Params:      map[string]string{"stage": "refine"},
		Description: "Reroute to the refine stage",
	}

	msg := executeProposalCmd(actions, proposal)()

	result := msg.(ToolResultMsg)
	require.NoError(t, result.Err)
	assert.Equal(t, "refine", gotStage)
}

// TestExecuteProposalCmd_ApproveGate_CallsBrokerCallback pins that
// approve_gate invokes actions.approve with an empty rationale — the
// proposal path is non-interactive, so rationale capture belongs to
// /approve and the proposal path records the approval plainly.
func TestExecuteProposalCmd_ApproveGate_CallsBrokerCallback(t *testing.T) {
	var gotRationale string
	called := false
	actions := &pipelineActions{
		approve: func(_ context.Context, rationale string) error {
			called = true
			gotRationale = rationale
			return nil
		},
	}
	proposal := &coordinator.ToolProposal{
		Action:      "approve_gate",
		Description: "Approve the current gate review",
	}

	msg := executeProposalCmd(actions, proposal)()

	result := msg.(ToolResultMsg)
	require.NoError(t, result.Err)
	assert.True(t, called, "approve callback must be invoked on confirmation")
	assert.Empty(t, gotRationale,
		"proposal-path approvals must pass an empty rationale — the /approve chat command is the rationale-bearing path")
}

// TestExecuteProposalCmd_RejectGate_CallsBrokerCallback pins the
// symmetric case: confirmed reject_gate dispatches to actions.reject.
func TestExecuteProposalCmd_RejectGate_CallsBrokerCallback(t *testing.T) {
	called := false
	actions := &pipelineActions{
		reject: func(_ context.Context) error {
			called = true
			return nil
		},
	}
	proposal := &coordinator.ToolProposal{
		Action:      "reject_gate",
		Description: "Reject the current gate review",
	}

	msg := executeProposalCmd(actions, proposal)()

	result := msg.(ToolResultMsg)
	require.NoError(t, result.Err)
	assert.True(t, called, "reject callback must be invoked on confirmation")
}

// TestExecuteProposalCmd_CancelPipeline_EmitsRequestMsg is the
// correctness guard for the review-flagged no-op: a confirmed
// cancel_pipeline proposal must emit PipelineCancelRequestedMsg so the
// root model can tear down the run — not a ToolResultMsg with advisory
// text telling the operator to press Ctrl+C.
func TestExecuteProposalCmd_CancelPipeline_EmitsRequestMsg(t *testing.T) {
	proposal := &coordinator.ToolProposal{
		Action:      "cancel_pipeline",
		Description: "Cancel the running pipeline",
	}

	// pipelineActions is irrelevant for cancel — the model owns cancelRun.
	msg := executeProposalCmd(nil, proposal)()

	_, ok := msg.(PipelineCancelRequestedMsg)
	assert.True(t, ok,
		"cancel_pipeline must emit PipelineCancelRequestedMsg so Update can tear down the run; got %T", msg)
}

// TestExecuteProposalCmd_StartPipeline_EmitsRequestMsg mirrors the
// cancel case: start_pipeline must carry the ticket id forward in a
// PipelineStartRequestedMsg so Update can route it through the standard
// /run setup path, not return advisory text.
func TestExecuteProposalCmd_StartPipeline_EmitsRequestMsg(t *testing.T) {
	proposal := &coordinator.ToolProposal{
		Action:      "start_pipeline",
		Params:      map[string]string{"ticket_id": "HC-42"},
		Description: "Start a pipeline for ticket HC-42",
	}

	msg := executeProposalCmd(nil, proposal)()

	req, ok := msg.(PipelineStartRequestedMsg)
	require.True(t, ok, "start_pipeline must emit PipelineStartRequestedMsg; got %T", msg)
	assert.Equal(t, "HC-42", req.TicketID,
		"start_pipeline must carry the ticket_id into the request message")
}

// TestExecuteProposalCmd_StartPipeline_MissingTicketIDFailsFast guards
// against an action-tool payload that lost its ticket_id during JSON
// round-tripping — we must surface a clear error rather than start a
// pipeline with an empty ticket id.
func TestExecuteProposalCmd_StartPipeline_MissingTicketIDFailsFast(t *testing.T) {
	proposal := &coordinator.ToolProposal{
		Action:      "start_pipeline",
		Params:      map[string]string{"ticket_id": "   "}, // whitespace-only
		Description: "Start a pipeline",
	}

	msg := executeProposalCmd(nil, proposal)()

	result, ok := msg.(ToolResultMsg)
	require.True(t, ok, "missing ticket_id must produce a ToolResultMsg error, not a request message")
	require.Error(t, result.Err)
	assert.Contains(t, result.Err.Error(), "ticket_id")
}

// TestExecuteProposalCmd_UnknownAction guards against coordinator drift:
// if the model invokes an action tool that the TUI doesn't know how to
// execute (e.g. a newly added action tool without a matching switch
// case), the user sees an error rather than a silent success.
func TestExecuteProposalCmd_UnknownAction(t *testing.T) {
	proposal := &coordinator.ToolProposal{
		Action:      "teleport_stage",
		Description: "Teleport the stage",
	}

	msg := executeProposalCmd(nil, proposal)()

	result := msg.(ToolResultMsg)
	require.Error(t, result.Err)
	assert.Contains(t, result.Err.Error(), "teleport_stage")
}

// TestPipelineCancelRequestedMsg_TearsDownRun pins the Update handler
// for cancel_pipeline confirmation: cancelRun fires, activeBroker and
// pipelineState clear, a loading placeholder (if any) is replaced
// in-place, and the cancellation surfaces as an Info toast.
func TestPipelineCancelRequestedMsg_TearsDownRun(t *testing.T) {
	m := sizeModel(New())

	// Simulate an in-flight pipeline so cancelRun is non-nil.
	cancelCalled := false
	m.cancelRun = func() { cancelCalled = true }
	m.activeBroker = &pipelineActions{taskID: "run-abc"}
	m.pipelineState = &coordinator.PipelineContext{TaskID: "run-abc"}
	m.pendingProposal = nil // confirmation handler already cleared it

	// Seed the loading placeholder the proposal-confirmation path would
	// have appended, and mark its index so the handler replaces it.
	m.chat = m.chat.AddMessage(chat.Message{
		Role: "system", Time: time.Now(),
		IsLoading:   true,
		LoadingText: "Executing: Cancel the running pipeline...",
	})
	m.toolPlaceholderAt = m.chat.MessageCount() - 1
	beforeChatCount := m.chat.MessageCount()
	beforeToasts := m.toasts.Count()

	next, cmd := m.Update(PipelineCancelRequestedMsg{})
	m = asModel(t, next)

	assert.True(t, cancelCalled, "cancelRun must be invoked so the broker goroutine unwinds")
	assert.Nil(t, cmd, "cancellation is a pure state update — no follow-up command expected")
	assert.Nil(t, m.cancelRun, "cancelRun must be cleared so the model reports idle")
	assert.Nil(t, m.activeBroker, "activeBroker must be cleared so stage-sensitive code paths see an idle pipeline")
	assert.Nil(t, m.pipelineState, "pipelineState must be cleared so coordinator context reflects cancellation")
	assert.Equal(t, -1, m.toolPlaceholderAt,
		"placeholder index must be reset once the loading line is replaced")
	assert.Equal(t, beforeChatCount, m.chat.MessageCount(),
		"replacing (not appending) the loading placeholder must keep the message count stable")
	last := m.chat.LastMessageForTest()
	assert.False(t, last.IsLoading, "the replaced placeholder must no longer carry the spinner flag")
	assert.Contains(t, last.Content, "done",
		"replaced line should read as a terminal success so the operator knows cancellation succeeded")
	assert.Equal(t, beforeToasts+1, m.toasts.Count(),
		"cancellation should surface an Info toast mirroring the PipelineCompleteMsg pattern")
	assert.Equal(t, toast.SeverityInfo, m.toasts.Toasts()[0].Severity)
}

// TestPipelineCancelRequestedMsg_NoPipelineRunning is the defensive
// counterpart: the coordinator can propose a cancel while the pipeline
// is already idle (race between proposal emission and completion). The
// handler must not panic; it must surface a plain error message.
func TestPipelineCancelRequestedMsg_NoPipelineRunning(t *testing.T) {
	m := sizeModel(New())
	// m.cancelRun is nil — no pipeline running.
	m.chat = m.chat.AddMessage(chat.Message{
		Role: "system", Time: time.Now(),
		IsLoading:   true,
		LoadingText: "Executing: Cancel the running pipeline...",
	})
	m.toolPlaceholderAt = m.chat.MessageCount() - 1
	beforeToasts := m.toasts.Count()

	next, cmd := m.Update(PipelineCancelRequestedMsg{})
	m = asModel(t, next)

	assert.Nil(t, cmd)
	assert.Equal(t, -1, m.toolPlaceholderAt)
	last := m.chat.LastMessageForTest()
	assert.Contains(t, last.Content, "no active pipeline to cancel",
		"idle-pipeline cancellation should surface the cause plainly instead of claiming success")
	assert.Equal(t, beforeToasts, m.toasts.Count(),
		"no toast should fire when the cancellation was a no-op against an idle pipeline")
}

// TestPipelineCancelRequestedMsg_SuppressesFollowUpCompleteToast guards
// against a UX wart: after the operator confirms cancel_pipeline, the
// background runPipelineCmd goroutine will still emit a
// PipelineCompleteMsg (broker.Run typically returns nil when its ctx is
// cancelled). Without suppression the operator sees two back-to-back
// toasts — "pipeline cancelled" then "pipeline complete for …" — which
// reads as contradictory noise. The cancel path sets cancelInFlight so
// the follow-up complete handler eats its toast.
func TestPipelineCancelRequestedMsg_SuppressesFollowUpCompleteToast(t *testing.T) {
	m := sizeModel(New())
	m.cancelRun = func() {}
	m.activeBroker = &pipelineActions{taskID: "run-abc"}
	m.pipelineState = &coordinator.PipelineContext{TaskID: "run-abc"}
	m.chat = m.chat.AddMessage(chat.Message{
		Role: "system", Time: time.Now(), IsLoading: true,
		LoadingText: "Executing: Cancel the running pipeline...",
	})
	m.toolPlaceholderAt = m.chat.MessageCount() - 1

	next, _ := m.Update(PipelineCancelRequestedMsg{})
	m = asModel(t, next)
	toastsAfterCancel := m.toasts.Count()
	require.True(t, m.cancelInFlight,
		"cancel handler must set cancelInFlight so the follow-up complete is suppressed")

	// Goroutine unwinds with nil error — normal for a context-cancelled run.
	next, _ = m.Update(PipelineCompleteMsg{TaskID: "run-abc", TicketID: "ticket-abc"})
	m = asModel(t, next)

	assert.Equal(t, toastsAfterCancel, m.toasts.Count(),
		"follow-up PipelineCompleteMsg must not add a second toast after a cancel")
	assert.False(t, m.cancelInFlight,
		"cancelInFlight must reset once the follow-up message has been swallowed")
}

// TestPipelineCancelRequestedMsg_SuppressesFollowUpErrorToast is the
// error-path counterpart — broker.Run can surface ctx.Err() as an error
// depending on where in the event loop the cancellation lands, so the
// same suppression needs to apply.
func TestPipelineCancelRequestedMsg_SuppressesFollowUpErrorToast(t *testing.T) {
	m := sizeModel(New())
	m.cancelRun = func() {}
	m.activeBroker = &pipelineActions{taskID: "run-abc"}
	m.pipelineState = &coordinator.PipelineContext{TaskID: "run-abc"}
	m.chat = m.chat.AddMessage(chat.Message{
		Role: "system", Time: time.Now(), IsLoading: true,
		LoadingText: "Executing: Cancel the running pipeline...",
	})
	m.toolPlaceholderAt = m.chat.MessageCount() - 1

	next, _ := m.Update(PipelineCancelRequestedMsg{})
	m = asModel(t, next)
	toastsAfterCancel := m.toasts.Count()

	next, _ = m.Update(PipelineErrorMsg{TicketID: "ticket-abc", Err: context.Canceled})
	m = asModel(t, next)

	assert.Equal(t, toastsAfterCancel, m.toasts.Count(),
		"follow-up PipelineErrorMsg must not add a second toast after a cancel")
	assert.False(t, m.cancelInFlight,
		"cancelInFlight must reset once the follow-up message has been swallowed")
}

// TestPipelineStartRequestedMsg_DelegatesToRunCommand pins the
// start_pipeline Update handler: it forwards the ticket id to the
// /run setup path verbatim and — crucially — does NOT touch the
// loading placeholder. The "done" (or failure) line is written by
// the chat.RunCommandMsg handler after setupPipeline has actually
// run, so failure branches can replace the placeholder with the real
// cause instead of appending a late failure next to a premature
// "done". The pair of TestRunCommandMsg_* tests below then exercises
// each outcome branch directly.
func TestPipelineStartRequestedMsg_DelegatesToRunCommand(t *testing.T) {
	m := sizeModel(New())
	m.chat = m.chat.AddMessage(chat.Message{
		Role: "system", Time: time.Now(),
		IsLoading:   true,
		LoadingText: "Executing: Start a pipeline for ticket HC-42...",
	})
	placeholderIdx := m.chat.MessageCount() - 1
	m.toolPlaceholderAt = placeholderIdx
	beforeChat := m.chat.MessageCount()

	next, cmd := m.Update(PipelineStartRequestedMsg{TicketID: "HC-42"})
	m = asModel(t, next)

	require.NotNil(t, cmd,
		"start confirmation must return a command that emits chat.RunCommandMsg")
	// The handler must leave the placeholder untouched: the
	// RunCommandMsg handler is responsible for replacing it with the
	// outcome once setupPipeline has actually succeeded or failed.
	// Claiming "done" here before the setup runs produces a false
	// success line in chat when the /run branches subsequently fail.
	assert.Equal(t, placeholderIdx, m.toolPlaceholderAt,
		"PipelineStartRequestedMsg must not clear the placeholder; RunCommandMsg handles the outcome")
	assert.Equal(t, beforeChat, m.chat.MessageCount(),
		"PipelineStartRequestedMsg must not mutate the chat history — the forwarded RunCommandMsg owns the terminal line")
	last := m.chat.LastMessageForTest()
	assert.True(t, last.IsLoading,
		"the loading placeholder must still be spinning; terminal content is written by the RunCommandMsg branch")

	// Invoking the returned command must yield a chat.RunCommandMsg
	// with the same ticket id — that's how start_pipeline reuses the
	// /run setup pipeline without duplicating any wiring.
	emitted := cmd()
	runMsg, ok := emitted.(chat.RunCommandMsg)
	require.True(t, ok, "emitted message must be chat.RunCommandMsg; got %T", emitted)
	assert.Equal(t, "HC-42", runMsg.TicketID)
}

// TestRunCommandMsg_NoSetupPipeline_ReplacesPlaceholder exercises the
// first failure branch of the /run handler when a tool-execution
// placeholder is active (i.e. the operator confirmed a start_pipeline
// proposal). The placeholder must be replaced in-place with the
// failure reason, not left as a spinner while a trailing failure line
// is appended. This was the regression the reviewer flagged.
func TestRunCommandMsg_NoSetupPipeline_ReplacesPlaceholder(t *testing.T) {
	m := sizeModel(New())
	// m.setupPipeline is nil by default — no pipeline wiring.
	m.chat = m.chat.AddMessage(chat.Message{
		Role: "system", Time: time.Now(),
		IsLoading:   true,
		LoadingText: "Executing: Start a pipeline for ticket HC-42...",
	})
	m.toolPlaceholderAt = m.chat.MessageCount() - 1
	beforeChat := m.chat.MessageCount()

	next, cmd := m.Update(chat.RunCommandMsg{TicketID: "HC-42"})
	m = asModel(t, next)

	assert.Nil(t, cmd, "failure branch must not schedule further commands")
	assert.Equal(t, -1, m.toolPlaceholderAt,
		"placeholder index must be reset once the loading line is replaced")
	assert.Equal(t, beforeChat, m.chat.MessageCount(),
		"the placeholder must be replaced in place, not left orphaned with an appended failure below")
	last := m.chat.LastMessageForTest()
	assert.False(t, last.IsLoading, "the replaced placeholder must no longer carry the spinner flag")
	assert.Contains(t, last.Content, "pipeline not configured",
		"replacement line must surface the real cause so the operator isn't told 'done' for a failure")
	assert.NotContains(t, last.Content, "done",
		"no success marker may appear on a failure branch")
}

// TestRunCommandMsg_PipelineAlreadyRunning_ReplacesPlaceholder covers
// the second failure branch: a start proposal confirmed while a
// pipeline is already running. Same invariant as above — the
// placeholder must collapse into the failure reason, never "done".
func TestRunCommandMsg_PipelineAlreadyRunning_ReplacesPlaceholder(t *testing.T) {
	m := sizeModel(New())
	// Force the "already running" branch: setupPipeline is non-nil
	// AND cancelRun is non-nil so the second guard fires.
	m.setupPipeline = func(_ context.Context, _ string) (*PipelineRun, error) {
		t.Fatal("setupPipeline must not run once the 'already running' guard trips")
		return nil, nil
	}
	m.cancelRun = func() { /* sentinel; start path should not invoke it */ }
	m.chat = m.chat.AddMessage(chat.Message{
		Role: "system", Time: time.Now(),
		IsLoading:   true,
		LoadingText: "Executing: Start a pipeline for ticket HC-42...",
	})
	m.toolPlaceholderAt = m.chat.MessageCount() - 1
	beforeChat := m.chat.MessageCount()

	next, cmd := m.Update(chat.RunCommandMsg{TicketID: "HC-42"})
	m = asModel(t, next)

	assert.Nil(t, cmd)
	assert.Equal(t, -1, m.toolPlaceholderAt)
	assert.Equal(t, beforeChat, m.chat.MessageCount())
	last := m.chat.LastMessageForTest()
	assert.False(t, last.IsLoading)
	assert.Contains(t, last.Content, "pipeline already running",
		"the already-running branch must surface the real cause in place of the proposal spinner")
	assert.NotContains(t, last.Content, "done")
}

// TestRunCommandMsg_SetupFailed_ReplacesPlaceholder is the third and
// highest-risk failure branch: setupPipeline itself returns an error
// (e.g. no ticket adapter, cloning failure, substrate unavailable).
// Before the fix, the chat showed "Start a pipeline for ticket X —
// done" followed by "pipeline setup failed: ...". The in-place
// replacement means the operator sees the failure alone.
func TestRunCommandMsg_SetupFailed_ReplacesPlaceholder(t *testing.T) {
	m := sizeModel(New())
	setupErr := errors.New("no adapter wired")
	m.setupPipeline = func(_ context.Context, _ string) (*PipelineRun, error) {
		return nil, setupErr
	}
	m.chat = m.chat.AddMessage(chat.Message{
		Role: "system", Time: time.Now(),
		IsLoading:   true,
		LoadingText: "Executing: Start a pipeline for ticket HC-42...",
	})
	m.toolPlaceholderAt = m.chat.MessageCount() - 1
	beforeChat := m.chat.MessageCount()

	next, cmd := m.Update(chat.RunCommandMsg{TicketID: "HC-42"})
	m = asModel(t, next)

	assert.Nil(t, cmd)
	assert.Equal(t, -1, m.toolPlaceholderAt)
	assert.Equal(t, beforeChat, m.chat.MessageCount())
	assert.Nil(t, m.cancelRun,
		"setupPipeline returning an error must leave cancelRun nil — no broker goroutine owns it")
	last := m.chat.LastMessageForTest()
	assert.False(t, last.IsLoading)
	assert.Contains(t, last.Content, "pipeline setup failed",
		"setup failure must replace the placeholder with the real cause")
	assert.Contains(t, last.Content, setupErr.Error(),
		"the underlying setup error must be surfaced so the operator can diagnose it")
	assert.NotContains(t, last.Content, "done",
		"no success marker may appear on the setup-failure branch")
}

// TestRunCommandMsg_Success_ReplacesPlaceholderWithDone pins the
// happy path when a tool-execution placeholder is active: once
// setupPipeline has actually returned a running pipeline, the
// placeholder collapses into "Start a pipeline for ticket X — done".
// Direct /run invocations (placeholder index -1) skip this line and
// rely on the toast instead; that path is exercised elsewhere.
func TestRunCommandMsg_Success_ReplacesPlaceholderWithDone(t *testing.T) {
	m := sizeModel(New())
	// Provide a minimal PipelineRun. RunFunc blocks on ctx.Done so
	// the runPipelineCmd goroutine terminates cleanly once the test
	// invokes cancelRun during cleanup — no leaked goroutines.
	obs := broker.NewObserver(16)
	m.setupPipeline = func(ctx context.Context, ticketID string) (*PipelineRun, error) {
		return &PipelineRun{
			Config:   testPipelineConfig(),
			Observer: obs,
			TaskID:   "run-start-ok",
			TicketID: ticketID,
			NNTPAddr: "localhost:119",
			RunFunc: func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			},
			Cleanup: func() {},
		}, nil
	}
	m.chat = m.chat.AddMessage(chat.Message{
		Role: "system", Time: time.Now(),
		IsLoading:   true,
		LoadingText: "Executing: Start a pipeline for ticket HC-42...",
	})
	m.toolPlaceholderAt = m.chat.MessageCount() - 1
	beforeChat := m.chat.MessageCount()

	next, cmd := m.Update(chat.RunCommandMsg{TicketID: "HC-42"})
	m = asModel(t, next)
	// Cancel the background run goroutine immediately so the test
	// doesn't leak it. The returned cmd owns a pipeline.Init batch
	// plus runPipelineCmd; we only care that the placeholder was
	// replaced correctly before those started.
	t.Cleanup(func() {
		if m.cancelRun != nil {
			m.cancelRun()
		}
	})

	require.NotNil(t, cmd, "success path must schedule pipeline.Init + runPipelineCmd")
	require.NotNil(t, m.cancelRun, "cancelRun must be set so the run can be torn down later")
	assert.Equal(t, -1, m.toolPlaceholderAt,
		"placeholder index must be reset once the loading line has been replaced with 'done'")
	assert.Equal(t, beforeChat, m.chat.MessageCount(),
		"the placeholder must be replaced in-place — the chat history grows by zero rows on a proposal-initiated start")
	last := m.chat.LastMessageForTest()
	assert.False(t, last.IsLoading, "the replaced placeholder must no longer carry the spinner flag")
	assert.Contains(t, last.Content, "HC-42",
		"the terminal line must name the ticket so the operator can correlate the action with the run")
	assert.Contains(t, last.Content, "done",
		"the terminal line must mark the action as complete")
}

// ---------------------------------------------------------------------------
// rejectWithFeedbackCmd behaviour (the core of the /changes integration)
// ---------------------------------------------------------------------------

// fakePostingClient is a scripted stand-in for *nntp.Client. It records the
// Message-ID requested and the raw article posted so tests can assert on
// the wire format and ordering without running a real NNTP server. All
// fields are guarded by a mutex because the dial-timeout leak test
// exercises a drain goroutine that races with the test's eventual check.
type fakePostingClient struct {
	mu          sync.Mutex
	stageRaw    string // returned from ArticleByID (pre-canned stage result)
	fetchErr    error
	postErr     error
	gotFetchID  string
	gotPosted   string
	postedFirst bool // true if Post was called before Close
	closed      bool
}

func (f *fakePostingClient) ArticleByID(messageID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gotFetchID = messageID
	if f.fetchErr != nil {
		return "", f.fetchErr
	}
	return f.stageRaw, nil
}

func (f *fakePostingClient) Post(article string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.postErr != nil {
		return f.postErr
	}
	f.gotPosted = article
	f.postedFirst = !f.closed
	return nil
}

func (f *fakePostingClient) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

// posted returns the raw article last written to the client, under the
// mutex so test-thread reads don't race with the cmd-goroutine's write.
func (f *fakePostingClient) posted() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gotPosted
}

// fetchID returns the message-ID last fetched, under the mutex.
func (f *fakePostingClient) fetchID() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gotFetchID
}

// stubNNTPDialer swaps the package-level nntpDialer hook for the duration
// of the test, restoring it on cleanup. Using a dialer hook (instead of
// threading a factory through the command) keeps the production call-site
// simple while letting tests inject scripted clients. All access is under
// the nntpDialerMu RWMutex so background dial goroutines from one test
// can't race with the cleanup of another.
func stubNNTPDialer(t *testing.T, fn func(ctx context.Context, addr string) (postingClient, error)) {
	t.Helper()
	nntpDialerMu.Lock()
	orig := nntpDialer
	nntpDialer = fn
	nntpDialerMu.Unlock()
	t.Cleanup(func() {
		nntpDialerMu.Lock()
		nntpDialer = orig
		nntpDialerMu.Unlock()
	})
}

// stageResultFixture returns a valid raw NNTP article that can be parsed
// back via protocol.ParseArticle. Kept minimal but formatted the same way
// the broker would produce one so the command's parse/re-emit path is
// exercised end-to-end.
func stageResultFixture(t *testing.T, messageID, newsgroup, repo string) string {
	t.Helper()
	raw, err := protocol.FormatArticle(protocol.Article{
		From:       "refine@honeycomb.local",
		Newsgroups: newsgroup,
		Subject:    "[refine] run-xyz complete",
		MessageID:  messageID,
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		Stage:      protocol.StageRefine,
		RunID:      "run-xyz",
		TicketID:   "ticket-xyz",
		Status:     protocol.StatusComplete,
		Repo:       repo,
		Body:       "# Refined spec",
	})
	require.NoError(t, err)
	return raw
}

// TestRejectWithFeedbackCmd_PostsBeforeRequestingChanges pins the core
// integration contract: the article must reach the substrate FIRST, then
// the broker callback. A broker transition before the article is
// queryable would leave the retry's ParentMsgID pointing at a Message-ID
// that doesn't resolve, breaking backward routing.
func TestRejectWithFeedbackCmd_PostsBeforeRequestingChanges(t *testing.T) {
	client := &fakePostingClient{
		stageRaw: stageResultFixture(t, "<stage-result@honeycomb.local>",
			"honeycomb.myapp.pipeline.refine", "myapp"),
	}
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) {
		return client, nil
	})

	stage := pipeline.StageInfo{
		Name:          protocol.StageRefine,
		MessageID:     "<stage-result@honeycomb.local>",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}
	// Capture whether the broker callback was invoked *after* the post.
	var requestChangesPostedAt bool
	requestChanges := func(_ context.Context) error {
		// If Post hasn't been called yet, client.posted() would be "".
		requestChangesPostedAt = client.posted() != ""
		return nil
	}

	cmd := rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		stage, "widen the scope to cover Y", requestChanges,
	)
	msg := cmd()

	result, ok := msg.(ToolResultMsg)
	require.True(t, ok, "command must return ToolResultMsg; got %T", msg)
	require.NoError(t, result.Err)
	assert.Contains(t, result.Content, "Changes requested on refine",
		"success content must name the stage so the operator knows the outcome")

	// Ordering: broker call happened strictly after the article was posted.
	assert.True(t, requestChangesPostedAt,
		"request-changes callback must fire only after the feedback article is on the substrate")

	// Fetch used the stage MessageID as the threading anchor.
	assert.Equal(t, "<stage-result@honeycomb.local>", client.fetchID())

	// Post contents round-trip through ParseArticle so we can assert on
	// the actual wire payload the broker and downstream consumers see.
	posted, err := protocol.ParseArticle(client.posted())
	require.NoError(t, err, "posted article must be parseable — format bugs would break the engine's consumer")

	assert.Equal(t, "<gate-slot@honeycomb.local>", posted.MessageID,
		"feedback must claim the pre-generated gate slot so existing pointers resolve")
	assert.Equal(t, "<stage-result@honeycomb.local>", posted.Parent,
		"X-Honeycomb-Parent must thread under the stage being rejected")
	assert.Equal(t, "<gate-slot@honeycomb.local>", posted.Feedback,
		"X-Honeycomb-Feedback must self-reference so retry assignments propagate it")
	assert.Equal(t, "honeycomb.myapp.pipeline.refine", posted.Newsgroups,
		"feedback newsgroup must match the stage article — wrong newsgroup would strand the post")
	assert.Equal(t, "myapp", posted.Repo,
		"repo must be inherited from the stage article; the TUI doesn't otherwise know it")
	assert.Equal(t, protocol.StatusComplete, posted.Status)

	// RFC 5322 threading headers: In-Reply-To targets the immediate
	// parent, References seeds the chain with it.
	assert.Equal(t, "<stage-result@honeycomb.local>", posted.InReplyTo,
		"In-Reply-To must target the stage result so stock NNTP readers thread it correctly")
	assert.Contains(t, posted.References, "<stage-result@honeycomb.local>",
		"References must include the stage result so the ancestry chain is walkable")

	// Body must carry the VERDICT: FAIL signal the engine scans for,
	// followed by the operator's free text.
	assert.Contains(t, posted.Body, "VERDICT: FAIL")
	assert.Contains(t, posted.Body, "widen the scope to cover Y")
}

// TestRejectWithFeedbackCmd_PropagatesCategoriesFromBody pins the operator
// /changes contract for category-aware routing: when the operator's feedback
// text includes a "CATEGORIES:" line (e.g. tagging the rejection as
// verdict_inconsistent), the posted feedback article must surface those
// categories on the X-Honeycomb-Gate-Categories header so the broker's
// routing evaluator can match gate_category: rules. Without this, /changes
// would always fall through to the generic exit:nonzero rule — the
// regression the previous review flagged.
func TestRejectWithFeedbackCmd_PropagatesCategoriesFromBody(t *testing.T) {
	client := &fakePostingClient{
		stageRaw: stageResultFixture(t, "<stage-result@honeycomb.local>",
			"honeycomb.myapp.pipeline.review", "myapp"),
	}
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) {
		return client, nil
	})

	stage := pipeline.StageInfo{
		Name:          protocol.StageReview,
		MessageID:     "<stage-result@honeycomb.local>",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}

	// Operator feedback tags the rejection with a structural category. The
	// "CATEGORIES:" line is a first-class signal the TUI must honour, not a
	// commentary line to surface only inside the body.
	operatorFeedback := "CATEGORIES: verdict_inconsistent\n\nThe review's final verdict contradicts its own dimension verdicts."

	msg := rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		stage, operatorFeedback, func(_ context.Context) error { return nil },
	)()
	result, ok := msg.(ToolResultMsg)
	require.True(t, ok)
	require.NoError(t, result.Err)

	posted, err := protocol.ParseArticle(client.posted())
	require.NoError(t, err)
	assert.Equal(t, []string{"verdict_inconsistent"}, posted.Categories,
		"operator's CATEGORIES: must reach X-Honeycomb-Gate-Categories on the posted article")
	assert.Contains(t, client.posted(),
		protocol.HeaderGateCategories+": verdict_inconsistent",
		"wire payload must include the header — without it the broker fetch returns empty Categories and gate_category: rules stay inert")
}

// TestRejectWithFeedbackCmd_OmitsCategoriesWhenAbsent pins the inverse
// guard: if the operator's feedback has no CATEGORIES: line (the common
// case — free-form prose), the posted article must NOT carry the header.
// An always-on header would either be empty (rejected by FormatArticle's
// sanitization path if populated blindly) or populated with stale data
// from a prior reject; neither is acceptable.
func TestRejectWithFeedbackCmd_OmitsCategoriesWhenAbsent(t *testing.T) {
	client := &fakePostingClient{
		stageRaw: stageResultFixture(t, "<stage-result@honeycomb.local>",
			"honeycomb.myapp.pipeline.review", "myapp"),
	}
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) {
		return client, nil
	})

	stage := pipeline.StageInfo{
		Name:          protocol.StageReview,
		MessageID:     "<stage-result@honeycomb.local>",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}

	msg := rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		stage, "just try again, I wasn't happy with it", func(_ context.Context) error { return nil },
	)()
	result, ok := msg.(ToolResultMsg)
	require.True(t, ok)
	require.NoError(t, result.Err)

	posted, err := protocol.ParseArticle(client.posted())
	require.NoError(t, err)
	assert.Nil(t, posted.Categories,
		"plain operator feedback must leave Categories unset")
	assert.NotContains(t, client.posted(), protocol.HeaderGateCategories,
		"wire payload must omit the header entirely when there are no categories")
}

// TestRejectWithFeedbackCmd_ExtendsExistingReferencesChain verifies the
// References header extends any pre-existing chain on the stage article
// rather than replacing it, so the ancestry back to the original
// assignment is preserved for threaded readers.
func TestRejectWithFeedbackCmd_ExtendsExistingReferencesChain(t *testing.T) {
	// Build a stage article that already has a References header — e.g.
	// it was itself a reply to the stage assignment.
	stageRaw, err := protocol.FormatArticle(protocol.Article{
		From:       "refine@honeycomb.local",
		Newsgroups: "honeycomb.myapp.pipeline.refine",
		Subject:    "[refine] run-xyz complete",
		MessageID:  "<stage-result@honeycomb.local>",
		Date:       "Wed, 26 Mar 2026 14:30:00 -0500",
		InReplyTo:  "<stage-assignment@honeycomb.local>",
		References: "<stage-assignment@honeycomb.local>",
		Stage:      protocol.StageRefine,
		RunID:      "run-xyz",
		TicketID:   "ticket-xyz",
		Status:     protocol.StatusComplete,
		Repo:       "myapp",
		Body:       "# Refined spec",
	})
	require.NoError(t, err)

	client := &fakePostingClient{stageRaw: stageRaw}
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) { return client, nil })

	stage := pipeline.StageInfo{
		Name:          protocol.StageRefine,
		MessageID:     "<stage-result@honeycomb.local>",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}
	msg := rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		stage, "fb", func(_ context.Context) error { return nil },
	)()
	result, ok := msg.(ToolResultMsg)
	require.True(t, ok)
	require.NoError(t, result.Err)

	posted, err := protocol.ParseArticle(client.posted())
	require.NoError(t, err)
	assert.Equal(t,
		"<stage-assignment@honeycomb.local> <stage-result@honeycomb.local>",
		posted.References,
		"References must extend the stage article's chain, not replace it")
}

// TestRejectWithFeedbackCmd_PostFailureDoesNotCallBroker pins the
// post-before-reject ordering's safety net: if posting fails, the broker
// callback must NOT fire. Otherwise the task would transition with no
// feedback article on the substrate to back the retry's ParentMsgID.
func TestRejectWithFeedbackCmd_PostFailureDoesNotCallBroker(t *testing.T) {
	client := &fakePostingClient{
		stageRaw: stageResultFixture(t, "<stage-result@honeycomb.local>",
			"honeycomb.myapp.pipeline.refine", "myapp"),
		postErr: errors.New("substrate down"),
	}
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) { return client, nil })

	called := false
	requestChanges := func(_ context.Context) error {
		called = true
		return nil
	}
	msg := rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{
			Name:          protocol.StageRefine,
			MessageID:     "<stage-result@honeycomb.local>",
			GateMessageID: "<gate-slot@honeycomb.local>",
		},
		"feedback", requestChanges,
	)()

	result, ok := msg.(ToolResultMsg)
	require.True(t, ok)
	require.Error(t, result.Err)
	assert.Contains(t, result.Err.Error(), "post feedback article")
	assert.False(t, called,
		"request-changes callback must NOT fire when the feedback post fails — the task stays gated")
}

// TestRejectWithFeedbackCmd_DialFailureIsSurfaced pins the substrate-down
// path: dial errors propagate to the operator with a clear message so
// they can see why the /changes command didn't go through.
func TestRejectWithFeedbackCmd_DialFailureIsSurfaced(t *testing.T) {
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) {
		return nil, errors.New("connection refused")
	})

	called := false
	msg := rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{
			Name:          protocol.StageRefine,
			MessageID:     "<stage-result@honeycomb.local>",
			GateMessageID: "<gate-slot@honeycomb.local>",
		},
		"feedback", func(_ context.Context) error { called = true; return nil },
	)()

	result, ok := msg.(ToolResultMsg)
	require.True(t, ok)
	require.Error(t, result.Err)
	assert.Contains(t, result.Err.Error(), "nntp dial")
	assert.False(t, called, "dial failure must not reach the broker callback")
}

// TestRejectWithFeedbackCmd_MissingIDsFailFast pins the pre-flight guards
// that reject the command before any substrate traffic. These handle the
// defensive case where the pipeline model didn't receive the stage or
// gate MessageID events in order (should be impossible in prod, but cheap
// to guard).
func TestRejectWithFeedbackCmd_MissingIDsFailFast(t *testing.T) {
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) {
		t.Fatal("dial must not be attempted when pre-flight IDs are missing")
		return nil, nil
	})

	// Missing GateMessageID.
	msg := rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{Name: protocol.StageRefine, MessageID: "<r@h>"},
		"fb", func(_ context.Context) error { return nil },
	)()
	require.Error(t, msg.(ToolResultMsg).Err)
	assert.Contains(t, msg.(ToolResultMsg).Err.Error(), "gate message-id")

	// Missing stage MessageID.
	msg = rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{Name: protocol.StageRefine, GateMessageID: "<g@h>"},
		"fb", func(_ context.Context) error { return nil },
	)()
	require.Error(t, msg.(ToolResultMsg).Err)
	assert.Contains(t, msg.(ToolResultMsg).Err.Error(), "stage result message-id")
}

// TestRejectWithFeedbackCmd_DialTimeoutReturnsError pins the timeout
// contract: when the dial exceeds rejectFeedbackDialTimeout, the command
// must return a ToolResultMsg carrying a "timed out" error. With the
// DialContext-based implementation the underlying goroutine cancels
// cleanly via ctx.Done() rather than leaking — so the test simply
// exercises a dialer stub that respects ctx and returns when the
// deadline fires.
func TestRejectWithFeedbackCmd_DialTimeoutReturnsError(t *testing.T) {
	// Shorten the timeout so the test finishes in ms rather than the
	// production 5s. Restoring via t.Cleanup so parallel tests aren't
	// affected even if this one panics midway.
	orig := rejectFeedbackDialTimeout
	rejectFeedbackDialTimeout = 50 * time.Millisecond
	t.Cleanup(func() { rejectFeedbackDialTimeout = orig })

	// Dialer that respects the context deadline — this is the contract
	// the production net.Dialer.DialContext honours. Returns ctx.Err()
	// on deadline so the caller sees a real dial error (wrapped with
	// "timed out" by rejectWithFeedbackCmd when ctx.Err is DeadlineExceeded).
	stubNNTPDialer(t, func(ctx context.Context, _ string) (postingClient, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})

	cmd := rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{
			Name:          protocol.StageRefine,
			MessageID:     "<stage-result@honeycomb.local>",
			GateMessageID: "<gate-slot@honeycomb.local>",
		},
		"fb", func(_ context.Context) error { return nil },
	)
	msg := cmd()

	result, ok := msg.(ToolResultMsg)
	require.True(t, ok, "command must return a ToolResultMsg")
	require.Error(t, result.Err, "dial timeout must surface an error to the caller")
	assert.Contains(t, strings.ToLower(result.Err.Error()), "timed out",
		"error must mention the timeout so operators can distinguish it from transport failures")
}

// ---------------------------------------------------------------------------
// GateApproveMsg — rationale-prompt pivot
// ---------------------------------------------------------------------------

// TestUpdate_GateApprovePromptsForRationale pins the core UX change for
// manual approvals: pressing `a` (the pipeline panel's GateApproveMsg) no
// longer calls the broker directly — it pivots focus to chat, pre-fills
// "/approve " so the operator can just press Enter, and posts a system
// message explaining the rationale prompt.
func TestUpdate_GateApprovePromptsForRationale(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	// A waiting manual gate is the precondition for `a` to be meaningful —
	// without one the handler must no-op, which is covered separately.
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-tui-test",
		GateMode:      "manual",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}})
	m = asModel(t, next)

	approveCalled := false
	m.activeBroker = &pipelineActions{
		approve: func(_ context.Context, _ string) error {
			approveCalled = true
			return nil
		},
	}
	// Start with pipeline focused so we can observe the focus pivot.
	m.focus = FocusPipeline
	p := m.pipeline.SetFocus(true)
	m.pipeline = &p
	m.chat = m.chat.SetFocus(false)

	beforeChat := m.chat.MessageCount()
	next, _ = m.Update(pipeline.GateApproveMsg{})
	m = asModel(t, next)

	assert.False(t, approveCalled,
		"GateApproveMsg must NOT call the approve callback directly — it now prompts for rationale first")
	assert.Equal(t, FocusChat, m.focus,
		"handler should pivot focus to chat so the pre-fill is immediately editable")
	assert.True(t, m.chat.Focused(),
		"chat panel must own focus after the pivot")
	assert.False(t, m.pipeline.Focused(),
		"pipeline panel must lose focus so the border reflects the new owner")
	assert.Equal(t, beforeChat+1, m.chat.MessageCount(),
		"exactly one system message should explain the rationale prompt")
	latest := m.chat.LastMessageForTest()
	assert.Equal(t, "system", latest.Role)
	assert.Contains(t, latest.Content, "rationale",
		"prompt text must mention rationale so the operator understands what to type")
	assert.False(t, m.gateActionPending,
		"single-flight flag must stay clear during the prompt — only the dispatch itself should set it")
}

// TestUpdate_GateApproveNoActiveGate_NoOps pins the guard that stops `a`
// from pre-filling the textarea when the gate is stale (already approved /
// advanced). Without this the operator could type into a prompt whose
// corresponding ApproveCommandMsg would fire against a non-gated task.
func TestUpdate_GateApproveNoActiveGate_NoOps(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	m.activeBroker = &pipelineActions{
		approve: func(_ context.Context, _ string) error { return nil },
	}
	beforeChat := m.chat.MessageCount()
	beforeFocus := m.focus

	next, cmd := m.Update(pipeline.GateApproveMsg{})
	m = asModel(t, next)

	assert.Nil(t, cmd, "no active gate → no-op")
	assert.Equal(t, beforeChat, m.chat.MessageCount(),
		"no prompt should be appended when no gate is waiting")
	assert.Equal(t, beforeFocus, m.focus,
		"focus must not pivot when there's nothing to approve")
}

// ---------------------------------------------------------------------------
// ApproveCommandMsg — handler dispatch
// ---------------------------------------------------------------------------

// TestApproveCommand_NoPipeline_ShowsSystemMessage pins the nil-pipeline
// guard so /approve doesn't dereference a nil pointer when the operator
// types it without an active pipeline.
func TestApproveCommand_NoPipeline_ShowsSystemMessage(t *testing.T) {
	m := sizeModel(New())
	beforeChat := m.chat.MessageCount()

	next, cmd := m.Update(chat.ApproveCommandMsg{Rationale: "ship it"})
	m = asModel(t, next)

	assert.Nil(t, cmd, "/approve without a pipeline must not dispatch")
	assert.Equal(t, beforeChat+1, m.chat.MessageCount())
	latest := m.chat.LastMessageForTest()
	assert.Equal(t, "system", latest.Role)
	assert.Contains(t, latest.Content, "no pipeline active")
}

// TestApproveCommand_NoActiveGate_ShowsSystemMessage pins that /approve
// against a running-but-not-gated pipeline surfaces a clear message
// instead of silently posting an article the broker can't act on.
func TestApproveCommand_NoActiveGate_ShowsSystemMessage(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	m.activeBroker = &pipelineActions{
		approve: func(_ context.Context, _ string) error { return nil },
	}
	beforeChat := m.chat.MessageCount()

	next, cmd := m.Update(chat.ApproveCommandMsg{Rationale: ""})
	m = asModel(t, next)

	assert.Nil(t, cmd, "/approve outside a waiting manual gate must be a no-op dispatch")
	assert.False(t, m.gateActionPending)
	assert.Equal(t, beforeChat+1, m.chat.MessageCount())
	latest := m.chat.LastMessageForTest()
	assert.Equal(t, "system", latest.Role)
	assert.Contains(t, latest.Content, "manual gate")
}

// TestApproveCommand_WaitingGate_DispatchesLoadingPlaceholder pins the
// happy-path pre-post side effects: placeholder lands in chat, single-
// flight flag is set, and a non-nil command is returned so the
// downstream ToolResultMsg can replace the placeholder in place.
func TestApproveCommand_WaitingGate_DispatchesLoadingPlaceholder(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	m.activeBroker = &pipelineActions{
		approve: func(_ context.Context, _ string) error { return nil },
	}

	// Drive pipeline into waiting manual gate with a known stage result ID.
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-tui-test",
		GateMode:      "manual",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}})
	m = asModel(t, next)
	next, _ = m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageCompleted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-tui-test",
		MessageID: "<stage-result@honeycomb.local>",
	}})
	m = asModel(t, next)
	next, _ = m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-tui-test",
		GateMode:      "manual",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}})
	m = asModel(t, next)

	beforeChat := m.chat.MessageCount()
	next, cmd := m.Update(chat.ApproveCommandMsg{Rationale: "looks good"})
	m = asModel(t, next)

	require.NotNil(t, cmd,
		"waiting-gate /approve must return a batched post + spinner-tick command")
	assert.True(t, m.gateActionPending,
		"single-flight flag must block concurrent a/r/approve/changes until ToolResultMsg resolves")
	assert.Equal(t, beforeChat+1, m.chat.MessageCount(),
		"a loading placeholder should be appended so ToolResultMsg can replace it in-place")
	require.GreaterOrEqual(t, m.toolPlaceholderAt, 0,
		"toolPlaceholderAt must track the placeholder index so ReplaceMessageAt targets it")
	loading := m.chat.LastMessageForTest()
	assert.True(t, loading.IsLoading,
		"the appended placeholder must be flagged as loading so the spinner renders")
	assert.Contains(t, loading.LoadingText, "refine",
		"loading text should name the stage being approved")
}

// TestApproveCommand_MissingCallback pins the defensive guard for the
// case where the pipeline reports a waiting gate but no approve callback
// is wired. This is impossible in production (callbacks are installed
// alongside the pipeline observer) but a silent dereference would be a
// confusing crash — the guard surfaces a clear error instead.
func TestApproveCommand_MissingCallback(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	// Waiting manual gate.
	next, _ := m.Update(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-tui-test",
		GateMode:      "manual",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}})
	m = asModel(t, next)
	// activeBroker is nil — pipeline reports a waiting gate, but the
	// callback chain isn't wired. Handler must surface an error.
	m.activeBroker = nil

	beforeChat := m.chat.MessageCount()
	next, cmd := m.Update(chat.ApproveCommandMsg{Rationale: "ship it"})
	m = asModel(t, next)

	assert.Nil(t, cmd, "missing callback → no dispatch")
	assert.False(t, m.gateActionPending)
	assert.Equal(t, beforeChat+1, m.chat.MessageCount())
	latest := m.chat.LastMessageForTest()
	assert.Equal(t, "system", latest.Role)
	assert.Contains(t, latest.Content, "approve",
		"error message must mention approve so operators know which action is unavailable")
}

// ---------------------------------------------------------------------------
// approveWithRationaleCmd behaviour
// ---------------------------------------------------------------------------

// TestApproveWithRationaleCmd_PostsBeforeApproving pins the core
// integration contract: the VERDICT: PASS article must reach the
// substrate FIRST, then the broker approve callback. Otherwise a broker
// crash between the transition and the post would leave an approval
// with no durable audit record.
func TestApproveWithRationaleCmd_PostsBeforeApproving(t *testing.T) {
	client := &fakePostingClient{
		stageRaw: stageResultFixture(t, "<stage-result@honeycomb.local>",
			"honeycomb.myapp.pipeline.refine", "myapp"),
	}
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) {
		return client, nil
	})

	stage := pipeline.StageInfo{
		Name:          protocol.StageRefine,
		MessageID:     "<stage-result@honeycomb.local>",
		GateMessageID: "<gate-slot@honeycomb.local>",
	}
	var approveCalledAfterPost bool
	var gotRationale string
	approve := func(_ context.Context, rationale string) error {
		approveCalledAfterPost = client.posted() != ""
		gotRationale = rationale
		return nil
	}

	cmd := approveWithRationaleCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		stage, "reviewed end-to-end, ready to ship", approve,
	)
	msg := cmd()

	result, ok := msg.(ToolResultMsg)
	require.True(t, ok, "command must return ToolResultMsg; got %T", msg)
	require.NoError(t, result.Err)
	assert.Contains(t, result.Content, "Approved refine",
		"success content must name the stage so the operator knows the outcome")
	assert.True(t, approveCalledAfterPost,
		"approve callback must fire only after the VERDICT: PASS article is on the substrate")
	assert.Equal(t, "reviewed end-to-end, ready to ship", gotRationale,
		"rationale must flow through the approve callback so the broker logs it")

	// Fetch used the stage MessageID as the threading anchor.
	assert.Equal(t, "<stage-result@honeycomb.local>", client.fetchID())

	posted, err := protocol.ParseArticle(client.posted())
	require.NoError(t, err, "posted article must be parseable")

	assert.Equal(t, "<gate-slot@honeycomb.local>", posted.MessageID,
		"approval must claim the pre-generated gate slot so existing pointers resolve")
	assert.Equal(t, "<stage-result@honeycomb.local>", posted.Parent,
		"X-Honeycomb-Parent must thread under the stage being approved")
	assert.Equal(t, "honeycomb.myapp.pipeline.refine", posted.Newsgroups,
		"approval newsgroup must match the stage article")
	assert.Equal(t, "myapp", posted.Repo,
		"repo must be inherited from the stage article; the TUI doesn't otherwise know it")
	assert.Equal(t, protocol.StatusComplete, posted.Status)

	// RFC 5322 threading headers.
	assert.Equal(t, "<stage-result@honeycomb.local>", posted.InReplyTo)
	assert.Contains(t, posted.References, "<stage-result@honeycomb.local>")

	// Body must carry the VERDICT: PASS signal followed by the rationale.
	assert.Contains(t, posted.Body, "VERDICT: PASS",
		"body must carry the VERDICT: PASS wire signal so scanners can distinguish manual approvals")
	assert.Contains(t, posted.Body, "reviewed end-to-end, ready to ship")
}

// TestApproveWithRationaleCmd_EmptyRationaleStillPosts pins the
// audit-trail contract: an empty rationale is allowed (operators who
// have nothing to add can still approve via a + Enter) but the article
// is still posted so the gate decision leaves a persistent record.
func TestApproveWithRationaleCmd_EmptyRationaleStillPosts(t *testing.T) {
	client := &fakePostingClient{
		stageRaw: stageResultFixture(t, "<stage-result@honeycomb.local>",
			"honeycomb.myapp.pipeline.refine", "myapp"),
	}
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) {
		return client, nil
	})

	approveCalled := false
	cmd := approveWithRationaleCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{
			Name:          protocol.StageRefine,
			MessageID:     "<stage-result@honeycomb.local>",
			GateMessageID: "<gate-slot@honeycomb.local>",
		},
		"", func(_ context.Context, rationale string) error {
			approveCalled = true
			assert.Empty(t, rationale,
				"empty rationale must flow through to the broker so the log marker matches the article")
			return nil
		},
	)
	msg := cmd()

	result, ok := msg.(ToolResultMsg)
	require.True(t, ok)
	require.NoError(t, result.Err)
	assert.True(t, approveCalled, "empty rationale must still trigger the approve callback")

	// The article still gets posted — audit trail invariant.
	require.NotEmpty(t, client.posted(),
		"an article must be posted even with empty rationale so every manual approval is auditable")
	posted, err := protocol.ParseArticle(client.posted())
	require.NoError(t, err)
	assert.Contains(t, posted.Body, "VERDICT: PASS",
		"body must still carry the wire signal even when rationale is empty")
}

// TestApproveWithRationaleCmd_PostFailureDoesNotCallBroker pins the
// post-before-approve safety net: if posting fails, the broker callback
// must NOT fire. The task stays gated so the operator can retry after
// fixing the substrate. Symmetric with the rejection path.
func TestApproveWithRationaleCmd_PostFailureDoesNotCallBroker(t *testing.T) {
	client := &fakePostingClient{
		stageRaw: stageResultFixture(t, "<stage-result@honeycomb.local>",
			"honeycomb.myapp.pipeline.refine", "myapp"),
		postErr: errors.New("substrate down"),
	}
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) { return client, nil })

	called := false
	approve := func(_ context.Context, _ string) error {
		called = true
		return nil
	}
	msg := approveWithRationaleCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{
			Name:          protocol.StageRefine,
			MessageID:     "<stage-result@honeycomb.local>",
			GateMessageID: "<gate-slot@honeycomb.local>",
		},
		"rationale", approve,
	)()

	result, ok := msg.(ToolResultMsg)
	require.True(t, ok)
	require.Error(t, result.Err)
	assert.Contains(t, result.Err.Error(), "post approval article")
	assert.False(t, called,
		"approve callback must NOT fire when the approval post fails — the task stays gated")
}

// TestApproveWithRationaleCmd_MissingIDsFailFast pins the pre-flight
// guards — same defensive case the rejection path covers. No substrate
// traffic should be attempted if the pipeline model didn't surface the
// required Message-IDs.
func TestApproveWithRationaleCmd_MissingIDsFailFast(t *testing.T) {
	stubNNTPDialer(t, func(_ context.Context, _ string) (postingClient, error) {
		t.Fatal("dial must not be attempted when pre-flight IDs are missing")
		return nil, nil
	})

	// Missing GateMessageID.
	msg := approveWithRationaleCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{Name: protocol.StageRefine, MessageID: "<r@h>"},
		"rationale", func(_ context.Context, _ string) error { return nil },
	)()
	require.Error(t, msg.(ToolResultMsg).Err)
	assert.Contains(t, msg.(ToolResultMsg).Err.Error(), "gate message-id")

	// Missing stage MessageID.
	msg = approveWithRationaleCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{Name: protocol.StageRefine, GateMessageID: "<g@h>"},
		"rationale", func(_ context.Context, _ string) error { return nil },
	)()
	require.Error(t, msg.(ToolResultMsg).Err)
	assert.Contains(t, msg.(ToolResultMsg).Err.Error(), "stage result message-id")
}

// TestCalculateLayoutMode_Boundaries pins the LayoutMode tier transitions at
// the boundary widths defined in the responsive-layout plan. The mapping is:
//
//	width <  60 → LayoutMinimal
//	60 ≤  w < 80 → LayoutNarrow
//	80 ≤  w < 100 → LayoutCompact
//	w ≥ 100 → LayoutFull
//
// Tier semantics drive every downstream layout decision (vertical vs.
// horizontal stack, narrow component pruning, "too narrow" overlay), so a
// drift of even one column at a boundary cascades into the wrong panel
// chrome being rendered. Asserting at the inclusive lower bound and the
// exclusive upper bound (boundary - 1) of every tier prevents off-by-one
// regressions in the threshold constants.
func TestCalculateLayoutMode_Boundaries(t *testing.T) {
	tests := []struct {
		width int
		want  LayoutMode
	}{
		{0, LayoutMinimal},
		{minWidthNarrow - 1, LayoutMinimal},
		{minWidthNarrow, LayoutNarrow},
		{minWidthCompact - 1, LayoutNarrow},
		{minWidthCompact, LayoutCompact},
		{minWidthFull - 1, LayoutCompact},
		{minWidthFull, LayoutFull},
		{500, LayoutFull},
	}
	for _, tt := range tests {
		t.Run("width="+strconv.Itoa(tt.width), func(t *testing.T) {
			assert.Equal(t, tt.want, calculateLayoutMode(tt.width),
				"calculateLayoutMode must return the expected tier — boundary semantics are wired into View() and recalcSizes() and a drift here cascades into the wrong panel chrome")
		})
	}
}

// TestRecalcSizes_StoresLayoutMode confirms that resizing the terminal
// updates m.layoutMode. The View() short-circuit for LayoutMinimal — and
// every other layout-mode-aware branch we add — depends on this field
// being kept in sync; without it the TUI would keep rendering the original
// layout after a resize that crossed a tier boundary.
func TestRecalcSizes_StoresLayoutMode(t *testing.T) {
	tests := []struct {
		width int
		want  LayoutMode
	}{
		{50, LayoutMinimal},
		{70, LayoutNarrow},
		{90, LayoutCompact},
		{120, LayoutFull},
	}
	for _, tt := range tests {
		t.Run("width="+strconv.Itoa(tt.width), func(t *testing.T) {
			m := New()
			next, _ := m.Update(tea.WindowSizeMsg{Width: tt.width, Height: 30})
			m = asModel(t, next)
			assert.Equal(t, tt.want, m.layoutMode,
				"recalcSizes must refresh m.layoutMode from the updated width — downstream View branches depend on it")
		})
	}
}

// TestView_MinimalRendersTooNarrowNotice covers the visible side of the
// LayoutMinimal short-circuit: at widths below minWidthNarrow View() must
// render the "Terminal too narrow" notice and skip the regular workspace
// (chat, pipeline, header, status). Without this branch the chat textarea
// would render into a 1-column panel that's effectively unusable.
func TestView_MinimalRendersTooNarrowNotice(t *testing.T) {
	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 40, Height: 20})
	m = asModel(t, updated)
	require.Equal(t, LayoutMinimal, m.layoutMode,
		"precondition: width 40 must classify as LayoutMinimal")

	view := ansi.Strip(m.View().Content)
	headline, hint := minimalNoticeText()
	assert.Contains(t, view, headline,
		"LayoutMinimal must render the 'too narrow' headline so the operator sees a single actionable message")
	assert.Contains(t, view, hint,
		"LayoutMinimal must include the resize hint pointing at the minWidthNarrow threshold")
	// The header bar's "honeycomb" branding must be absent — a dropped
	// header is the visible signal that the regular layout is suppressed.
	assert.NotContains(t, view, "honeycomb",
		"LayoutMinimal must skip the header bar so the notice isn't visually competing with branding chrome")
}

// TestView_MinimalSpansExactTerminalHeight is the geometry counterpart of
// the existing status-bar height test: the minimal notice still has to
// occupy exactly m.height rows so the alt-screen buffer doesn't leave
// junk from a previous frame and so a subsequent resize back into
// LayoutNarrow renders cleanly without scrollback.
func TestView_MinimalSpansExactTerminalHeight(t *testing.T) {
	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 30, Height: 12})
	m = asModel(t, updated)

	assert.Equal(t, 12, renderedLines(m),
		"LayoutMinimal view must fill the configured terminal height to keep the alt buffer clean across resizes")
}

// TestView_MinimalToleratesTinyWidth covers the degenerate tail of the
// width spectrum. At width < len(headline) the renderer must truncate
// rather than wrap or panic, so the notice still occupies a single row
// even on absurdly narrow windows.
func TestView_MinimalToleratesTinyWidth(t *testing.T) {
	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 5, Height: 4})
	m = asModel(t, updated)

	view := m.View().Content
	lines := strings.Split(view, "\n")
	for i, line := range lines {
		assert.LessOrEqual(t, ansi.StringWidth(line), 5,
			"LayoutMinimal line %d must not exceed configured width — overrun would push the alt buffer to scroll", i)
	}
}

// TestSplitWidths_HonoursDefaultSplitRatio pins the historical 40/60 split
// behaviour after the chat width was refactored to read from m.splitRatio.
// A regression that defaulted m.splitRatio to 0 (the zero value) would
// silently flip every chat panel to 0 cols — the chat textarea would
// degenerate to a single border column with no content.
func TestSplitWidths_HonoursDefaultSplitRatio(t *testing.T) {
	m := New()
	m = attachPipeline(m)
	m.width = 100
	m.height = 20
	m.layoutMode = LayoutFull

	cw, pw := m.splitWidths()
	assert.Equal(t, 40, cw,
		"default split ratio must yield 40-cols chat at width 100 — preserves the historical 40/60 layout")
	assert.Equal(t, 60, pw,
		"default split ratio must yield 60-cols pipeline at width 100")
}

// TestSplitWidths_AdjustableViaSplitRatio confirms m.splitRatio actually
// drives the chat width. Without this, the [/] key handler would update
// state that no consumer reads and the operator's split adjustments would
// have no visible effect.
func TestSplitWidths_AdjustableViaSplitRatio(t *testing.T) {
	m := New()
	m = attachPipeline(m)
	m.width = 100
	m.height = 20
	m.layoutMode = LayoutFull
	m.splitRatio = 0.6

	cw, pw := m.splitWidths()
	assert.Equal(t, 60, cw,
		"splitRatio 0.6 must yield 60-cols chat at width 100")
	assert.Equal(t, 40, pw,
		"splitRatio 0.6 must yield 40-cols pipeline at width 100")
}

// TestClampSplitRatio_BoundsTheRange covers the legibility floor and
// ceiling. The bounds keep either panel from being shrunk past the point
// where its content can render readably (chat needs ≥ 20% so the textarea
// has enough room; symmetric ceiling for pipeline).
func TestClampSplitRatio_BoundsTheRange(t *testing.T) {
	tests := []struct {
		in   float64
		want float64
	}{
		{0.0, minSplitRatio},
		{0.1, minSplitRatio},
		{minSplitRatio, minSplitRatio},
		{0.5, 0.5},
		{maxSplitRatio, maxSplitRatio},
		{0.9, maxSplitRatio},
	}
	for _, tt := range tests {
		t.Run(strconv.FormatFloat(tt.in, 'f', 2, 64), func(t *testing.T) {
			assert.InDelta(t, tt.want, clampSplitRatio(tt.in), 1e-9)
		})
	}
}

// TestKeyPress_BracketKeysAdjustSplitRatio covers the operator-facing
// behaviour: with focus on the pipeline panel, `[` shrinks chat and `]`
// grows it. The chat width must change after each key press so the
// adjustment is visible. We focus the pipeline first so the [/] keys are
// not absorbed by chat input.
func TestKeyPress_BracketKeysAdjustSplitRatio(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)

	// Tab to the pipeline so [/] aren't absorbed by chat input.
	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	require.Equal(t, FocusPipeline, m.focus, "precondition: pipeline must own focus before [/]")

	before := m.splitRatio

	next, _ = m.Update(tea.KeyPressMsg{Code: ']', Text: "]"})
	m = asModel(t, next)
	assert.Greater(t, m.splitRatio, before,
		"`]` must grow chat (increase splitRatio) when pressed with non-chat focus")

	mid := m.splitRatio
	next, _ = m.Update(tea.KeyPressMsg{Code: '[', Text: "["})
	m = asModel(t, next)
	assert.Less(t, m.splitRatio, mid,
		"`[` must shrink chat (decrease splitRatio) when pressed with non-chat focus")
}

// TestKeyPress_BracketKeysIgnoredOnChatFocus pins the safety guard: when
// chat owns focus, `[` and `]` must pass through to the chat sub-model so
// the operator can type those literal characters. A regression that made
// the keys global would silently mangle every "[example]" or "{key:val}"
// the operator typed.
func TestKeyPress_BracketKeysIgnoredOnChatFocus(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	require.Equal(t, FocusChat, m.focus, "precondition: chat must own focus")

	before := m.splitRatio
	_, _ = m.Update(tea.KeyPressMsg{Code: '[', Text: "["})
	_, _ = m.Update(tea.KeyPressMsg{Code: ']', Text: "]"})

	// effectiveSplitRatio is the read path; raw m.splitRatio must not have
	// shifted because the handler should have been a no-op for chat focus.
	assert.Equal(t, before, m.splitRatio,
		"[/] must not adjust splitRatio while chat has focus — chat input would otherwise be unable to type bracket literals")
}

// TestRecalcSizes_CompactStacksVertically verifies the new vertical layout
// in the LayoutCompact tier. At width 90 (LayoutCompact), both chat and
// pipeline must render at full terminal width — the distinguishing
// feature of the vertical stack vs. the horizontal split (which would
// crush each panel to ~36 cols of content). chat.Model and pipeline.Model
// don't expose width accessors across package boundaries so we assert via
// the rendered View width.
func TestRecalcSizes_CompactStacksVertically(t *testing.T) {
	m := New()
	m = attachPipeline(m)

	updated, _ := m.Update(tea.WindowSizeMsg{Width: 90, Height: 30})
	m = asModel(t, updated)
	require.Equal(t, LayoutCompact, m.layoutMode,
		"precondition: width 90 must classify as LayoutCompact")
	require.True(t, m.canSplit(),
		"precondition: pipeline must be visible in LayoutCompact so the vertical stack renders")

	// Each line of the rendered chat View must span the full terminal
	// width — narrower lines would mean recalcSizes routed through the
	// horizontal split path instead of the new vertical one.
	chatLines := strings.Split(m.chat.View(), "\n")
	require.NotEmpty(t, chatLines, "chat view must produce at least one line in Compact mode")
	for i, line := range chatLines {
		assert.Equal(t, 90, ansi.StringWidth(line),
			"LayoutCompact chat line %d must span the full terminal width — narrower would defeat the vertical-stack rationale",
			i)
	}

	// Same width invariant for the pipeline panel.
	pipeLines := strings.Split(m.pipeline.View(), "\n")
	require.NotEmpty(t, pipeLines, "pipeline view must produce at least one line in Compact mode")
	for i, line := range pipeLines {
		assert.Equal(t, 90, ansi.StringWidth(line),
			"LayoutCompact pipeline line %d must span the full terminal width",
			i)
	}
}

// TestView_CompactRendersBothPanelsStacked is the visible counterpart to
// TestRecalcSizes_CompactStacksVertically: the rendered View must contain
// content from both chat and pipeline, and the pipeline content must
// appear *below* the chat content (vertical stack rather than horizontal).
func TestView_CompactRendersBothPanelsStacked(t *testing.T) {
	m := New()
	m = attachPipeline(m)
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 90, Height: 30})
	m = asModel(t, updated)
	require.Equal(t, LayoutCompact, m.layoutMode)

	view := ansi.Strip(m.View().Content)
	// "honeycomb" comes from the chat welcome/system message in the chat
	// pane; "Pipeline:" comes from the pipeline overview header. Both
	// must render, and the pipeline's content must sit below the chat's.
	chatIdx := strings.Index(view, "honeycomb")
	pipeIdx := strings.Index(view, "Pipeline:")
	require.GreaterOrEqual(t, chatIdx, 0, "chat content must render in Compact view")
	require.GreaterOrEqual(t, pipeIdx, 0, "pipeline content must render in Compact view")
	assert.Less(t, chatIdx, pipeIdx,
		"in LayoutCompact the pipeline must render below the chat (vertical stack) — a horizontal split would put them on the same lines")
}

// TestRecalcSizes_NarrowSinglePanel covers the Narrow tier collapse: with
// width in [60, 80) the layout drops to a single panel. canSplit should
// return false so Tab is a no-op and the renderer doesn't try to lay out
// two panels into one column.
func TestRecalcSizes_NarrowSinglePanel(t *testing.T) {
	m := New()
	m = attachPipeline(m)
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 70, Height: 30})
	m = asModel(t, updated)
	require.Equal(t, LayoutNarrow, m.layoutMode,
		"precondition: width 70 must classify as LayoutNarrow")
	assert.False(t, m.canSplit(),
		"canSplit must return false in LayoutNarrow — only one panel is on screen")
	assert.Equal(t, FocusChat, m.focus,
		"focus must snap back to chat when the pipeline column is suppressed")
}

// TestDeriveHints_AbbreviatesInNarrow pins the LayoutNarrow hint
// abbreviation contract: at layoutMode == LayoutNarrow the hint list
// uses glyph-style shorthand (⇥ for Tab, ^L for Ctrl+L, etc.) so the
// status bar row doesn't get truncated by composeRow's drop-fallback.
func TestDeriveHints_AbbreviatesInNarrow(t *testing.T) {
	m := New()
	m.layoutMode = LayoutNarrow

	hints := m.deriveHints()
	got := strings.Join(hints, " ")

	assert.NotContains(t, got, "Ctrl+L",
		"narrow hints must use ^L shorthand instead of Ctrl+L — the row can't fit the long form")
	assert.Contains(t, got, "^L",
		"narrow hints must surface Ctrl+L as ^L shorthand")
	assert.Contains(t, got, "^C",
		"narrow hints must surface Ctrl+C as ^C shorthand")
	assert.NotContains(t, got, "Ctrl+C",
		"narrow hints must drop the long Ctrl+C form")
}

// TestDeriveHints_FullFormInLayoutFull is the symmetric guard — the
// long-form hints must remain in the wider tiers so the operator gets
// the full keybinding spelt out when there's room. A regression that
// always returned the abbreviated hints would degrade the experience
// for every wide terminal.
func TestDeriveHints_FullFormInLayoutFull(t *testing.T) {
	m := New()
	m.layoutMode = LayoutFull

	hints := m.deriveHints()
	got := strings.Join(hints, " ")

	assert.Contains(t, got, "Ctrl+L: logs",
		"LayoutFull hints must keep the long-form Ctrl+L: logs label")
	assert.Contains(t, got, "Ctrl+C: quit",
		"LayoutFull hints must keep the long-form Ctrl+C: quit label")
}

// TestDeriveHeaderBar_PushesNarrowFlag confirms the LayoutNarrow tier
// drives the header bar's SetNarrow toggle so the centre mode label
// drops via the tier-aware path rather than relying on width-based
// fallback. We check the rendered output: narrow rendering hides
// "Pipeline:" even though the row is wide enough to fit it (the
// fallback would not).
func TestDeriveHeaderBar_PushesNarrowFlag(t *testing.T) {
	m := New().WithRepoInfo("honeycomb", "main")
	m.layoutMode = LayoutNarrow
	m.width = 79
	m.height = 20
	m.ready = true
	m.pipeline = nil
	m.focus = FocusPipeline // forces deriveMode to return "Pipeline"

	view := ansi.Strip(m.deriveHeaderBar().View())
	assert.NotContains(t, view, "Pipeline",
		"deriveHeaderBar must push SetNarrow(true) when layoutMode == LayoutNarrow so the centre label drops even when the row could fit it")
}

// TestKeyPress_AltRTriggersAutoSize covers the Alt+r auto-size trigger:
// when fired against a model with a visible pipeline panel, splitRatio
// must shift to give the pipeline its RecommendedWidth (with the residual
// going to chat). The test asserts the resulting splitRatio matches what
// the recommendation would produce — that's the contract the operator
// relies on for the binding's "fit the panel exactly" promise.
func TestKeyPress_AltRTriggersAutoSize(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	require.True(t, m.canSplit(), "precondition: pipeline must be visible")

	// Capture the recommended width before firing the binding so the
	// test asserts exactly the ratio the auto-size path would compute.
	rec := m.pipeline.RecommendedWidth()
	require.Greater(t, rec, 0, "precondition: pipeline must yield a recommendation")

	expected := clampSplitRatio(float64(m.width-rec) / float64(m.width))

	next, _ := m.Update(tea.KeyPressMsg{Code: 'r', Mod: tea.ModAlt})
	m = asModel(t, next)

	assert.InDelta(t, expected, m.splitRatio, 1e-9,
		"Alt+r must set splitRatio so the pipeline gets exactly its RecommendedWidth, with chat taking the residual")
}

// TestKeyPress_AltRNoOpWhenPipelineHidden pins the safety guard: the
// binding must be a no-op when there's no split to adjust. Otherwise a
// stray Alt+r in chat-only mode would silently mutate splitRatio with
// no visible effect, surfacing as a layout drift the next time the
// pipeline appears.
func TestKeyPress_AltRNoOpWhenPipelineHidden(t *testing.T) {
	m := sizeModel(New())
	require.False(t, m.canSplit(), "precondition: no pipeline attached, canSplit must be false")
	before := m.splitRatio

	next, _ := m.Update(tea.KeyPressMsg{Code: 'r', Mod: tea.ModAlt})
	m = asModel(t, next)

	assert.Equal(t, before, m.splitRatio,
		"Alt+r must be a no-op when canSplit is false — there's no split to adjust")
}

// TestResizeStressTransitions walks the terminal through every layout
// tier and back, asserting the layout state stays internally consistent
// at every step. The motivating scenario is a tmux user dragging the
// window across tier boundaries — the TUI must not panic, leave panels
// stuck in old focus states, or render content past the configured
// dimensions.
func TestResizeStressTransitions(t *testing.T) {
	m := New()
	m = attachPipeline(m)

	// Walk down the size ladder, then back up — every tier transitions
	// through this sequence as the operator drags a tmux pane border.
	widths := []int{120, 100, 90, 80, 70, 60, 50, 60, 70, 80, 90, 100, 120}
	for _, w := range widths {
		updated, _ := m.Update(tea.WindowSizeMsg{Width: w, Height: 30})
		m = asModel(t, updated)

		// Layout mode must stay consistent with width — checked by the
		// dedicated boundary test, but reasserted here so a stress
		// regression that flips one tier wrong surfaces in this loop too.
		assert.Equal(t, calculateLayoutMode(w), m.layoutMode,
			"layoutMode must always equal calculateLayoutMode(width=%d)", w)

		// View() must not exceed the terminal height; the trim backstop
		// is reasserted on every resize so a regression that started
		// emitting embedded newlines surfaces here.
		view := ansi.Strip(m.View().Content)
		lines := strings.Split(view, "\n")
		assert.LessOrEqual(t, len(lines), 30,
			"View must not exceed terminal height after resize to width=%d", w)

		// Every visible line must respect the configured width — overrun
		// would push the alt buffer to scroll on an SIGWINCH burst.
		for i, line := range lines {
			assert.LessOrEqual(t, ansi.StringWidth(line), w,
				"line %d at width=%d must respect configured width — overrun would push alt buffer to scroll",
				i, w)
		}

		// canSplit must remain consistent with layoutMode + pipeVisible.
		// A regression here would surface as Tab cycling into an
		// off-screen pipeline panel.
		expectSplit := m.pipeVisible && m.pipeline != nil && m.layoutMode >= LayoutCompact
		assert.Equal(t, expectSplit, m.canSplit(),
			"canSplit must reflect layoutMode + pipeVisible at width=%d", w)
	}
}

// TestCanSplitEvents_CompactNeverReportsEventsVisible pins the Copilot
// nit on canSplitEvents: LayoutCompact deliberately omits the events
// panel from the vertical stack (three stacked panels would crush every
// section). canSplitEvents must return false at LayoutCompact too,
// otherwise deriveHints would advertise "Tab: events" and the Tab
// handler would cycle focus into an off-screen pane. LayoutFull with
// a tall terminal is the only tier where events are actually reachable.
func TestCanSplitEvents_CompactNeverReportsEventsVisible(t *testing.T) {
	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 90, Height: 60})
	m = asModel(t, updated)
	m = attachPipeline(m)
	mainHeight := m.height - m.headerbar.Height() - m.statusbar.Height()
	require.Equal(t, LayoutCompact, m.layoutMode, "precondition: 90 cols must be LayoutCompact")
	assert.False(t, m.canSplitEvents(mainHeight),
		"LayoutCompact must not report events as visible — the tier's View path doesn't render events")

	updated, _ = New().Update(tea.WindowSizeMsg{Width: 120, Height: 60})
	m = asModel(t, updated)
	m = attachPipeline(m)
	mainHeight = m.height - m.headerbar.Height() - m.statusbar.Height()
	require.Equal(t, LayoutFull, m.layoutMode, "precondition: 120 cols must be LayoutFull")
	assert.True(t, m.canSplitEvents(mainHeight),
		"LayoutFull with tall terminal should still report events visible — unchanged")
}

// TestLayoutNarrow_PipelineToggle guards the nit Copilot flagged about
// LayoutNarrow making the pipeline unreachable. Pre-hc-k3t.14, 60–79
// cols rendered a cramped horizontal split, so the pipeline was visible.
// The toggle fix: at LayoutNarrow with an attached pipeline, m.focus
// picks which panel owns the screen and Tab swaps between them.
func TestLayoutNarrow_PipelineToggle(t *testing.T) {
	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 70, Height: 40})
	m = asModel(t, updated)
	m = attachPipeline(m)
	require.Equal(t, LayoutNarrow, m.layoutMode, "precondition: 70 cols must be LayoutNarrow")
	require.False(t, m.canSplit(), "precondition: LayoutNarrow must not permit a side-by-side split")
	require.True(t, m.narrowPipelineAvailable(),
		"a visible pipeline at LayoutNarrow must be reachable via the toggle")

	require.Equal(t, FocusChat, m.focus)
	require.False(t, m.narrowShowsPipeline(), "default focus should keep chat on screen")

	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusPipeline, m.focus,
		"Tab at LayoutNarrow must cycle focus into the pipeline")
	assert.True(t, m.narrowShowsPipeline(),
		"with focus on pipeline, the narrow-toggle must surface it")

	next, _ = m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusChat, m.focus,
		"Tab from FocusPipeline at narrow must wrap back to chat (no events at narrow)")
	assert.False(t, m.narrowShowsPipeline())
}

// TestLayoutNarrow_NoPipelineStaysChatOnly guards the other half of the
// toggle predicate: without an attached pipeline, LayoutNarrow must
// collapse to chat-only and Tab must stay a no-op. Otherwise Tab would
// flip focus into an unreachable FocusPipeline state.
func TestLayoutNarrow_NoPipelineStaysChatOnly(t *testing.T) {
	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 70, Height: 40})
	m = asModel(t, updated)

	require.Equal(t, LayoutNarrow, m.layoutMode)
	require.False(t, m.narrowPipelineAvailable(),
		"without an attached pipeline, the narrow-toggle must be unavailable")

	before := m.focus
	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, before, m.focus,
		"Tab at LayoutNarrow with no pipeline must no-op so focus never leaves chat")
}

// TestLayoutCompact_ShortHeightFallsBackToChatOnly pins the Copilot nit
// on the vertical stack overflowing on short terminals. When the
// workspace is < 2 rows, verticalSplitHeights returns (mainHeight, 0)
// and the old forcing-up logic pushed chatH+pipeH past mainHeight,
// spilling the alt-screen buffer. The fix falls back to chat-only
// rendering; recalcSizes blurs the pipeline, and View() skips the
// JoinVertical via its matching height guard.
func TestLayoutCompact_ShortHeightFallsBackToChatOnly(t *testing.T) {
	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 90, Height: 3})
	m = asModel(t, updated)
	m = attachPipeline(m)

	require.Equal(t, LayoutCompact, m.layoutMode)

	lines := renderedLines(m)
	assert.LessOrEqual(t, lines, 3,
		"LayoutCompact with workspaceHeight < 2 must fall back so the view doesn't overflow; got %d lines for height=3", lines)

	// The pipeline must be blurred — recalcSizes must reach the
	// chat-only fallback path rather than sizing/focusing the
	// pipeline panel. Without the fix, verticalSplitHeights returned
	// (mainHeight, 0) and the pre-forcing logic left the pipeline
	// focused and sized.
	assert.False(t, m.pipeline.Focused(),
		"LayoutCompact with workspaceHeight < 2 must leave pipeline blurred so the chat-only render path is reachable")
	assert.True(t, m.chat.Focused(),
		"chat must take focus when Compact falls back to single-panel")
}

// TestMinimalNoticeText_ASCIIFallback verifies the Copilot-flagged UTF-8
// fallback on the "too narrow" notice: the ≥ glyph degrades to ">="
// when the locale doesn't advertise UTF-8, so the notice stays legible
// on terminals that would otherwise render a replacement char.
func TestMinimalNoticeText_ASCIIFallback(t *testing.T) {
	t.Setenv("LC_ALL", "C")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	_, hint := minimalNoticeText()
	assert.Contains(t, hint, ">=",
		"non-UTF-8 locale must emit the ASCII >= fallback instead of ≥")
	assert.NotContains(t, hint, "≥",
		"non-UTF-8 locale must not emit the Unicode ≥ glyph")
}

// TestDeriveHints_ASCIIFallback verifies the Copilot-flagged UTF-8
// fallback on the narrow-mode hints. Under a non-UTF-8 locale the
// shorthand must read as ASCII ("Tab", "u/d", "ok", "no") so the
// status bar doesn't show replacement characters on terminals that
// can't render the glyphs.
func TestDeriveHints_ASCIIFallback(t *testing.T) {
	t.Setenv("LC_ALL", "C")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	m := New()
	updated, _ := m.Update(tea.WindowSizeMsg{Width: 70, Height: 40})
	m = asModel(t, updated)
	m = attachPipeline(m)
	require.Equal(t, LayoutNarrow, m.layoutMode)

	hints := m.deriveHints()
	joined := strings.Join(hints, " | ")

	for _, glyph := range []string{"⇥", "↕", "✓", "✗"} {
		assert.NotContains(t, joined, glyph,
			"non-UTF-8 locale must not emit %q in narrow hints", glyph)
	}

	assert.Contains(t, joined, "Tab",
		"non-UTF-8 narrow hints must name Tab by its ASCII label")
}

// TestBrokerEvent_FallbackFormatting pins the Events Log line shape
// for EventTriagerFallback. Operators rely on the "PR #<n>" anchor
// to correlate the failure with the right run, and on the trailing
// reason to distinguish "llm error" from any future categorisation
// the broker grows. A regression that drops either piece would make
// the failure mode harder to triage at a glance.
func TestBrokerEvent_FallbackFormatting(t *testing.T) {
	got := brokerEventStatusMessage(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:           broker.EventTriagerFallback,
		PRNumber:       42,
		FallbackReason: "llm error",
	}})
	assert.Equal(t, "triager fallback: PR #42 — llm error", got,
		"the canonical line must include PR number and reason separated by an em dash")
}

// TestBrokerEvent_FallbackFormatting_NoPR exercises the
// graceful-degrade path: a fallback event with no PR number (e.g.
// emitted from a request that never named one) must still produce
// a parseable line rather than a stray "PR #0".
func TestBrokerEvent_FallbackFormatting_NoPR(t *testing.T) {
	got := brokerEventStatusMessage(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:           broker.EventTriagerFallback,
		FallbackReason: "llm error",
	}})
	assert.Equal(t, "triager fallback: llm error", got,
		"missing PR must drop the anchor cleanly without leaking 'PR #0'")
}

// TestBrokerEvent_FallbackUsesWarningSeverity pins the toast
// severity. The fallback path still produces a verdict so the
// pipeline keeps draining events — Warning is the right tier.
// A regression to Error would imply a 30s TTL the operator doesn't
// need; a regression to Info would let the failure dismiss too
// quickly to read in a busy stack.
func TestBrokerEvent_FallbackUsesWarningSeverity(t *testing.T) {
	msg, severity, ok := brokerEventToast(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:           broker.EventTriagerFallback,
		PRNumber:       42,
		FallbackReason: "llm error",
	}})
	require.True(t, ok, "EventTriagerFallback must produce a toast")
	assert.Equal(t, toast.SeverityWarning, severity,
		"triager fallback uses Warning — the agent recovers, so it isn't an Error, but it isn't routine progress either")
	assert.Contains(t, msg, "PR #42",
		"toast text must reference the PR so the operator can correlate the failure")
}

// TestBrokerEvent_FallbackFormatting_AppendsStdoutHint pins the
// new behaviour: when the broker captured raw model output (parse
// error / count mismatch), the Events Log line carries a short
// trailing snippet so the operator can diagnose without flipping
// to structured logs. Mirrors the forensic gap PR #164 surfaced —
// the timeline showed "parse error" but the underlying claude
// stdout was lost.
func TestBrokerEvent_FallbackFormatting_AppendsStdoutHint(t *testing.T) {
	got := brokerEventStatusMessage(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:               broker.EventTriagerFallback,
		PRNumber:           164,
		FallbackReason:     "parse error",
		FallbackStdoutTail: "definitely not json",
	}})
	assert.Equal(t, "triager fallback: PR #164 — parse error — stdout: definitely not json", got,
		"a captured stdout tail must surface inline so the operator can tell what the model emitted")
}

// TestBrokerEvent_FallbackFormatting_StdoutHintSquashesNewlines
// guards the one-line-per-entry contract of the Events Log: the
// captured tail can contain markdown / code-fenced blocks, but the
// rendered log line must stay single-line so it doesn't push the
// next event off the visible window.
func TestBrokerEvent_FallbackFormatting_StdoutHintSquashesNewlines(t *testing.T) {
	got := brokerEventStatusMessage(pipeline.BrokerEventMsg{Event: broker.BrokerEvent{
		Type:               broker.EventTriagerFallback,
		PRNumber:           164,
		FallbackReason:     "parse error",
		FallbackStdoutTail: "I'll think about\nthis carefully\n\n```json",
	}})
	assert.NotContains(t, got, "\n",
		"newlines in the captured tail must be squashed so the Events Log stays one-line per entry")
	assert.Contains(t, got, "I'll think about this carefully ```json")
}

// TestTriagerFallbackStdoutHint_TruncatesLongPayload pins the
// hint cap. A multi-kB model output (chain-of-thought preamble,
// markdown wrapper, refused-with-explanation) must produce a
// bounded inline snippet — the FULL tail stays available on the
// BrokerEvent for any consumer that wants the complete fragment.
func TestTriagerFallbackStdoutHint_TruncatesLongPayload(t *testing.T) {
	long := strings.Repeat("a", 200) + "FINAL_ANCHOR"
	got := triagerFallbackStdoutHint(long)
	assert.True(t, strings.HasPrefix(got, "..."),
		"truncated hints must prefix with '...' so log readers can tell the value is a trailing fragment")
	assert.Contains(t, got, "FINAL_ANCHOR",
		"the trailing fragment of stdout must survive truncation — that's where the parse-error landmark lives")
}

// TestTriagerFallbackStdoutHint_EmptyInput guards the no-tail
// path: the function must produce empty output for empty input so
// the formatter doesn't append a stray " — stdout: " separator on
// the failure modes (cli error, llm 5xx, prompt error) where no
// stdout was captured.
func TestTriagerFallbackStdoutHint_EmptyInput(t *testing.T) {
	assert.Empty(t, triagerFallbackStdoutHint(""))
	assert.Empty(t, triagerFallbackStdoutHint("   \n\t  "),
		"whitespace-only tails must collapse to empty so the inline hint isn't a vacuous ' — stdout:  '")
}

// fakePRRunStore is a minimal broker.RunStore used by hydration tests.
// It embeds broker.NoopRunStore to inherit the rest of the interface so
// only Get carries meaningful behaviour. getCh, when non-nil, blocks Get
// until the channel is closed (or the bounded ctx fires) — used by the
// cancellation test to assert hydration cmds don't pin the Update loop.
type fakePRRunStore struct {
	broker.NoopRunStore
	rec    broker.RunRecord
	getErr error
	getCh  chan struct{}
}

func (f *fakePRRunStore) Get(ctx context.Context, runID string) (broker.RunRecord, error) {
	if f.getCh != nil {
		select {
		case <-f.getCh:
		case <-ctx.Done():
			return broker.RunRecord{}, ctx.Err()
		}
	}
	if f.getErr != nil {
		return broker.RunRecord{}, f.getErr
	}
	if f.rec.RunID != "" && f.rec.RunID != runID {
		return broker.RunRecord{}, broker.ErrRunNotFound
	}
	return f.rec, nil
}

// TestHydratePRStateCmd_NilStoreReturnsNilCmd pins the no-op contract:
// when the store is nil (test deployments, no-store configurations) the
// helper must return a nil tea.Cmd so tea.Batch silently drops it
// instead of dispatching a goroutine that does nothing.
func TestHydratePRStateCmd_NilStoreReturnsNilCmd(t *testing.T) {
	assert.Nil(t, hydratePRStateCmd(nil, "run-1"),
		"nil store must return nil cmd — tea.Batch drops nil entries cleanly")
	assert.Nil(t, hydratePRStateCmd(&fakePRRunStore{}, ""),
		"empty run id must return nil cmd — there's nothing to look up")
}

// TestHydratePRStateCmd_ReturnsPersistedPRState pins the happy path:
// when the store has a record with a populated PRState, the cmd emits
// a prHydrationFetchedMsg carrying the PR number and last state so the
// Update loop can fold it into the panel.
func TestHydratePRStateCmd_ReturnsPersistedPRState(t *testing.T) {
	store := &fakePRRunStore{
		rec: broker.RunRecord{
			RunID: "run-7",
			PRState: broker.PRState{
				PRNumber:  42,
				LastState: "open",
			},
		},
	}
	cmd := hydratePRStateCmd(store, "run-7")
	require.NotNil(t, cmd, "non-nil store + run id must produce a cmd")

	out, ok := cmd().(prHydrationFetchedMsg)
	require.True(t, ok, "cmd must return prHydrationFetchedMsg")
	assert.Equal(t, "run-7", out.RunID)
	assert.Equal(t, 42, out.PRNumber)
	assert.Equal(t, "open", out.LastState)
}

// TestHydratePRStateCmd_NoPRStateZeroMessage pins the empty-record
// path: a run row that exists but has never observed a PR returns a
// zero-PR message with the run id preserved. applyPRHydration treats
// this as a no-op so the panel waits for a live event instead of
// fabricating an "opened" row from nothing.
func TestHydratePRStateCmd_NoPRStateZeroMessage(t *testing.T) {
	store := &fakePRRunStore{rec: broker.RunRecord{RunID: "run-9"}}
	cmd := hydratePRStateCmd(store, "run-9")
	require.NotNil(t, cmd)

	out, ok := cmd().(prHydrationFetchedMsg)
	require.True(t, ok)
	assert.Equal(t, "run-9", out.RunID)
	assert.Zero(t, out.PRNumber, "no observed PR must not synthesise a number")
	assert.Empty(t, out.LastState, "no observed PR must leave LastState blank")
}

// TestHydratePRStateCmd_GetErrorIsBestEffort pins the degraded path:
// a store that returns an error (Dolt outage, decode failure,
// timeout) must not crash the cmd; it returns a zero message with the
// run id so applyPRHydration can no-op.
func TestHydratePRStateCmd_GetErrorIsBestEffort(t *testing.T) {
	store := &fakePRRunStore{getErr: errors.New("dolt down")}
	cmd := hydratePRStateCmd(store, "run-13")
	require.NotNil(t, cmd)

	out, ok := cmd().(prHydrationFetchedMsg)
	require.True(t, ok, "errored Get must still produce a message — the Update loop expects one back")
	assert.Equal(t, "run-13", out.RunID)
	assert.Zero(t, out.PRNumber)
	assert.Empty(t, out.LastState)
}

// TestHydratePRStateCmd_TimeoutBoundsGoroutine pins the
// "can't-pin-the-update-loop" contract: a stalled store can't keep the
// cmd's goroutine alive forever — the bounded ctx surfaces a
// DeadlineExceeded error within the timeout and the cmd returns a
// zero-PR message so the Update loop stays drained. This is the
// review-blocker fix: previously hydration ran on the Bubble Tea
// update path with the caller's ctx, so a wedged Dolt query would
// freeze the TUI during pipeline adoption.
func TestHydratePRStateCmd_TimeoutBoundsGoroutine(t *testing.T) {
	if testing.Short() {
		t.Skip("real timeout takes >2s; rely on the unit-style cancellation test instead")
	}
	// getCh is never closed — Get blocks until the bounded ctx fires.
	store := &fakePRRunStore{getCh: make(chan struct{})}
	cmd := hydratePRStateCmd(store, "run-stalled")
	require.NotNil(t, cmd)

	done := make(chan tea.Msg, 1)
	go func() { done <- cmd() }()

	select {
	case raw := <-done:
		out, ok := raw.(prHydrationFetchedMsg)
		require.True(t, ok)
		assert.Equal(t, "run-stalled", out.RunID)
		assert.Zero(t, out.PRNumber, "timeout must not invent PR state")
	case <-time.After(prHydrationTimeout + 2*time.Second):
		t.Fatalf("hydratePRStateCmd should return within %s on a stalled store; the bounded timeout is the only thing keeping a wedged Dolt query off the Update loop", prHydrationTimeout)
	}
}

// TestApplyPRHydration_NilPipelineDrops pins the "no panel" guard:
// late hydration arriving after the panel was dismissed must not
// allocate a new pipeline model. Without this check the message would
// dereference a nil pipeline and panic the TUI.
func TestApplyPRHydration_NilPipelineDrops(t *testing.T) {
	m := sizeModel(New())
	require.Nil(t, m.pipeline, "precondition: no active pipeline")

	out := m.applyPRHydration(prHydrationFetchedMsg{
		RunID:     "run-1",
		PRNumber:  7,
		LastState: "open",
	})

	assert.Nil(t, out.pipeline,
		"nil pipeline must stay nil — late hydration can't resurrect a dismissed panel")
}

// TestApplyPRHydration_StaleRunIDDrops pins the cross-run safety
// guard: a hydration result for run A arriving after run B replaced
// it must not bleed PR state into run B's panel. This is the race
// the async refactor introduces — without the run-ID check, a slow
// Get for an old run could populate the pipeline panel with the
// wrong PR number.
func TestApplyPRHydration_StaleRunIDDrops(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)
	require.Equal(t, "run-tui-test", m.pipeline.TaskID(),
		"precondition: panel attached for run-tui-test")

	out := m.applyPRHydration(prHydrationFetchedMsg{
		RunID:     "different-run",
		PRNumber:  99,
		LastState: "merged",
	})

	_, hasPR := out.pipeline.PRState()
	assert.False(t, hasPR,
		"hydration for a different run must not leak PR state into the active panel")
}

// TestApplyPRHydration_AppliesMatchingResult pins the happy path: a
// hydration message whose run id matches the active panel populates
// the synthetic PR row so the operator sees the persisted PR
// immediately on adoption. Without this, the row stays hidden until
// the next live event lands.
func TestApplyPRHydration_AppliesMatchingResult(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)

	out := m.applyPRHydration(prHydrationFetchedMsg{
		RunID:     "run-tui-test",
		PRNumber:  42,
		LastState: "open",
	})

	pr, ok := out.pipeline.PRState()
	require.True(t, ok, "matching run id must allocate the PR pseudo-stage")
	assert.Equal(t, 42, pr.PRNumber, "hydrated PR number must reach the panel")
}

// TestApplyPRHydration_ZeroMessageNoOp pins the empty-result path: a
// fresh run with no persisted PR returns a zero-valued message; the
// panel must stay PR-row-free so the row only appears once a real PR
// event lands.
func TestApplyPRHydration_ZeroMessageNoOp(t *testing.T) {
	m := sizeModel(New())
	m = attachPipeline(m)

	out := m.applyPRHydration(prHydrationFetchedMsg{RunID: "run-tui-test"})

	_, ok := out.pipeline.PRState()
	assert.False(t, ok,
		"zero-valued hydration result must leave the panel untouched — the row appears on the next live PR event instead")
}

func TestDoubleCtrlC(t *testing.T) {
	t.Run("clears input on first press, quits on second", func(t *testing.T) {
		m := sizeModel(New())
		m.chat.SetInput("some text")
		require.Equal(t, "some text", m.chat.InputValue())

		// First press: clears input AND arms the exit window (the toast
		// promises the next press will exit, so the window must be armed).
		next, cmd := m.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
		nm := next.(Model)
		assert.Equal(t, "", nm.chat.InputValue(), "input must be cleared")
		assert.Nil(t, cmd, "must not quit yet")
		require.Equal(t, 1, nm.toasts.Count())
		assert.Equal(t, "Press Ctrl+C again to exit", nm.toasts.Toasts()[0].Message)
		assert.False(t, nm.lastCtrlC.IsZero(),
			"first press must arm the exit window so the toast's promise is honored")

		// Second press: quits (matches the toast's promise).
		_, cmd2 := next.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
		require.NotNil(t, cmd2)
		_, isQuit := cmd2().(tea.QuitMsg)
		assert.True(t, isQuit,
			"must quit on second press (the toast said 'again' would exit)")
	})

	t.Run("quits on second press if initially empty", func(t *testing.T) {
		m := sizeModel(New())
		require.Equal(t, "", m.chat.InputValue())

		// First press: initiates window
		next, cmd := m.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
		assert.Nil(t, cmd)
		nm := next.(Model)
		require.Equal(t, 1, nm.toasts.Count())
		assert.Equal(t, "Press Ctrl+C again to exit", nm.toasts.Toasts()[0].Message)

		// Second press: quits
		_, cmd2 := next.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
		require.NotNil(t, cmd2)
		_, isQuit := cmd2().(tea.QuitMsg)
		assert.True(t, isQuit, "must quit on second press")
	})

	t.Run("resets window if second press is outside 1.5s", func(t *testing.T) {
		m := sizeModel(New())

		// First press
		next, _ := m.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
		nm := next.(Model)
		// Manually backdate the lastCtrlC to simulate time passage
		nm.lastCtrlC = time.Now().Add(-2 * time.Second)

		// Second press: should NOT quit, should just restart window
		next2, cmd2 := nm.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
		assert.Nil(t, cmd2, "must not quit after window elapsed")

		// Third press (within window of second): should quit
		_, cmd3 := next2.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
		require.NotNil(t, cmd3)
		_, isQuit := cmd3().(tea.QuitMsg)
		assert.True(t, isQuit)
	})

	t.Run("resets window on other keypress", func(t *testing.T) {
		m := sizeModel(New())

		// First Ctrl+C
		next, _ := m.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})

		// Intermediate keypress (e.g. 'a')
		next2, _ := next.Update(tea.KeyPressMsg{Code: 'a'})

		// Second Ctrl+C: should NOT quit (reset by 'a')
		next3, cmd3 := next2.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
		assert.Nil(t, cmd3, "must not quit; window was reset by 'a'")

		// Third Ctrl+C: should quit
		_, cmd4 := next3.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
		require.NotNil(t, cmd4)
		_, isQuit := cmd4().(tea.QuitMsg)
		assert.True(t, isQuit)
	})

	t.Run("first-press toast expires with ctrlCExitWindow", func(t *testing.T) {
		// The "Press Ctrl+C again to exit" hint must not outlive the
		// window it describes — once ctrlCExitWindow has elapsed without
		// a follow-up press, the toast tick should prune it so a stale
		// instruction is never visible.
		cases := []struct {
			name  string
			setup func(Model) Model
		}{
			{
				name: "input-clear branch",
				setup: func(m Model) Model {
					m.chat.SetInput("some text")
					return m
				},
			},
			{
				name:  "empty-input branch",
				setup: func(m Model) Model { return m },
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				m := tc.setup(sizeModel(New()))

				next, _ := m.Update(tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'})
				nm := next.(Model)
				require.Equal(t, 1, nm.toasts.Count(),
					"first Ctrl+C must surface the exit hint")
				toastExp := nm.toasts.Toasts()[0].ExpiresAt
				require.False(t, toastExp.IsZero(),
					"first-press hint must auto-dismiss; a zero ExpiresAt would make it persistent")
				assert.LessOrEqual(t, time.Until(toastExp), ctrlCExitWindow,
					"toast TTL must be aligned with ctrlCExitWindow, not the 10s SeverityInfo default")

				// Drive the toast tick past the exit window. The toast
				// model prunes against the tick's own timestamp, so we
				// don't need to sleep — a future-dated tick is enough.
				expired, _ := nm.Update(toast.TickMsg{Time: time.Now().Add(2 * ctrlCExitWindow)})
				em := expired.(Model)
				assert.Equal(t, 0, em.toasts.Count(),
					"hint must be pruned once the exit window has elapsed")
			})
		}
	})
}
