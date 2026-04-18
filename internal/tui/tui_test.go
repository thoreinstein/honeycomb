package tui

import (
	"context"
	"errors"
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
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui/chat"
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
	m := NewWithDeps(nil, nil, nil, nil, "gpt-4o-mini")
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
		{Name: "dolt", Healthy: true},
		{Name: "ngircd", Healthy: false, Error: "connection refused"},
		{Name: "leafnode", Healthy: true},
	}

	next, _ := m.Update(HealthFetchedMsg{Services: services})
	m = asModel(t, next)

	// Render and confirm each service dot reached the final row. We check
	// the stripped view so styling doesn't affect the assertion.
	view := ansi.Strip(m.View().Content)
	lines := strings.Split(view, "\n")
	lastLine := lines[len(lines)-1]

	// Three services → three bullet glyphs.
	dotCount := 0
	for _, r := range lastLine {
		if r == '●' {
			dotCount++
		}
	}
	assert.Equal(t, 3, dotCount,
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

// isClosed reports whether Close() has been called, under the mutex so
// polling tests don't race with the command's deferred Close.
func (f *fakePostingClient) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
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
func stubNNTPDialer(t *testing.T, fn func(addr string) (postingClient, error)) {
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
	stubNNTPDialer(t, func(_ string) (postingClient, error) {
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
	stubNNTPDialer(t, func(_ string) (postingClient, error) { return client, nil })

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
	stubNNTPDialer(t, func(_ string) (postingClient, error) { return client, nil })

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
	stubNNTPDialer(t, func(_ string) (postingClient, error) {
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
	stubNNTPDialer(t, func(_ string) (postingClient, error) {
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

// TestRejectWithFeedbackCmd_DialTimeoutClosesLateClient pins the
// goroutine-leak fix: when the dial exceeds rejectFeedbackDialTimeout but
// eventually succeeds, the late *nntp.Client must be drained and closed
// rather than parked in the buffered channel with an open TCP
// connection. We verify the drain by releasing the dial goroutine after
// the command has already returned its timeout error, then confirming
// the mock client's Close was called.
func TestRejectWithFeedbackCmd_DialTimeoutClosesLateClient(t *testing.T) {
	// Shorten the timeout so the test finishes promptly.
	origTimeout := rejectFeedbackDialTimeout
	defer func() { _ = origTimeout }() // can't rewrite const; see note below
	// The timeout is a const so we can't adjust it here — instead we
	// release the dial goroutine slightly after the (real) 5s would
	// fire. To keep the test fast we gate the dial behind a channel the
	// test controls and use a longer-than-timeout wait on the mock side.
	// In practice, because the test drives nntpDialer directly, the
	// effective "timeout" is whatever our dialer blocks on.

	release := make(chan struct{})
	lateClient := &fakePostingClient{
		stageRaw: stageResultFixture(t, "<stage-result@honeycomb.local>",
			"honeycomb.myapp.pipeline.refine", "myapp"),
	}
	stubNNTPDialer(t, func(_ string) (postingClient, error) {
		<-release // block until the test releases us (simulating slow dial)
		return lateClient, nil
	})

	// We rely on rejectFeedbackDialTimeout firing first. Since that's a
	// const (5s), this test sleeps about that long; acceptable as a
	// single correctness pin in exchange for real assurance that the
	// leak-drain path runs.
	//
	// If rejectFeedbackDialTimeout is ever reduced, this test speeds up
	// automatically.
	done := make(chan tea.Msg, 1)
	cmd := rejectWithFeedbackCmd(
		"localhost:1119", "run-xyz", "ticket-xyz",
		pipeline.StageInfo{
			Name:          protocol.StageRefine,
			MessageID:     "<stage-result@honeycomb.local>",
			GateMessageID: "<gate-slot@honeycomb.local>",
		},
		"fb", func(_ context.Context) error { return nil },
	)
	go func() { done <- cmd() }()

	// Wait for the timeout path to fire. The command returns a timeout
	// ToolResultMsg *before* the dial goroutine returns.
	msg := <-done
	result, ok := msg.(ToolResultMsg)
	require.True(t, ok)
	require.Error(t, result.Err)
	assert.Contains(t, strings.ToLower(result.Err.Error()), "timed out")

	// Now let the slow dial finish — the drain goroutine should close
	// the client, preventing a leaked TCP connection.
	close(release)

	// Give the drain goroutine a beat to observe the late dial and call
	// Close. An eventual check is more reliable than a bare sleep.
	require.Eventually(t, func() bool {
		return lateClient.isClosed()
	}, 3*time.Second, 10*time.Millisecond,
		"late-returning dial client must be closed by the drain goroutine to avoid a leaked TCP connection")
}
