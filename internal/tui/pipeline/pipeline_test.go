package pipeline

import (
	"fmt"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/engine"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// stripANSI removes ANSI escape codes from a string for test assertions.
func stripANSI(s string) string { return ansi.Strip(s) }

// testConfig returns a 3-stage pipeline config (refine→analyze→implement)
// with gates on refine and analyze.
func testConfig() engine.PipelineConfig {
	return engine.PipelineConfig{
		Name:  "test-pipeline",
		Entry: protocol.StageRefine,
		Order: []protocol.Stage{
			protocol.StageRefine,
			protocol.StageAnalyze,
			protocol.StageImplement,
		},
		Stages: map[protocol.Stage]engine.StageConfig{
			protocol.StageRefine: {
				Description: "Refine the spec",
				OnSuccess:   []protocol.Stage{protocol.StageAnalyze},
				Gates:       []engine.GateConfig{{Prompt: "Review refined spec"}},
			},
			protocol.StageAnalyze: {
				Description: "Analyze the spec",
				OnSuccess:   []protocol.Stage{protocol.StageImplement},
				Gates:       []engine.GateConfig{{Prompt: "Review analysis"}},
			},
			protocol.StageImplement: {
				Description: "Implement the plan",
			},
		},
	}
}

// testModel returns a Model initialised from testConfig with a fresh observer.
func testModel() Model {
	obs := broker.NewObserver(64)
	return New(testConfig(), "run-1", "ticket-1", "localhost:119", obs)
}

// keyPress builds a tea.KeyPressMsg for a printable character.
func keyPress(char rune) tea.KeyPressMsg {
	return tea.KeyPressMsg{Code: char, Text: string(char)}
}

// specialKey builds a tea.KeyPressMsg for a special key (enter, esc, etc.).
func specialKey(code rune) tea.KeyPressMsg {
	return tea.KeyPressMsg{Code: code}
}

func TestNew_InitializesStagesFromConfig(t *testing.T) {
	m := testModel()

	require.Len(t, m.stages, 3)

	// Stages are in pipeline order.
	assert.Equal(t, protocol.StageRefine, m.stages[0].Name)
	assert.Equal(t, protocol.StageAnalyze, m.stages[1].Name)
	assert.Equal(t, protocol.StageImplement, m.stages[2].Name)

	// All stages start as Pending.
	for _, s := range m.stages {
		assert.Equal(t, StatePending, s.State, "stage %s should be pending", s.Name)
	}

	// Gates configured correctly.
	assert.True(t, m.stages[0].HasGate, "refine should have a gate")
	assert.True(t, m.stages[1].HasGate, "analyze should have a gate")
	assert.False(t, m.stages[2].HasGate, "implement should not have a gate")

	// All gate states start as Waiting.
	for _, s := range m.stages {
		assert.Equal(t, GateWaiting, s.GateState, "stage %s gate should be waiting", s.Name)
	}
}

func TestUpdate_BrokerEventUpdatesStageState(t *testing.T) {
	now := time.Now()
	started := now.Add(-10 * time.Second)

	tests := []struct {
		name       string
		setup      func(m *Model) // optional pre-event setup
		event      broker.BrokerEvent
		wantState  StageState
		wantGate   GateState
		checkExtra func(t *testing.T, s StageInfo)
	}{
		{
			name: "EventStageStarted sets StateRunning",
			event: broker.BrokerEvent{
				Type:      broker.EventStageStarted,
				Stage:     protocol.StageRefine,
				TaskID:    "task-1",
				Timestamp: now,
			},
			wantState: StateRunning,
			wantGate:  GateWaiting,
			checkExtra: func(t *testing.T, s StageInfo) {
				assert.Equal(t, now, s.StartedAt)
				assert.Equal(t, "task-1", s.TaskID)
			},
		},
		{
			name: "EventStageCompleted sets StateCompleted",
			setup: func(m *Model) {
				m.stages[0].State = StateRunning
				m.stages[0].StartedAt = started
			},
			event: broker.BrokerEvent{
				Type:      broker.EventStageCompleted,
				Stage:     protocol.StageRefine,
				MessageID: "<result@honeycomb.local>",
				Timestamp: now,
			},
			wantState: StateCompleted,
			wantGate:  GateWaiting,
			checkExtra: func(t *testing.T, s StageInfo) {
				assert.Equal(t, now, s.FinishedAt)
				assert.Equal(t, "<result@honeycomb.local>", s.MessageID)
				assert.InDelta(t, 10.0, s.Elapsed.Seconds(), 1.0, "elapsed should be ~10s")
			},
		},
		{
			name: "EventStageFailed sets StateFailed",
			setup: func(m *Model) {
				m.stages[0].State = StateRunning
				m.stages[0].StartedAt = started
			},
			event: broker.BrokerEvent{
				Type:      broker.EventStageFailed,
				Stage:     protocol.StageRefine,
				MessageID: "<fail@honeycomb.local>",
				Timestamp: now,
			},
			wantState: StateFailed,
			wantGate:  GateWaiting,
			checkExtra: func(t *testing.T, s StageInfo) {
				assert.Equal(t, now, s.FinishedAt)
				assert.Equal(t, "<fail@honeycomb.local>", s.MessageID)
				assert.InDelta(t, 10.0, s.Elapsed.Seconds(), 1.0, "elapsed should be ~10s")
			},
		},
		{
			name: "EventGateStarted sets StateGated GateWaiting and GateMode",
			event: broker.BrokerEvent{
				Type:      broker.EventGateStarted,
				Stage:     protocol.StageRefine,
				GateMode:  "manual",
				Timestamp: now,
			},
			wantState: StateGated,
			wantGate:  GateWaiting,
			checkExtra: func(t *testing.T, s StageInfo) {
				assert.Equal(t, "manual", s.GateMode)
			},
		},
		{
			// The broker emits EventGateApproved without populating GateMode
			// today; the prior manual mode (set by EventGateStarted) must
			// persist so the view still knows the gate was manual.
			name: "EventGateApproved with empty mode preserves prior manual mode",
			setup: func(m *Model) {
				m.stages[0].State = StateGated
				m.stages[0].GateState = GateWaiting
				m.stages[0].GateMode = "manual"
			},
			event: broker.BrokerEvent{
				Type:  broker.EventGateApproved,
				Stage: protocol.StageRefine,
				// GateMode intentionally empty — matches production broker.
				Timestamp: now,
			},
			wantState: StateCompleted,
			wantGate:  GateApproved,
			checkExtra: func(t *testing.T, s StageInfo) {
				assert.Equal(t, "manual", s.GateMode,
					"mode must persist when the approve event doesn't carry it")
			},
		},
		{
			name: "EventGateRejected sets GateRejected",
			setup: func(m *Model) {
				m.stages[0].State = StateGated
				m.stages[0].GateState = GateWaiting
			},
			event: broker.BrokerEvent{
				Type:      broker.EventGateRejected,
				Stage:     protocol.StageRefine,
				Timestamp: now,
			},
			wantState: StateGated,
			wantGate:  GateRejected,
		},
		{
			name: "EventTaskCancelled sets StateAborted",
			setup: func(m *Model) {
				m.stages[0].State = StateRunning
				m.stages[0].StartedAt = started
			},
			event: broker.BrokerEvent{
				Type:      broker.EventTaskCancelled,
				Stage:     protocol.StageRefine,
				Timestamp: now,
			},
			wantState: StateAborted,
			wantGate:  GateWaiting,
			checkExtra: func(t *testing.T, s StageInfo) {
				assert.Equal(t, now, s.FinishedAt)
				assert.InDelta(t, 10.0, s.Elapsed.Seconds(), 1.0, "elapsed should be ~10s")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := testModel()
			if tt.setup != nil {
				tt.setup(&m)
			}

			m, _ = m.Update(BrokerEventMsg{Event: tt.event})

			idx := m.stageIdx[tt.event.Stage]
			s := m.stages[idx]
			assert.Equal(t, tt.wantState, s.State)
			assert.Equal(t, tt.wantGate, s.GateState)

			if tt.checkExtra != nil {
				tt.checkExtra(t, s)
			}
		})
	}
}

func TestUpdate_TickUpdatesRunningElapsed(t *testing.T) {
	m := testModel()

	// Set refine to running, started 5 seconds ago.
	fiveAgo := time.Now().Add(-5 * time.Second)
	m.stages[0].State = StateRunning
	m.stages[0].StartedAt = fiveAgo

	tick := TickMsg{Time: time.Now()}
	m, _ = m.Update(tick)

	// Running stage should have ~5s elapsed.
	assert.InDelta(t, 5.0, m.stages[0].Elapsed.Seconds(), 1.0,
		"running stage elapsed should be ~5s")

	// Pending stages should still have zero elapsed.
	assert.Equal(t, time.Duration(0), m.stages[1].Elapsed,
		"pending stage elapsed should be 0")
	assert.Equal(t, time.Duration(0), m.stages[2].Elapsed,
		"pending stage elapsed should be 0")
}

func TestUpdate_GateActionKeybindings(t *testing.T) {
	m := testModel()

	// 1. Automated gate waiting — a/r should be no-ops.
	m.stages[0].State = StateGated
	m.stages[0].GateState = GateWaiting
	m.stages[0].GateMode = ""

	_, cmd := m.Update(keyPress('a'))
	assert.Nil(t, cmd, "a should be no-op for automated gate")

	_, cmd = m.Update(keyPress('r'))
	assert.Nil(t, cmd, "r should be no-op for automated gate")

	// 2. Manual gate waiting — a/r should emit messages.
	m.stages[0].GateMode = "manual"

	_, cmd = m.Update(keyPress('a'))
	require.NotNil(t, cmd)
	assert.IsType(t, GateApproveMsg{}, cmd())

	_, cmd = m.Update(keyPress('r'))
	require.NotNil(t, cmd)
	assert.IsType(t, GateRejectMsg{}, cmd())

	// 3. Manual gate already approved — a/r should be no-ops again.
	m.stages[0].State = StateCompleted
	m.stages[0].GateState = GateApproved

	_, cmd = m.Update(keyPress('a'))
	assert.Nil(t, cmd)
}

func TestUpdate_CursorNavigation(t *testing.T) {
	m := testModel()
	assert.Equal(t, 0, m.cursor)

	// Test config: refine(+gate), analyze(+gate), implement = 5 rows.
	require.Len(t, m.rows, 5)
	assert.Equal(t, RowStage, m.rows[0].Kind) // refine
	assert.Equal(t, RowGate, m.rows[1].Kind)  // refine gate
	assert.Equal(t, RowStage, m.rows[2].Kind) // analyze
	assert.Equal(t, RowGate, m.rows[3].Kind)  // analyze gate
	assert.Equal(t, RowStage, m.rows[4].Kind) // implement

	// j moves cursor down through all rows including gate rows.
	m, _ = m.Update(keyPress('j'))
	assert.Equal(t, 1, m.cursor, "should be on refine gate row")

	m, _ = m.Update(keyPress('j'))
	assert.Equal(t, 2, m.cursor, "should be on analyze stage row")

	m, _ = m.Update(keyPress('j'))
	assert.Equal(t, 3, m.cursor, "should be on analyze gate row")

	m, _ = m.Update(keyPress('j'))
	assert.Equal(t, 4, m.cursor, "should be on implement stage row")

	// Clamped at bottom.
	m, _ = m.Update(keyPress('j'))
	assert.Equal(t, 4, m.cursor)

	// k moves cursor up.
	m, _ = m.Update(keyPress('k'))
	assert.Equal(t, 3, m.cursor)

	m, _ = m.Update(keyPress('k'))
	assert.Equal(t, 2, m.cursor)

	m, _ = m.Update(keyPress('k'))
	assert.Equal(t, 1, m.cursor)

	m, _ = m.Update(keyPress('k'))
	assert.Equal(t, 0, m.cursor)

	// Clamped at top.
	m, _ = m.Update(keyPress('k'))
	assert.Equal(t, 0, m.cursor)
}

func TestUpdate_EnterDrillsIntoDetail(t *testing.T) {
	m := testModel()

	// Set the first stage to completed with a message ID.
	m.stages[0].State = StateCompleted
	m.stages[0].MessageID = "<test@honeycomb.local>"

	m, cmd := m.Update(specialKey(tea.KeyEnter))

	assert.Equal(t, ViewDetail, m.mode)
	assert.Equal(t, protocol.StageRefine, m.stages[m.detailStageIndex].Name)
	assert.NotNil(t, cmd, "enter should produce a fetch command")
}

func TestUpdate_EscInDetailReturnsToOverview(t *testing.T) {
	m := testModel()
	m.mode = ViewDetail

	m, _ = m.Update(specialKey(tea.KeyEscape))

	assert.Equal(t, ViewOverview, m.mode)
}

func TestUpdate_EscInOverviewDismisses(t *testing.T) {
	m := testModel()
	// Mark first stage completed so Finished() returns true.
	m.stages[0].State = StateCompleted
	assert.Equal(t, ViewOverview, m.mode)

	_, cmd := m.Update(specialKey(tea.KeyEscape))

	require.NotNil(t, cmd, "esc in overview should produce a dismiss command")
	msg := cmd()
	assert.IsType(t, PipelineDismissMsg{}, msg)
}

func TestUpdate_EscBlockedWhileRunning(t *testing.T) {
	m := testModel()
	// All stages pending — pipeline hasn't started, Esc should be blocked.
	assert.Equal(t, ViewOverview, m.mode)

	_, cmd := m.Update(specialKey(tea.KeyEscape))
	assert.Nil(t, cmd, "esc should be blocked when pipeline has not started")
}

func TestUpdate_BrokerEventIgnoresDifferentTicket(t *testing.T) {
	m := testModel() // ticketID = "ticket-1"

	// Event from a different ticket should be ignored.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-other",
		TaskID:    "task-other",
		Timestamp: time.Now(),
	}})

	assert.Equal(t, StatePending, m.stages[0].State, "event from another run should be ignored")

	// Event from the same ticket should be applied.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		TaskID:    "task-1",
		Timestamp: time.Now(),
	}})

	assert.Equal(t, StateRunning, m.stages[0].State, "event from same run should apply")
}

func TestUpdate_EnterOnGateRowOpenGateDetail(t *testing.T) {
	m := testModel()

	// Set refine completed with both stage and gate articles.
	m.stages[0].State = StateCompleted
	m.stages[0].MessageID = "<stage@honeycomb.local>"
	m.stages[0].GateMessageID = "<gate@honeycomb.local>"
	m.stages[0].GateState = GateApproved

	// Move cursor to the gate row (row 1).
	m.cursor = 1
	assert.Equal(t, RowGate, m.rows[1].Kind)

	m, cmd := m.Update(specialKey(tea.KeyEnter))

	assert.Equal(t, ViewDetail, m.mode)
	assert.Equal(t, protocol.StageRefine, m.stages[m.detailStageIndex].Name)
	assert.Equal(t, FocusGate, m.detailFocus)
	assert.NotNil(t, cmd, "enter on gate row should produce fetch commands")
}

func TestUpdate_EnterOnStageRowOpensStageDetail(t *testing.T) {
	m := testModel()

	// Set refine completed with both stage and gate articles.
	m.stages[0].State = StateCompleted
	m.stages[0].MessageID = "<stage@honeycomb.local>"
	m.stages[0].GateMessageID = "<gate@honeycomb.local>"
	m.stages[0].GateState = GateApproved

	// Cursor is on stage row (row 0).
	assert.Equal(t, RowStage, m.rows[0].Kind)

	m, cmd := m.Update(specialKey(tea.KeyEnter))

	assert.Equal(t, ViewDetail, m.mode)
	assert.Equal(t, protocol.StageRefine, m.stages[m.detailStageIndex].Name)
	assert.Equal(t, FocusStage, m.detailFocus)
	assert.NotNil(t, cmd, "enter on stage row should produce fetch commands")
}

func TestUpdate_EnterOnGateRowWithoutArticleShowsEmptyState(t *testing.T) {
	m := testModel()

	// Refine is gated but no gate article yet.
	m.stages[0].State = StateGated
	m.stages[0].GateState = GateWaiting
	// No GateMessageID set — gate hasn't produced output yet.

	// Move to gate row.
	m.cursor = 1

	m, _ = m.Update(specialKey(tea.KeyEnter))

	assert.Equal(t, ViewDetail, m.mode)
	assert.Equal(t, FocusGate, m.detailFocus)
	assert.Equal(t, "No gate output yet", m.gateContent)
}

func TestUpdate_ArticleFetchedUpdatesCorrectPane(t *testing.T) {
	m := testModel()

	// Set up detail mode with a gated stage.
	m.mode = ViewDetail
	m.detailStageIndex = 0
	m.detailFocus = FocusStage
	m.stageContent = "Loading\u2026"
	m.gateContent = "Loading\u2026"

	// Stage article fetch arrives.
	m, _ = m.Update(ArticleFetchedMsg{
		Stage:   protocol.StageRefine,
		Article: protocol.Article{Body: "stage output body"},
		IsGate:  false,
	})
	assert.Contains(t, stripANSI(m.stageContent), "stage output body")

	// Gate article fetch arrives.
	m, _ = m.Update(ArticleFetchedMsg{
		Stage:   protocol.StageRefine,
		Article: protocol.Article{Body: "gate review body"},
		IsGate:  true,
	})
	assert.Contains(t, stripANSI(m.gateContent), "gate review body")
}

func TestUpdate_ArrowKeysSwitchDetailFocus(t *testing.T) {
	m := testModel()

	// Set up a gated stage in detail.
	m.mode = ViewDetail
	m.detailStageIndex = 0
	m.detailFocus = FocusStage
	m.stageContent = "stage body"
	m.gateContent = "gate body"

	// Right switches to gate.
	m, _ = m.Update(specialKey(tea.KeyRight))
	assert.Equal(t, FocusGate, m.detailFocus)

	// Left switches back to stage.
	m, _ = m.Update(specialKey(tea.KeyLeft))
	assert.Equal(t, FocusStage, m.detailFocus)

	// 'l' switches to gate.
	m, _ = m.Update(keyPress('l'))
	assert.Equal(t, FocusGate, m.detailFocus)

	// 'h' switches back to stage.
	m, _ = m.Update(keyPress('h'))
	assert.Equal(t, FocusStage, m.detailFocus)
}

func TestUpdate_ArrowKeysNoopForUngatedStage(t *testing.T) {
	m := testModel()

	// Set up an ungated stage (implement) in detail.
	m.mode = ViewDetail
	m.detailStageIndex = 2
	m.detailFocus = FocusStage

	// Right should be a no-op for ungated stages.
	m, _ = m.Update(specialKey(tea.KeyRight))
	assert.Equal(t, FocusStage, m.detailFocus)
}

// TestUpdate_TabIsIgnoredInDetailView pins the contract that Tab no longer
// toggles the stage/gate sub-tabs; the parent TUI owns Tab for global focus
// cycling, so pipeline.Update must let it bubble up untouched.
func TestUpdate_TabIsIgnoredInDetailView(t *testing.T) {
	m := testModel()

	// Set up a gated stage in detail so switchDetailFocus would otherwise apply.
	m.mode = ViewDetail
	m.detailStageIndex = 0
	m.detailFocus = FocusStage
	m.stageContent = "stage body"
	m.gateContent = "gate body"

	// Tab must not mutate detailFocus, regardless of starting side.
	m, _ = m.Update(specialKey(tea.KeyTab))
	assert.Equal(t, FocusStage, m.detailFocus, "Tab from Stage must not toggle focus")

	m.detailFocus = FocusGate
	m, _ = m.Update(specialKey(tea.KeyTab))
	assert.Equal(t, FocusGate, m.detailFocus, "Tab from Gate must not toggle focus")
}

// TestUpdate_ArrowKeysAreIdempotent verifies directed navigation: repeated
// presses in the same direction stay on the target tab rather than oscillating
// the way a toggle-style Tab binding would.
func TestUpdate_ArrowKeysAreIdempotent(t *testing.T) {
	m := testModel()

	m.mode = ViewDetail
	m.detailStageIndex = 0
	m.detailFocus = FocusStage
	m.stageContent = "stage body"
	m.gateContent = "gate body"

	// Right twice must land on Gate and stay there.
	m, _ = m.Update(specialKey(tea.KeyRight))
	assert.Equal(t, FocusGate, m.detailFocus)
	m, _ = m.Update(specialKey(tea.KeyRight))
	assert.Equal(t, FocusGate, m.detailFocus, "second Right must be a no-op on Gate")

	// Left twice must land on Stage and stay there.
	m, _ = m.Update(specialKey(tea.KeyLeft))
	assert.Equal(t, FocusStage, m.detailFocus)
	m, _ = m.Update(specialKey(tea.KeyLeft))
	assert.Equal(t, FocusStage, m.detailFocus, "second Left must be a no-op on Stage")
}

func TestUpdate_BrokerEventTracksGateMessageID(t *testing.T) {
	m := testModel()

	// Gate started with a gate message ID.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-1",
		GateMessageID: "<gate-start@honeycomb.local>",
		Timestamp:     time.Now(),
	}})
	assert.Equal(t, "<gate-start@honeycomb.local>", m.stages[0].GateMessageID)

	// Gate approved updates the gate message ID.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateApproved,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-1",
		GateMessageID: "<gate-approved@honeycomb.local>",
		Timestamp:     time.Now(),
	}})
	assert.Equal(t, "<gate-approved@honeycomb.local>", m.stages[0].GateMessageID)
}

func TestActiveGatedStage_ReturnsMetadataForWaitingManualGate(t *testing.T) {
	m := testModel()

	// No gate active yet — must report absent.
	_, ok := m.ActiveGatedStage()
	assert.False(t, ok, "no gated stage before any gate event")

	// Running + completed stages must not count — only a waiting manual gate.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		Timestamp: time.Now(),
	}})
	_, ok = m.ActiveGatedStage()
	assert.False(t, ok, "running stage is not a gated stage")

	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageCompleted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		MessageID: "<stage-result@honeycomb.local>",
		Timestamp: time.Now(),
	}})
	_, ok = m.ActiveGatedStage()
	assert.False(t, ok, "completed stage without a gate is not gated")

	// Manual gate starts — now ActiveGatedStage should return the refine
	// stage with the gate and stage message IDs populated so the /changes
	// handler can thread the feedback article correctly.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-1",
		GateMode:      "manual",
		GateMessageID: "<gate-slot@honeycomb.local>",
		Timestamp:     time.Now(),
	}})
	s, ok := m.ActiveGatedStage()
	require.True(t, ok, "manual gate waiting should be reported as active")
	assert.Equal(t, protocol.StageRefine, s.Name)
	assert.Equal(t, "<gate-slot@honeycomb.local>", s.GateMessageID,
		"pre-generated gate slot must be surfaced so /changes can post into it")
	assert.Equal(t, "<stage-result@honeycomb.local>", s.MessageID,
		"stage result message-id must be surfaced so /changes can thread under it")

	// Rejection flips GateState away from waiting — lookup should stop
	// returning the stage even though StateGated is retained.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventGateRejected,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		Timestamp: time.Now(),
	}})
	_, ok = m.ActiveGatedStage()
	assert.False(t, ok, "a rejected gate is no longer awaiting a decision")
}

func TestActiveGatedStage_IgnoresAutomatedGates(t *testing.T) {
	// Only manual gates wait on human input; /changes must not short-circuit
	// an automated gate that's in flight, so ActiveGatedStage must require
	// GateMode=="manual" regardless of waiting state.
	m := testModel()
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventGateStarted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		GateMode:  "", // default/automated
		Timestamp: time.Now(),
	}})
	_, ok := m.ActiveGatedStage()
	assert.False(t, ok, "automated gate must not be reported as active for /changes")
}

func TestBuildRows_MatchesPipelineConfig(t *testing.T) {
	m := testModel()

	// testConfig: refine(gated), analyze(gated), implement(ungated)
	// Expected: stage, gate, stage, gate, stage = 5 rows.
	require.Len(t, m.rows, 5)

	// Verify row structure maps correctly to stages.
	expected := []struct {
		kind       RowKind
		stageIndex int
		stageName  protocol.Stage
	}{
		{RowStage, 0, protocol.StageRefine},
		{RowGate, 0, protocol.StageRefine},
		{RowStage, 1, protocol.StageAnalyze},
		{RowGate, 1, protocol.StageAnalyze},
		{RowStage, 2, protocol.StageImplement},
	}

	for i, exp := range expected {
		assert.Equal(t, exp.kind, m.rows[i].Kind, "row %d kind", i)
		assert.Equal(t, exp.stageIndex, m.rows[i].StageIndex, "row %d stage index", i)
		assert.Equal(t, exp.stageName, m.stages[m.rows[i].StageIndex].Name, "row %d stage name", i)
	}
}

func TestBuildRows_UngatedOnlyPipeline(t *testing.T) {
	cfg := engine.PipelineConfig{
		Name:  "no-gates",
		Entry: protocol.StageRefine,
		Order: []protocol.Stage{
			protocol.StageRefine,
			protocol.StageImplement,
		},
		Stages: map[protocol.Stage]engine.StageConfig{
			protocol.StageRefine:    {Description: "Refine"},
			protocol.StageImplement: {Description: "Implement"},
		},
	}
	obs := broker.NewObserver(64)
	m := New(cfg, "run-1", "ticket-1", "localhost:119", obs)

	// No gates → one row per stage.
	require.Len(t, m.rows, 2)
	assert.Equal(t, RowStage, m.rows[0].Kind)
	assert.Equal(t, RowStage, m.rows[1].Kind)
}

func TestEnterDetail_GatedStageFetchesBothArticles(t *testing.T) {
	m := testModel()

	// Set refine completed with both stage and gate articles.
	m.stages[0].State = StateCompleted
	m.stages[0].MessageID = "<stage@honeycomb.local>"
	m.stages[0].GateMessageID = "<gate@honeycomb.local>"
	m.stages[0].GateState = GateApproved

	// Enter on stage row (row 0).
	m, cmd := m.Update(specialKey(tea.KeyEnter))

	require.Equal(t, ViewDetail, m.mode)
	assert.Equal(t, FocusStage, m.detailFocus)
	assert.Equal(t, "Loading\u2026", m.stageContent, "stage pane should show loading")
	assert.Equal(t, "Loading\u2026", m.gateContent, "gate pane should also show loading")
	assert.NotNil(t, cmd, "should produce batched fetch commands for both articles")
}

func TestEnterDetail_GatedStageNoArticlesShowsWaitingState(t *testing.T) {
	m := testModel()

	// Gated stage with no articles at all.
	m.stages[0].State = StateGated
	m.stages[0].GateState = GateWaiting
	// No MessageID, no GateMessageID.

	// Enter on stage row.
	m, cmd := m.Update(specialKey(tea.KeyEnter))

	assert.Equal(t, ViewDetail, m.mode)
	assert.Equal(t, FocusStage, m.detailFocus)
	assert.Equal(t, "", m.stageContent, "no stage content yet")
	assert.Equal(t, "No gate output yet", m.gateContent, "gate shows waiting message")
	assert.Nil(t, cmd, "no articles to fetch")
}

func TestEnterDetail_UngatedPendingStageBlocked(t *testing.T) {
	m := testModel()

	// Move cursor to implement (ungated, pending, no MessageID).
	m.cursor = 4 // row 4 = implement stage
	assert.Equal(t, RowStage, m.rows[4].Kind)

	m, cmd := m.Update(specialKey(tea.KeyEnter))

	assert.Equal(t, ViewOverview, m.mode, "should not enter detail for pending ungated stage")
	assert.Nil(t, cmd)
}

func TestArticleFetched_StaleForDifferentStage(t *testing.T) {
	m := testModel()

	// Set up detail mode for refine iteration 1.
	m.stages[0].MessageID = "<refine-1@honeycomb.local>"
	m.mode = ViewDetail
	m.detailStageIndex = 0
	m.detailFocus = FocusStage
	m.stageContent = "Loading\u2026"

	// Article arrives for a different stage/iteration.
	m, cmd := m.Update(ArticleFetchedMsg{
		Stage:     protocol.StageAnalyze,
		MessageID: "<analyze-1@honeycomb.local>",
		Article:   protocol.Article{Body: "wrong stage body"},
		IsGate:    false,
	})

	assert.Equal(t, "Loading\u2026", m.stageContent, "stale fetch should be ignored")
	assert.Nil(t, cmd)
}

func TestArticleFetched_IgnoredInOverviewMode(t *testing.T) {
	m := testModel()

	// Not in detail mode.
	assert.Equal(t, ViewOverview, m.mode)

	m, cmd := m.Update(ArticleFetchedMsg{
		Stage:     protocol.StageRefine,
		MessageID: "<refine-1@honeycomb.local>",
		Article:   protocol.Article{Body: "some body"},
		IsGate:    false,
	})

	// Should be silently ignored.
	assert.Equal(t, "", m.stageContent)
	assert.Nil(t, cmd)
}

func TestArticleFetched_UpdatesNonFocusedPane(t *testing.T) {
	m := testModel()

	// Detail mode focused on stage pane.
	m.stages[0].MessageID = "<refine-1@honeycomb.local>"
	m.stages[0].GateMessageID = "<refine-1-gate@honeycomb.local>"
	m.mode = ViewDetail
	m.detailStageIndex = 0
	m.detailFocus = FocusStage
	m.stageContent = "Loading\u2026"
	m.gateContent = "Loading\u2026"

	// Gate article arrives while focused on stage.
	m, _ = m.Update(ArticleFetchedMsg{
		Stage:     protocol.StageRefine,
		MessageID: "<refine-1-gate@honeycomb.local>",
		Article:   protocol.Article{Body: "gate review body"},
		IsGate:    true,
	})

	assert.Contains(t, stripANSI(m.gateContent), "gate review body", "gate content should be stored")
	// Viewport should NOT be updated since we're focused on stage.
	// (We can't easily assert viewport content, but we verify the content is stored
	// for when the user tabs.)

	// Now stage article arrives.
	m, _ = m.Update(ArticleFetchedMsg{
		Stage:     protocol.StageRefine,
		MessageID: "<refine-1@honeycomb.local>",
		Article:   protocol.Article{Body: "stage output body"},
		IsGate:    false,
	})

	assert.Contains(t, stripANSI(m.stageContent), "stage output body", "stage content should be stored")
	// Since we're focused on stage, viewport SHOULD be updated.
}

func TestArticleFetched_ErrorSetsErrorContent(t *testing.T) {
	m := testModel()

	m.stages[0].MessageID = "<refine-1@honeycomb.local>"
	m.stages[0].GateMessageID = "<refine-1-gate@honeycomb.local>"
	m.mode = ViewDetail
	m.detailStageIndex = 0
	m.detailFocus = FocusStage

	// Stage fetch fails.
	m, _ = m.Update(ArticleFetchedMsg{
		Stage:     protocol.StageRefine,
		MessageID: "<refine-1@honeycomb.local>",
		Err:       fmt.Errorf("connection refused"),
		IsGate:    false,
	})
	assert.Equal(t, "Error: connection refused", m.stageContent)

	// Gate fetch fails.
	m.detailFocus = FocusGate
	m, _ = m.Update(ArticleFetchedMsg{
		Stage:     protocol.StageRefine,
		MessageID: "<refine-1-gate@honeycomb.local>",
		Err:       fmt.Errorf("timeout"),
		IsGate:    true,
	})
	assert.Equal(t, "Error: timeout", m.gateContent)
}

func TestArrowKeys_ContentPersistence(t *testing.T) {
	m := testModel()

	// Set up detail with both panes populated.
	m.mode = ViewDetail
	m.detailStageIndex = 0
	m.detailFocus = FocusStage
	m.stageContent = "stage body"
	m.gateContent = "gate body"

	// Right to gate.
	m, _ = m.Update(specialKey(tea.KeyRight))
	assert.Equal(t, FocusGate, m.detailFocus)
	assert.Equal(t, "stage body", m.stageContent, "stage content should persist")
	assert.Equal(t, "gate body", m.gateContent, "gate content should persist")

	// Left back to stage.
	m, _ = m.Update(specialKey(tea.KeyLeft))
	assert.Equal(t, FocusStage, m.detailFocus)
	assert.Equal(t, "stage body", m.stageContent, "stage content should still persist")
	assert.Equal(t, "gate body", m.gateContent, "gate content should still persist")
}

func TestDetailFocus_DoesNotLeakBetweenStages(t *testing.T) {
	m := testModel()

	// Enter a gated stage's gate row.
	m.stages[0].State = StateCompleted
	m.stages[0].MessageID = "<stage@honeycomb.local>"
	m.stages[0].GateMessageID = "<gate@honeycomb.local>"
	m.stages[0].GateState = GateApproved

	m.cursor = 1 // gate row for refine
	m, _ = m.Update(specialKey(tea.KeyEnter))
	assert.Equal(t, FocusGate, m.detailFocus)

	// Esc back to overview.
	m, _ = m.Update(specialKey(tea.KeyEscape))
	assert.Equal(t, ViewOverview, m.mode)

	// Enter a different stage (analyze, stage row) that also has a gate.
	m.stages[1].State = StateCompleted
	m.stages[1].MessageID = "<analyze@honeycomb.local>"
	m.stages[1].GateMessageID = "<analyze-gate@honeycomb.local>"
	m.stages[1].GateState = GateApproved

	m.cursor = 2 // analyze stage row
	m, _ = m.Update(specialKey(tea.KeyEnter))
	assert.Equal(t, ViewDetail, m.mode)
	assert.Equal(t, protocol.StageAnalyze, m.stages[m.detailStageIndex].Name)
	assert.Equal(t, FocusStage, m.detailFocus, "focus should reset to stage, not leak gate focus from previous detail")
}

func TestEnterDetail_OnlyStageArticle(t *testing.T) {
	m := testModel()

	// Gated stage with only a stage article (gate hasn't produced output yet).
	m.stages[0].State = StateCompleted
	m.stages[0].MessageID = "<stage@honeycomb.local>"
	// No GateMessageID.

	m, cmd := m.Update(specialKey(tea.KeyEnter))

	assert.Equal(t, ViewDetail, m.mode)
	assert.Equal(t, "Loading\u2026", m.stageContent)
	assert.Equal(t, "No gate output yet", m.gateContent, "gate with no article shows waiting")
	assert.NotNil(t, cmd, "should fetch stage article")
}

func TestEnterDetail_OnlyGateArticle(t *testing.T) {
	m := testModel()

	// Gated stage with only a gate article (stage article missing).
	m.stages[0].State = StateGated
	m.stages[0].GateState = GateWaiting
	m.stages[0].GateMessageID = "<gate@honeycomb.local>"
	// No MessageID.

	// Enter on gate row.
	m.cursor = 1
	m, cmd := m.Update(specialKey(tea.KeyEnter))

	assert.Equal(t, ViewDetail, m.mode)
	assert.Equal(t, FocusGate, m.detailFocus)
	assert.Equal(t, "", m.stageContent, "no stage article available")
	assert.Equal(t, "Loading\u2026", m.gateContent, "gate article should be fetching")
	assert.NotNil(t, cmd, "should fetch gate article")
}

func TestGateMessageID_UpdatedOnRetry(t *testing.T) {
	m := testModel()

	// Gate starts with initial article.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-1",
		GateMessageID: "<gate-v1@honeycomb.local>",
		Timestamp:     time.Now(),
	}})
	assert.Equal(t, "<gate-v1@honeycomb.local>", m.stages[0].GateMessageID)

	// Gate rejected.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateRejected,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-1",
		GateMessageID: "<gate-v1-rejected@honeycomb.local>",
		Timestamp:     time.Now(),
	}})
	assert.Equal(t, "<gate-v1-rejected@honeycomb.local>", m.stages[0].GateMessageID)

	// Stage retried, new gate started with new article.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:          broker.EventGateStarted,
		Stage:         protocol.StageRefine,
		TicketID:      "ticket-1",
		GateMessageID: "<gate-v2@honeycomb.local>",
		Timestamp:     time.Now(),
	}})
	assert.Equal(t, "<gate-v2@honeycomb.local>", m.stages[0].GateMessageID,
		"GateMessageID should update on retry")
}

func TestUpdate_SpinnerTickAdvancesFrame(t *testing.T) {
	m := testModel()

	// No running stages — spinner tick should stop (return nil cmd)
	// and clear spinnerActive.
	m.spinnerActive = true
	m, cmd := m.Update(SpinnerTickMsg{Time: time.Now()})
	assert.Nil(t, cmd, "spinner should stop when no stages are running")
	assert.Equal(t, 0, m.spinner, "spinner should not advance when no stages are running")
	assert.False(t, m.spinnerActive, "spinnerActive should be cleared when no stages are running")

	// Set a stage to running — spinner should advance and re-dispatch.
	m.stages[0].State = StateRunning
	m.stages[0].StartedAt = time.Now()
	m.spinnerActive = true // simulate that it was started by BrokerEvent

	m, cmd = m.Update(SpinnerTickMsg{Time: time.Now()})
	assert.NotNil(t, cmd, "spinner should re-dispatch when stages are running")
	assert.Equal(t, 1, m.spinner, "spinner should advance to frame 1")

	// Advance through all frames to verify wrapping.
	for i := 2; i <= len(brailleFrames); i++ {
		m, _ = m.Update(SpinnerTickMsg{Time: time.Now()})
		assert.Equal(t, i%len(brailleFrames), m.spinner, "spinner frame should wrap at %d", i)
	}
}

func TestUpdate_SpinnerNoDuplicateTickLoops(t *testing.T) {
	m := testModel()

	// Simulate Init: should NOT start a spinner tick.
	initCmd := m.Init()
	assert.NotNil(t, initCmd, "Init should return commands")
	assert.False(t, m.spinnerActive, "Init should not activate the spinner")

	// Stage starts running via broker event.
	m, cmd := m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		TaskID:    "task-1",
		Timestamp: time.Now(),
	}})
	assert.True(t, m.spinnerActive, "spinnerActive should be set after EventStageStarted")
	assert.NotNil(t, cmd, "should return commands including spinner tick")

	// Another EventStageStarted for a different stage while spinner is already
	// active should NOT add a second spinner tick loop.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageAnalyze,
		TicketID:  "ticket-1",
		TaskID:    "task-2",
		Timestamp: time.Now(),
	}})
	assert.True(t, m.spinnerActive, "spinnerActive should remain true")

	// TickMsg should NOT start a spinner tick (spinner manages itself).
	prevSpinner := m.spinner
	m, cmd = m.Update(TickMsg{Time: time.Now()})
	// The tick command should only be the 1-second timer, not a spinner.
	assert.NotNil(t, cmd)
	assert.Equal(t, prevSpinner, m.spinner, "TickMsg should not advance spinner frame")

	// SpinnerTickMsg with running stages: advances and reschedules.
	m, cmd = m.Update(SpinnerTickMsg{Time: time.Now()})
	assert.NotNil(t, cmd, "spinner should reschedule while stages run")
	assert.Equal(t, prevSpinner+1, m.spinner, "spinner should advance by 1")

	// All stages complete — spinner stops on next tick.
	m.stages[0].State = StateCompleted
	m.stages[1].State = StateCompleted
	m, cmd = m.Update(SpinnerTickMsg{Time: time.Now()})
	assert.Nil(t, cmd, "spinner should stop when no stages are running")
	assert.False(t, m.spinnerActive, "spinnerActive should be cleared")
}

func TestView_OverviewSnapshot(t *testing.T) {
	m := testModel()
	m.width = 60
	m.height = 20

	// Set mixed stage states.
	m.stages[0].State = StateCompleted
	m.stages[0].Elapsed = 12 * time.Second
	m.stages[1].State = StateRunning
	m.stages[1].StartedAt = time.Now().Add(-5 * time.Second)
	m.stages[1].Elapsed = 5 * time.Second
	// Stage 2 remains pending.

	// Set spinner to frame 3 for deterministic output.
	m.spinner = 3

	view := m.View()
	plain := stripANSI(view)

	// Completion ratio present in header.
	assert.Contains(t, plain, "[1/3 stages done]",
		"overview should show completion ratio")

	// Spinner character present for running stage.
	assert.Contains(t, view, brailleFrames[3],
		"running stage should display the current Braille spinner frame")

	// Separators present between cards.
	assert.Contains(t, plain, "───",
		"overview should contain horizontal separators between cards")

	// Stage names present.
	assert.Contains(t, plain, "refine")
	assert.Contains(t, plain, "analyze")
	assert.Contains(t, plain, "implement")
}

func TestSetFocus_TogglesFocusedState(t *testing.T) {
	m := testModel()
	assert.False(t, m.Focused(), "pipeline panel should start unfocused")

	m = m.SetFocus(true)
	assert.True(t, m.Focused(), "SetFocus(true) should set focused flag")

	m = m.SetFocus(false)
	assert.False(t, m.Focused(), "SetFocus(false) should clear focused flag")
}

// TestSetDimmed_TracksState verifies the dim flag flips on SetDimmed and
// that the Dimmed() getter reflects the change. Kept thin because the
// flag is a pure rendering cue with no side effects on stage state.
func TestSetDimmed_TracksState(t *testing.T) {
	m := testModel()
	assert.False(t, m.Dimmed(), "new pipeline model defaults to not dimmed")

	m = m.SetDimmed(true)
	assert.True(t, m.Dimmed())

	m = m.SetDimmed(false)
	assert.False(t, m.Dimmed())
}

// TestBorderStyle_FocusTrumpsDim guards the workspace trio precedence
// inside the pipeline's borderStyle helper: focused panels never read as
// dimmed chrome, dim only applies while unfocused, and the fallback is
// the muted border. We inspect the returned lipgloss.Style's top-border
// foreground since the package-level style vars are distinct instances.
func TestBorderStyle_FocusTrumpsDim(t *testing.T) {
	m := testModel()

	focused := m.SetFocus(true).SetDimmed(false).borderStyle()
	focusedAndDimmed := m.SetFocus(true).SetDimmed(true).borderStyle()
	dimmed := m.SetFocus(false).SetDimmed(true).borderStyle()
	normal := m.SetFocus(false).SetDimmed(false).borderStyle()

	// Focus trumps dim — both focused cases produce the same top-border
	// foreground color so the active input target stays anchored even
	// when an overlay would otherwise push it into dim territory.
	assert.Equal(t,
		focused.GetBorderTopForeground(),
		focusedAndDimmed.GetBorderTopForeground(),
		"focus must trump dim so the active input never reads as inactive chrome",
	)

	// The three trio states must use three distinct border colors; if
	// any two match then the visual contract has collapsed.
	assert.NotEqual(t,
		focused.GetBorderTopForeground(),
		dimmed.GetBorderTopForeground(),
		"focused and dimmed borders must differ",
	)
	assert.NotEqual(t,
		focused.GetBorderTopForeground(),
		normal.GetBorderTopForeground(),
		"focused and normal borders must differ",
	)
	assert.NotEqual(t,
		dimmed.GetBorderTopForeground(),
		normal.GetBorderTopForeground(),
		"dimmed and normal borders must differ",
	)
}

// TestPadSelectionLine_FillsInnerWidth verifies the pad-and-style helper
// extends the supplied row to exactly the inner width so the highlight
// bar spans the full row rather than terminating mid-line. The assertion
// uses lipgloss.Width so the embedded ANSI escape codes (from the dot
// leader / status glyph styles and the outer StageSelectedStyle) aren't
// counted against the visible budget — the plan called out ANSI-aware
// measurement as a risk area for this exact helper.
func TestPadSelectionLine_FillsInnerWidth(t *testing.T) {
	style.Init()

	// Plain payload narrower than the panel: the helper must pad to
	// reach innerWidth and wrap with the selection style.
	const innerWidth = 40
	out := padSelectionLine("> refine", innerWidth)
	assert.Equal(t, innerWidth, lipgloss.Width(out),
		"padded selection line must fill the full inner width")

	// Styled payload: even with inner ANSI escape codes the visible
	// width must still be exactly innerWidth. A dot-leader style
	// (StagePendingStyle) is injected to stand in for the real row
	// layout's embedded colors.
	stylish := "  " + style.StagePendingStyle.Render("⦿") + " analyze"
	out = padSelectionLine(stylish, innerWidth)
	assert.Equal(t, innerWidth, lipgloss.Width(out),
		"padded selection line with ANSI escapes must still fill inner width")

	// Over-wide payload: the helper must not trim content. Visible
	// width falls out to whatever the payload already occupies so the
	// selection stays readable on pathologically narrow panels instead
	// of collapsing to a single styled character.
	over := "> a very long stage name that blows past the budget"
	out = padSelectionLine(over, 10)
	assert.Equal(t, lipgloss.Width(over), lipgloss.Width(out),
		"helper must not truncate payloads wider than innerWidth")
}

// TestRenderOverview_SelectedRowFillsHighlightBar anchors the routing
// contract that Copilot pushed back on: the cursor row in the overview
// must be rendered through padSelectionLine so the Accent highlight
// bar actually covers the full row. A plain "strip ANSI and measure
// line width" test is not sufficient — the outer lipgloss panel
// already pads every row to the panel width with unstyled spaces, so
// stripped width is innerWidth whether padSelectionLine is applied or
// not. The distinguishing signal is in the raw bytes: when
// padSelectionLine pads the content to innerWidth before wrapping
// with StageSelectedStyle, the outer SGR reset ends up immediately
// before the right-border column; when the selection is merely
// StageSelectedStyle.Render(line), the outer reset ends early and the
// panel pads afterwards with plain (unstyled) spaces.
//
// Concretely: in the cursor row's raw bytes, the byte sequence
// "<reset><border-SGR>│" must appear (the outer reset snaps against
// the border). We identify the outer reset uniquely by looking for
// the literal trailing-space-plus-reset pattern that padSelectionLine
// emits once the content is fully padded — `" " + sgrClose`.
// StageSelectedStyle.Render("…refine") without padding would end
// ".refine<reset>" (no trailing space before the outer reset), so the
// pattern is a faithful signature of the padding having been applied.
func TestRenderOverview_SelectedRowFillsHighlightBar(t *testing.T) {
	style.Init()

	m := testModel().SetSize(60, 20)
	m.cursor = 0

	raw := m.View()

	// Unwrap the deterministic SGR close that StageSelectedStyle emits
	// in the current lipgloss version so the pattern we search for
	// doesn't bake in a specific reset byte sequence.
	wrapped := style.StageSelectedStyle.Render("x")
	sgrClose := wrapped[strings.IndexByte(wrapped, 'x')+1:]
	require.NotEmpty(t, sgrClose, "StageSelectedStyle must emit a closing SGR")

	// A trailing space immediately before the outer close proves the
	// selected content was padded out to the row edge before wrapping
	// — padSelectionLine's signature. Without the pad, the reset
	// lands right after "refine" (no preceding space), and the
	// unstyled trailing spaces added by the outer panel would sit
	// *after* the close instead of inside it.
	signature := " " + sgrClose
	assert.Contains(t, raw, signature,
		"cursor row must end its StageSelectedStyle wrap with a padded space — "+
			"if padSelectionLine is removed, the wrap collapses to the stage-name length "+
			"and the highlight bar terminates mid-row")

	// Moving the cursor to another row must shift which row carries
	// the selection styling, guarding against a regression where the
	// selection is statically hard-coded to row 0.
	m.cursor = 1
	assert.NotEqual(t, raw, m.View(),
		"moving the cursor must change the rendered bytes — selection styling is cursor-driven")
}

func TestFormatDuration(t *testing.T) {
	tests := []struct {
		d    time.Duration
		want string
	}{
		{0, ""},
		{5 * time.Second, "0:05"},
		{30 * time.Second, "0:30"},
		{65 * time.Second, "1:05"},
		{3661 * time.Second, "1:01:01"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			got := formatDuration(tt.d)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestUpdate_BrokerEventHandlesIterations(t *testing.T) {
	m := testModel() // Initial stages: refine(gate), analyze(gate), implement

	// 1. First iteration of refine starts.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		Timestamp: time.Now(),
	}})

	// Should still have 3 stages, but the first one is running.
	require.Len(t, m.stages, 3)
	assert.Equal(t, StateRunning, m.stages[0].State)
	require.Len(t, m.rows, 5)

	// 2. Refine completes and is gated.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageCompleted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventGateStarted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		Timestamp: time.Now(),
	}})
	assert.Equal(t, StateGated, m.stages[0].State)

	// 3. Gate is rejected, causing a retry (Iteration 2).
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:       broker.EventGateRejected,
		Stage:      protocol.StageRefine,
		TicketID:   "ticket-1",
		RetryCount: 1, // Second iteration
		Timestamp:  time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:       broker.EventStageStarted,
		Stage:      protocol.StageRefine,
		TicketID:   "ticket-1",
		RetryCount: 1,
		Timestamp:  time.Now(),
	}})

	// NOW we should have a NEW stage entry for the second iteration.
	// Expected stages: Refine(1, Completed/Failed), Refine(2, Running), Analyze(Pending), Implement(Pending)
	// Actually, the previous iteration might be marked Gated/Rejected.
	require.Len(t, m.stages, 4, "should have added a new stage for the retry")
	assert.Equal(t, protocol.StageRefine, m.stages[0].Name)
	assert.Equal(t, GateRejected, m.stages[0].GateState)

	assert.Equal(t, protocol.StageRefine, m.stages[1].Name)
	assert.Equal(t, StateRunning, m.stages[1].State)

	assert.Equal(t, protocol.StageAnalyze, m.stages[2].Name)
	assert.Equal(t, protocol.StageImplement, m.stages[3].Name)

	// Rows should also have increased.
	// Refine(1) + Gate, Refine(2) + Gate, Analyze + Gate, Implement = 7 rows.
	require.Len(t, m.rows, 7)
}

func TestView_RendersIterationNumbers(t *testing.T) {
	m := testModel()
	m.width = 60
	m.height = 20

	// Simulate two iterations of refine.
	// Iteration 1 (Rejected)
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageRefine,
		Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventGateRejected,
		Stage:     protocol.StageRefine,
		Timestamp: time.Now(),
	}})

	// Iteration 2 (Running)
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:       broker.EventStageStarted,
		Stage:      protocol.StageRefine,
		RetryCount: 1,
		Timestamp:  time.Now(),
	}})

	view := m.View()
	plain := stripANSI(view)

	// Should show "refine (1)" and "refine (2)".
	assert.Contains(t, plain, "refine (1)")
	assert.Contains(t, plain, "refine (2)")

	// Analyze should still be "analyze" (only one iteration).
	assert.Contains(t, plain, "analyze")
	assert.NotContains(t, plain, "analyze (1)")
}

func TestUpdate_BrokerEventHandlesLoops(t *testing.T) {
	m := testModel() // Initial: refine, analyze, implement

	// 1. Refine starts.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageRefine,
		Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageCompleted,
		Stage:     protocol.StageRefine,
		Timestamp: time.Now(),
	}})

	// 2. Analyze starts.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageAnalyze,
		Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageCompleted,
		Stage:     protocol.StageAnalyze,
		Timestamp: time.Now(),
	}})

	// 3. Routing sends back to Refine.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:       broker.EventStageStarted,
		Stage:      protocol.StageRefine,
		RetryCount: 1,
		Timestamp:  time.Now(),
	}})

	// Stages should be: Refine(1), Analyze(1), Refine(2), Analyze(Pending), Implement(Pending)
	require.Len(t, m.stages, 5)
	assert.Equal(t, protocol.StageRefine, m.stages[0].Name)
	assert.Equal(t, protocol.StageAnalyze, m.stages[1].Name)
	assert.Equal(t, protocol.StageRefine, m.stages[2].Name)
	assert.Equal(t, StateRunning, m.stages[2].State)
	assert.Equal(t, protocol.StageAnalyze, m.stages[3].Name)
	assert.Equal(t, StatePending, m.stages[3].State)
	assert.Equal(t, protocol.StageImplement, m.stages[4].Name)
}

// TestUpdate_BrokerEventIgnoresUnknownStage is a regression test for a nil
// dereference panic that occurred when EventStageStarted arrived for a stage
// not present in the pipeline config. The old Update path guarded unknown
// stages via an m.stageIdx lookup miss; the iteration-aware rewrite must
// preserve that safety for EventStageStarted events too — including leaving
// the existing stage plan untouched when rejecting the event.
func TestUpdate_BrokerEventIgnoresUnknownStage(t *testing.T) {
	m := testModel() // refine, analyze, implement — all pending

	// Snapshot the pre-event state for post-event comparison.
	preStages := append([]StageInfo(nil), m.stages...)
	preRows := append([]Row(nil), m.rows...)

	// Out-of-config stage — must not panic and must not mutate state.
	unknown := protocol.Stage("ghost-stage")
	require.NotPanics(t, func() {
		m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
			Type:      broker.EventStageStarted,
			Stage:     unknown,
			TicketID:  "ticket-1",
			Timestamp: time.Now(),
		}})
	})

	// Unknown stage must not be inserted, pending placeholders must remain,
	// and stageIdx must not grow a ghost entry.
	assert.Equal(t, preStages, m.stages, "stages must not change for unknown EventStageStarted")
	assert.Equal(t, preRows, m.rows, "rows must not change for unknown EventStageStarted")
	_, ok := m.stageIdx[unknown]
	assert.False(t, ok, "stageIdx must not gain an entry for an unknown stage")

	// Subsequent valid events must still progress normally — proves the
	// reject path didn't leave the model in a corrupted state.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventStageStarted,
		Stage:     protocol.StageRefine,
		TicketID:  "ticket-1",
		Timestamp: time.Now(),
	}})
	require.Len(t, m.stages, 3)
	assert.Equal(t, StateRunning, m.stages[0].State)
}

// TestFinished_AfterRejectedGateRetryCompletes is a regression test for the
// correctness failure flagged by the Review stage on the prior implement pass.
// Before the fix, EventGateRejected left the old iteration in StateGated, and
// findOrInsertStage appended a fresh retry row above the pending placeholders
// while preserving the stale StateGated row. Finished() then short-circuited
// on the historical StateGated entry and returned false forever — the TUI
// could never dismiss a pipeline whose gate was rejected, even after the
// retry succeeded all the way through to the terminal stage.
//
// The fix is in Finished(): a StateGated stage is only "active" when its
// GateState is still GateWaiting. A rejected gate is terminal for that
// iteration, matching the discriminator already used by ManualGateActive and
// ActiveGatedStage. This test drives the full retry flow end-to-end and
// asserts the terminal condition so the regression can't slip back in.
func TestFinished_AfterRejectedGateRetryCompletes(t *testing.T) {
	m := testModel() // refine(gate) → analyze(gate) → implement

	// 1. Refine runs, completes, gate opens.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventGateStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", GateMode: "manual", Timestamp: time.Now(),
	}})
	require.False(t, m.Finished(), "gate waiting must block Finished")

	// 2. Gate is rejected. The iteration stays in StateGated (intentional —
	//    preserves the historical row), but Finished() must not treat it as
	//    active once the gate is no longer waiting. Sanity-check that
	//    behaviour in isolation before the retry inserts a new row.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventGateRejected, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})
	require.Equal(t, StateGated, m.stages[0].State,
		"rejected iteration is preserved in StateGated for the overview row")
	require.Equal(t, GateRejected, m.stages[0].GateState)

	// 3. Retry iteration of refine runs, completes, gate approves.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", RetryCount: 1, Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", RetryCount: 1, Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventGateStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", GateMode: "manual", Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventGateApproved, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})

	// 4. Analyze runs + completes + gate approves.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageAnalyze,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageAnalyze,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventGateStarted, Stage: protocol.StageAnalyze,
		TicketID: "ticket-1", GateMode: "manual", Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventGateApproved, Stage: protocol.StageAnalyze,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})

	// 5. Implement runs and completes.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageImplement,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageImplement,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})

	// The rejected iteration must still be present in the history log so
	// the user can drill back into it, but Finished() must return true so
	// Esc can dismiss the panel.
	var rejectedFound bool
	for _, s := range m.stages {
		if s.State == StateGated && s.GateState == GateRejected {
			rejectedFound = true
			break
		}
	}
	assert.True(t, rejectedFound,
		"rejected-gate iteration should persist as a historical row")
	assert.True(t, m.Finished(),
		"Finished() must return true once no stage is running and no gate is waiting, "+
			"even if a prior iteration is retained in StateGated with GateRejected")
}

// TestLoopBack_PreservesDetailOnSurvivingPendingStage regression-tests the
// stale-index hazard flagged by the prior review. Before the fix, entering
// detail on a pending gated row anchored m.detailStageIndex to a slice slot
// that findOrInsertStage was free to prune or slide out from under — the
// next render/fetch would index into the rewritten slice and surface the
// wrong stage (or panic at the edge case). This test covers the common
// loop-back shape where the viewed pending placeholder survives: the
// rewrite restores (analyze, Iteration=0) at a new index, and the detail
// view must follow it there instead of pointing at whatever stage slid
// into the old slot.
func TestLoopBack_PreservesDetailOnSurvivingPendingStage(t *testing.T) {
	m := testModel() // refine(gate), analyze(gate), implement

	// 1. Refine runs + completes so the pending head of the plan is
	//    analyze — the row the user will drill into.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: time.Now(),
	}})

	// 2. Enter detail on the analyze stage row (pending gated). The
	//    enterDetail guard lets HasGate rows through even without content
	//    so this is a real user-reachable configuration.
	m.cursor = 2 // row index for analyze (stage row follows refine+gate pair)
	require.Equal(t, RowStage, m.rows[m.cursor].Kind)
	require.Equal(t, protocol.StageAnalyze, m.stages[m.rows[m.cursor].StageIndex].Name)
	m, _ = m.Update(specialKey(tea.KeyEnter))
	require.Equal(t, ViewDetail, m.mode, "pending gated row should be drillable")
	require.Equal(t, protocol.StageAnalyze, m.stages[m.detailStageIndex].Name)

	// 3. Loop-back: routing sends refine a fresh iteration. This drives
	//    findOrInsertStage down the pruning path and rewrites m.stages.
	//    The test must not panic here — the pre-fix render/fetch code
	//    could index m.detailStageIndex into a stale slice.
	require.NotPanics(t, func() {
		m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
			Type: broker.EventStageStarted, Stage: protocol.StageRefine,
			TicketID: "ticket-1", RetryCount: 1, Timestamp: time.Now(),
		}})
	})

	// 4. The detail view must still point at the analyze pending
	//    placeholder — at its new index in the rewritten list, not at
	//    whatever stage now sits in the old slot.
	require.Equal(t, ViewDetail, m.mode, "detail must survive a loop-back that does not consume the viewed stage")
	require.Less(t, m.detailStageIndex, len(m.stages),
		"detailStageIndex must stay in bounds after findOrInsertStage rewrites m.stages")
	si := m.stages[m.detailStageIndex]
	assert.Equal(t, protocol.StageAnalyze, si.Name,
		"detail must follow the conceptual analyze row after the rewrite, not slide onto a different stage")
	assert.Equal(t, StatePending, si.State,
		"the analyze placeholder is restored as pending in the new plan")

	// 5. renderDetail must execute cleanly against the repaired index —
	//    mirrors what the render loop does every frame.
	m = m.SetSize(60, 20)
	require.NotPanics(t, func() {
		_ = m.View()
	})
}

// TestLoopBack_ResetsDetailWhenViewedStageIsPruned covers the panic shape
// called out by the reviewer: the viewed pending placeholder is consumed
// by the loop-back target, and the rewritten m.stages can be shorter than
// the old detailStageIndex. Without the repair step in findOrInsertStage,
// the next render or ArticleFetchedMsg would dereference past the slice.
// After the fix, detail mode must fall back to the overview cleanly.
func TestLoopBack_ResetsDetailWhenViewedStageIsPruned(t *testing.T) {
	m := testModel() // refine(gate), analyze(gate), implement — all pending

	// Enter detail on the analyze pending-gated row. detailStageIndex = 1,
	// cursor on row 2 (stage row for analyze).
	m.cursor = 2
	require.Equal(t, RowStage, m.rows[m.cursor].Kind)
	require.Equal(t, protocol.StageAnalyze, m.stages[m.rows[m.cursor].StageIndex].Name)
	m, _ = m.Update(specialKey(tea.KeyEnter))
	require.Equal(t, ViewDetail, m.mode)
	require.Equal(t, 1, m.detailStageIndex)

	// A loop-back to the last stage in config.Order (implement) with all
	// earlier stages still pending shrinks m.stages to a single entry —
	// [implement(pending, it=2)]. The old detailStageIndex (1) would now
	// sit one past the end, which is the panic vector flagged by the
	// reviewer.
	require.NotPanics(t, func() {
		m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
			Type: broker.EventStageStarted, Stage: protocol.StageImplement,
			TicketID: "ticket-1", RetryCount: 1, Timestamp: time.Now(),
		}})
	})

	// Detail must have reset to overview because the viewed analyze
	// placeholder has no counterpart in the rewritten list — implement
	// is the only stage that remains (it's last in config.Order so
	// no trailing pending placeholders get restored).
	assert.Equal(t, ViewOverview, m.mode,
		"detail must reset to overview when the viewed stage is pruned out of the rewritten plan")
	assert.GreaterOrEqual(t, m.detailStageIndex, 0,
		"detailStageIndex must not stay as an out-of-range value after reset")
	assert.Less(t, m.detailStageIndex, len(m.stages),
		"detailStageIndex must be in bounds even after reset so any stray render is safe")

	// View() must not panic either — exercises the defensive bounds check
	// in renderDetail and confirms the overview fallback is reachable.
	m = m.SetSize(60, 20)
	require.NotPanics(t, func() {
		_ = m.View()
	})

	// A stale ArticleFetchedMsg that arrives after the reset must be
	// ignored rather than indexing into the rewritten slice. This guards
	// the matching defensive bounds check in the ArticleFetchedMsg branch
	// — without it, a fetch in flight when the loop-back fires could
	// arrive after mode flipped back to Overview but with a stale index.
	require.NotPanics(t, func() {
		m, _ = m.Update(ArticleFetchedMsg{
			Stage:     protocol.StageAnalyze,
			MessageID: "<stale-analyze@honeycomb.local>",
			Article:   protocol.Article{Body: "late body"},
			IsGate:    false,
		})
	})
}

// TestLoopBack_ClearsStaleStageIdxForPrunedStages covers the reviewer-flagged
// correctness failure in findOrInsertStage: rebuilding m.stageIdx by writing
// the current stages on top of the init-time map left stale keys for any
// stage that the prune dropped. A later non-start broker event would take
// m.stageIdx[stage] without validating it, then dereference m.stages[idx]
// unchecked at the top of the BrokerEventMsg branch. Two shapes:
//
//  1. Out-of-range panic — the stale index sits past the shrunken slice.
//     testModel() with [refine, analyze, implement] all pending, then a
//     loop-back to implement, shrinks m.stages to a single entry. Init-time
//     stageIdx[analyze]=1 now addresses past the end; an EventStageCompleted
//     for analyze panics on m.stages[1].
//
//  2. Wrong-stage mutation — the stale index sits in-range but points at a
//     different stage. Init-time stageIdx[refine]=0 survives the rebuild
//     (implement gets its own entry at 0, overwriting refine's slot in the
//     rewritten map only if we actually rebuild from scratch). An
//     EventStageCompleted for refine would otherwise mark implement as
//     completed, painting invented progress in the UI.
//
// Both must now be silently dropped because the rebuilt map no longer
// contains keys for pruned stage names.
func TestLoopBack_ClearsStaleStageIdxForPrunedStages(t *testing.T) {
	m := testModel() // refine, analyze, implement — all pending

	// Loop-back to implement while refine and analyze are both still
	// pending. findOrInsertStage prunes both pending placeholders,
	// inserts implement as the only surviving entry, and — because
	// implement is last in config.Order — restores no trailing pending
	// placeholders. After the rewrite, m.stages == [implement(it=2)]
	// and the rebuilt stageIdx must only contain {implement: 0}.
	now := time.Now()
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageImplement,
		TicketID: "ticket-1", RetryCount: 1, Timestamp: now,
	}})

	require.Len(t, m.stages, 1, "prune should leave implement as the only stage")
	require.Equal(t, protocol.StageImplement, m.stages[0].Name)

	// The rebuilt index must not retain init-time entries for the
	// stages that were pruned out of m.stages. Without the reset, the
	// keys for refine (0) and analyze (1) leak through from New().
	_, hasRefine := m.stageIdx[protocol.StageRefine]
	assert.False(t, hasRefine, "stageIdx must not retain pruned refine key")
	_, hasAnalyze := m.stageIdx[protocol.StageAnalyze]
	assert.False(t, hasAnalyze, "stageIdx must not retain pruned analyze key")

	// Snapshot the implement stage so we can assert the non-start events
	// below don't mutate it by way of a stale-index lookup landing at
	// its slot. Timestamp fields are the cleanest witness — implement
	// is still Pending (the test drove Started but didn't complete it)
	// and has a zero FinishedAt, so any wrong-stage write would show up
	// as a nonzero FinishedAt on the wrong record.
	implementBefore := m.stages[0]

	// (1) Out-of-range panic shape. analyze's init-time index is 1,
	// which is past the end of the 1-entry slice. Without the fix, the
	// lookup succeeds with idx=1 and m.stages[1] panics outright.
	completedAnalyze := BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageAnalyze,
		TicketID: "ticket-1", Timestamp: now.Add(time.Second),
		MessageID: "<stale-analyze-complete@honeycomb.local>",
	}}
	require.NotPanics(t, func() {
		m, _ = m.Update(completedAnalyze)
	}, "stale stageIdx[analyze] must not panic on m.stages dereference")

	// (2) Wrong-stage mutation shape. refine's init-time index is 0,
	// which is in-range but now addresses implement. Without the fix,
	// the lookup succeeds with idx=0 and implement gets marked Completed
	// with refine's timestamp and MessageID.
	completedRefine := BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: now.Add(2 * time.Second),
		MessageID: "<stale-refine-complete@honeycomb.local>",
	}}
	require.NotPanics(t, func() {
		m, _ = m.Update(completedRefine)
	}, "stale stageIdx[refine] must not panic on m.stages dereference")

	// Both events must have been silently dropped: implement stays
	// exactly as it was before the stale events fired.
	assert.Equal(t, implementBefore, m.stages[0],
		"pruned-stage events must not mutate the surviving stage via a stale stageIdx entry")
}

// TestCompletionRatio_ExcludesStagesWithActiveIteration pins the nit Copilot
// flagged: "[N/M stages done]" must not count a stage as done while ANY
// iteration of it is still active. A stage with iteration 1 completed
// but iteration 2 running must remain uncounted until the retry resolves.
// Without this, the header would over-report progress the moment a
// loop-back iteration started running.
func TestCompletionRatio_ExcludesStagesWithActiveIteration(t *testing.T) {
	m := testModel()
	m.stages = []StageInfo{
		{Name: protocol.StageRefine, State: StateCompleted, Iteration: 1, GateState: GateApproved},
		{Name: protocol.StageAnalyze, State: StateCompleted, Iteration: 1, GateState: GateWaiting},
		{Name: protocol.StageRefine, State: StateRunning, Iteration: 2, GateState: GateWaiting},
		{Name: protocol.StageImplement, State: StatePending, GateState: GateWaiting},
	}

	// Without the active-iteration guard, refine would be counted
	// (iter 1 completed) and the header would read "[2/3 stages done]"
	// — invented progress, since refine iter 2 is still running. With
	// the guard, refine is excluded and only analyze counts.
	ratio := m.completionRatio()
	assert.Contains(t, ratio, "[1/3 stages done]",
		"a stage with any active iteration must not be counted as done")

	// Separate case: a stage with a GateWaiting iteration is also
	// active. Same predicate as Finished() and ManualGateActive —
	// GateWaiting means a decision is pending, not that the stage
	// has resolved.
	m.stages = []StageInfo{
		{Name: protocol.StageRefine, State: StateCompleted, Iteration: 1, GateState: GateApproved},
		{Name: protocol.StageRefine, State: StateGated, Iteration: 2, GateState: GateWaiting},
		{Name: protocol.StageAnalyze, State: StatePending, GateState: GateWaiting},
		{Name: protocol.StageImplement, State: StatePending, GateState: GateWaiting},
	}
	ratio = m.completionRatio()
	assert.Contains(t, ratio, "[0/3 stages done]",
		"a gate-waiting iteration keeps its stage out of the done count")

	// Third case: a rejected gate is terminal for its iteration. When
	// retries are exhausted the pipeline stops with the stage in
	// StateGated+GateRejected; Finished() returns true but the header
	// would under-count progress unless this shape is recognised as
	// done. Without this branch, an exhausted-retry run that stopped
	// on refine would read "[0/3 stages done]" even as the pipeline
	// was no longer making progress.
	m.stages = []StageInfo{
		{Name: protocol.StageRefine, State: StateGated, Iteration: 1, GateState: GateRejected},
		{Name: protocol.StageAnalyze, State: StatePending, GateState: GateWaiting},
		{Name: protocol.StageImplement, State: StatePending, GateState: GateWaiting},
	}
	ratio = m.completionRatio()
	assert.Contains(t, ratio, "[1/3 stages done]",
		"a rejected-gate terminal iteration must count as done so the header "+
			"agrees with Finished() when retries are exhausted")
}

// TestFindOrInsertStage_DerivesIterationFromHistory pins the nit Copilot
// flagged: iteration numbers must be derived from observed history in
// m.stages, not from e.RetryCount. The broker's EventStageStarted does
// not populate RetryCount (see broker.go:1242), so an iteration derived
// from the event payload would stamp every retry as Iteration=1 and
// render duplicate "(1)" labels. Driving events with RetryCount=0
// (the real broker shape) and asserting the correct iteration number
// guards against a regression that swaps the local count back out for
// the broker field.
func TestFindOrInsertStage_DerivesIterationFromHistory(t *testing.T) {
	m := testModel()
	now := time.Now()

	// First run: refine starts (broker does not set RetryCount). The
	// iteration must still land at 1 by virtue of there being no
	// prior non-pending refine entry.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: now,
	}})
	require.Equal(t, 1, m.stages[m.stageIdx[protocol.StageRefine]].Iteration,
		"first start of refine must land at Iteration=1 even when RetryCount is zero")

	// refine completes.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: now.Add(time.Second),
	}})

	// Loop back to refine. Broker's EventStageStarted payload still
	// carries RetryCount=0 in real runs; the iteration must advance
	// to 2 based on the prior completed refine entry in m.stages.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: now.Add(2 * time.Second),
	}})

	// Locate the second refine iteration: it's the one currently
	// running (the prior entry is Completed).
	var iter2 *StageInfo
	for i, s := range m.stages {
		if s.Name == protocol.StageRefine && s.State == StateRunning {
			iter2 = &m.stages[i]
			break
		}
	}
	require.NotNil(t, iter2, "loop-back must leave a running refine iteration in m.stages")
	assert.Equal(t, 2, iter2.Iteration,
		"second start of refine must land at Iteration=2 — derived from history, not e.RetryCount")

	// Third run: prior completed + prior running (not yet resolved)
	// would both count as non-pending, so the next iteration is 3.
	// Drive a gate rejection on iter 2 to move it out of Running and
	// then re-start — iteration 3 must come from counting both
	// resolved entries.
	m.stages[1].State = StateGated
	m.stages[1].GateState = GateRejected
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", Timestamp: now.Add(3 * time.Second),
	}})

	var iter3 *StageInfo
	for i, s := range m.stages {
		if s.Name == protocol.StageRefine && s.State == StateRunning {
			iter3 = &m.stages[i]
			break
		}
	}
	require.NotNil(t, iter3, "second retry must produce another running refine iteration")
	assert.Equal(t, 3, iter3.Iteration,
		"third start of refine must land at Iteration=3 — one per prior non-pending entry")
}

// TestSetNarrow_HidesMetadataHeader pins the LayoutNarrow tier behaviour:
// when SetNarrow(true) is called, the overview header drops the
// "Pipeline: <ticket>" prefix so the limited inner width is dominated by
// the stage list itself rather than metadata. The completion ratio stays
// because it answers "are we done?" at a glance.
func TestSetNarrow_HidesMetadataHeader(t *testing.T) {
	style.Init()
	m := testModel().SetSize(40, 20).SetNarrow(true)

	view := stripANSI(m.View())

	assert.NotContains(t, view, "Pipeline: ticket-1",
		"narrow mode must drop the 'Pipeline: <ticket>' header so the limited inner width isn't dominated by metadata")
	assert.NotContains(t, view, "ticket-1",
		"narrow mode must hide the ticket id in the overview header")
	assert.Contains(t, view, "stages done",
		"narrow mode must keep the completion ratio — that's the actionable piece of header info")
}

// TestSetNarrow_FalseRestoresFullHeader covers the toggle's symmetry —
// flipping back to normal mode must restore the "Pipeline: <ticket>"
// prefix so a resize back to LayoutFull doesn't leave the overview stuck
// in the narrow rendering.
func TestSetNarrow_FalseRestoresFullHeader(t *testing.T) {
	style.Init()
	m := testModel().SetSize(80, 20).SetNarrow(true).SetNarrow(false)

	view := stripANSI(m.View())
	assert.Contains(t, view, "Pipeline: ticket-1",
		"flipping SetNarrow back to false must restore the full overview header")
}

// TestNarrow_GetterReflectsSetter is the straightforward round-trip: the
// SetNarrow setter and Narrow getter must agree so external callers (and
// tests) can rely on the flag for assertions without reaching into the
// rendered View.
func TestNarrow_GetterReflectsSetter(t *testing.T) {
	m := testModel()
	assert.False(t, m.Narrow(), "default narrow flag must be false")
	m = m.SetNarrow(true)
	assert.True(t, m.Narrow(), "Narrow() must reflect SetNarrow(true)")
	m = m.SetNarrow(false)
	assert.False(t, m.Narrow(), "Narrow() must reflect SetNarrow(false)")
}

// TestRecommendedWidth_EmptyPipelineReturnsZero pins the no-rows
// short-circuit. A model with no rows hasn't received any broker events
// yet (or was constructed with an empty pipeline config); the auto-size
// trigger uses the zero return as a signal to fall back to the default
// split rather than dividing by zero or recommending 2 cols of border.
func TestRecommendedWidth_EmptyPipelineReturnsZero(t *testing.T) {
	cfg := engine.PipelineConfig{Order: nil, Stages: map[protocol.Stage]engine.StageConfig{}}
	obs := broker.NewObserver(8)
	m := New(cfg, "run-empty", "ticket-empty", "localhost:119", obs)
	assert.Equal(t, 0, m.RecommendedWidth(),
		"RecommendedWidth must return 0 for an empty pipeline so the auto-size trigger can fall back to the default split")
}

// TestRecommendedWidth_FitsLongestRow walks the standard test config and
// verifies the recommendation accommodates the longest row. We assert
// strictly greater than the longest stage name's natural row length so a
// future change to the row format that drops a column would surface as a
// failure here rather than as truncated content at runtime.
func TestRecommendedWidth_FitsLongestRow(t *testing.T) {
	style.Init()
	m := testModel()
	rec := m.RecommendedWidth()

	// The header line " Pipeline: ticket-1  [0/3 stages done]" is
	// 38-ish chars + 2 borders = ~40. Asserting rec >= 40 covers it.
	assert.GreaterOrEqual(t, rec, 40,
		"RecommendedWidth must accommodate the standard header row (~38 chars + 2 borders)")

	// Sanity bound — a few-stage pipeline shouldn't ever recommend
	// hundreds of columns. Catches regressions that double-count or
	// blow up the calculation.
	assert.Less(t, rec, 200,
		"RecommendedWidth must stay sub-200 cols for a tiny pipeline — runaway recommendations would force unwanted chat shrinkage")
}

// TestRecommendedWidth_GrowsWithLongerTicketID confirms the calculation
// scales with header content. A pipeline with a long ticket id should
// recommend more width than one with a short id; this is the most
// likely real-world driver of an auto-size adjustment.
func TestRecommendedWidth_GrowsWithLongerTicketID(t *testing.T) {
	style.Init()
	cfg := testConfig()
	obs1 := broker.NewObserver(8)
	short := New(cfg, "run-short", "t1", "localhost:119", obs1)
	obs2 := broker.NewObserver(8)
	long := New(cfg, "run-long", "ticket-with-much-longer-name", "localhost:119", obs2)

	assert.Greater(t, long.RecommendedWidth(), short.RecommendedWidth(),
		"a longer ticket id must produce a larger recommended width — the header line is the dominant row in idle pipelines")
}

// TestRecommendedWidth_PendingRowDoesNotReserveDots pins the Copilot
// nit on stage-row width. renderOverview omits the dot leader entirely
// when `right == ""` (pending stage with no status glyph or elapsed
// time), so RecommendedWidth must not reserve " · " columns for it
// either. The pre-fix formula unconditionally added 3 columns (leading
// space + min dot + trailing space) for every stage row, over-
// recommending by exactly 3 on an all-pending pipeline.
//
// Constructed so the longest row is guaranteed to be a pending stage
// ("stage-with-a-deliberately-long-name") rather than the header or a
// gate row; the extra-long name outstrips the header + completion
// ratio, making the stage-row contribution the dominant term. Assert
// the recommendation equals exactly the mirrored row structure plus
// border columns — drift by +3 would flag the regression.
func TestRecommendedWidth_PendingRowDoesNotReserveDots(t *testing.T) {
	style.Init()
	longName := protocol.Stage("stage-with-a-deliberately-long-name")
	cfg := engine.PipelineConfig{
		Name: "one-long-stage",
		Stages: map[protocol.Stage]engine.StageConfig{
			longName: {Description: "solo"},
		},
		Order: []protocol.Stage{longName},
		Entry: longName,
	}
	obs := broker.NewObserver(8)
	m := New(cfg, "r", "t", "localhost:119", obs)

	// All stages start pending with right == "" — match renderOverview's
	// branch exactly: "  " (cursor) + icon + " " + name. No dots.
	icon := stageIcon(StatePending, "⏱")
	expectedInner := 2 + lipgloss.Width(icon) + 1 + lipgloss.Width(string(longName))
	// + 2 border columns.
	expected := expectedInner + 2

	assert.Equal(t, expected, m.RecommendedWidth(),
		"RecommendedWidth must mirror renderOverview's pending-row layout exactly (no dot-leader reservation when right is empty)")
}

// manyIterationsModel returns a Model whose stage list has been inflated
// with retry iterations of the implement stage. Each EventStageStarted /
// EventStageFailed pair appends a new entry to m.stages, so after `n`
// iterations the rows slice grows past the viewport budget for the
// caller-supplied panel dimensions. SetSize is called BEFORE the events
// so each one runs through the viewport sync + GotoBottom path the
// auto-scroll regression depends on.
func manyIterationsModel(t *testing.T, iterations, panelW, panelH int) Model {
	t.Helper()
	m := testModel().SetSize(panelW, panelH)
	now := time.Now()
	for i := range iterations {
		m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
			Type:      broker.EventStageStarted,
			Stage:     protocol.StageImplement,
			Timestamp: now.Add(time.Duration(i) * time.Second),
			RunID:     "run-1",
			TicketID:  "ticket-1",
		}})
		m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
			Type:      broker.EventStageFailed,
			Stage:     protocol.StageImplement,
			Timestamp: now.Add(time.Duration(i)*time.Second + 500*time.Millisecond),
			RunID:     "run-1",
			TicketID:  "ticket-1",
		}})
	}
	return m
}

// TestView_OverviewRespectsHeight is the core regression for the
// viewport refactor: when the stage list overflows the panel's inner
// height, the rendered View() must still occupy exactly m.height rows.
// Before the viewport wrap, lipgloss .Height() acted as a minimum and
// the panel grew below the chat split, clobbering whatever rendered
// next. We force overflow by inflating the implement stage with many
// retry iterations.
func TestView_OverviewRespectsHeight(t *testing.T) {
	const panelW, panelH = 80, 12
	m := manyIterationsModel(t, 30, panelW, panelH)

	out := m.View()
	require.NotEmpty(t, out)
	gotLines := strings.Count(out, "\n") + 1
	assert.Equal(t, panelH, gotLines,
		"overview View() must occupy exactly m.height rows even when the stage list overflows — "+
			"got %d lines for height %d (overflow leaks past the panel without the viewport wrap)",
		gotLines, panelH)
}

// TestView_OverviewAutoScrollsOnBrokerEvent pins the auto-scroll
// behaviour from the plan: a BrokerEventMsg landing on an overflowed
// model must pin the viewport at the bottom so the most recent stage
// transition is in view. We force overflow first (so YOffset can move),
// then send a fresh broker event and assert AtBottom().
func TestView_OverviewAutoScrollsOnBrokerEvent(t *testing.T) {
	m := manyIterationsModel(t, 30, 80, 12)

	// The last event in manyIterationsModel was an EventStageFailed —
	// confirm the viewport's YOffset landed at the maximum so the row
	// the operator wants to see (the failure that was just recorded)
	// is visible.
	assert.True(t, m.overview.AtBottom(),
		"BrokerEventMsg must auto-scroll the overview viewport to the bottom")
	assert.Greater(t, m.overview.YOffset(), 0,
		"YOffset must be non-zero on overflow — sanity check that this test actually exercises the auto-scroll path")
}

// TestView_OverviewCursorScrollsOnNavigation verifies that j/k cursor
// movement in an overflowed overview drags the viewport with the
// cursor — without the EnsureVisible plumbing the highlight bar would
// silently scroll off the bottom edge of the visible window.
func TestView_OverviewCursorScrollsOnNavigation(t *testing.T) {
	m := manyIterationsModel(t, 30, 80, 12)

	// Reset the cursor + viewport to the top so we can assert that
	// j-key presses pull the viewport down with the cursor.
	m.cursor = 0
	m = m.syncOverview()
	m.overview.GotoTop()
	require.Equal(t, 0, m.overview.YOffset(),
		"baseline: viewport starts at the top after manual reset")

	// Walk the cursor to the last row. EnsureVisible on each press
	// must pull the viewport offset down so the cursor stays in view;
	// otherwise the offset would still be 0 after all the j-presses.
	for range m.rows {
		m, _ = m.Update(keyPress('j'))
	}
	assert.Greater(t, m.overview.YOffset(), 0,
		"j-key navigation past the viewport edge must scroll the overview offset to keep the cursor visible")
	assert.Equal(t, len(m.rows)-1, m.cursor,
		"cursor must have walked to the last row")
}

// TestView_OverviewPageDownPageUpPreserveCursor verifies that pgdown /
// pgup (and the ctrl+d / ctrl+u chords) scroll the overview viewport
// without dragging the cursor with them. Pure-scroll semantics were a
// deliberate decision in the implement stage (see pipeline.go's
// pgdown/pgup handler) so the assertion that the cursor does NOT move
// is the regression point — a refactor that re-couples cursor and
// viewport on these bindings will fail here.
func TestView_OverviewPageDownPageUpPreserveCursor(t *testing.T) {
	m := manyIterationsModel(t, 30, 80, 12)

	// Reset the viewport to the top so YOffset has somewhere to grow.
	// manyIterationsModel ends with the auto-scroll path pinning the
	// viewport at the bottom, which would make pgdown a no-op.
	m.cursor = 0
	m = m.syncOverview()
	m.overview.GotoTop()
	require.Equal(t, 0, m.overview.YOffset(),
		"baseline: viewport starts at the top after manual reset")
	initialCursor := m.cursor

	// pgdown scrolls down without moving the cursor.
	m, _ = m.Update(tea.KeyPressMsg{Code: tea.KeyPgDown})
	assert.Greater(t, m.overview.YOffset(), 0,
		"pgdown must scroll the overview viewport down past the top")
	assert.Equal(t, initialCursor, m.cursor,
		"pgdown must NOT move the cursor — pure-scroll semantics are intentional")

	// ctrl+d behaves identically.
	beforeCtrlD := m.overview.YOffset()
	m, _ = m.Update(tea.KeyPressMsg{Code: 'd', Mod: tea.ModCtrl})
	assert.GreaterOrEqual(t, m.overview.YOffset(), beforeCtrlD,
		"ctrl+d must scroll down (or stay at the bottom if already there)")
	assert.Equal(t, initialCursor, m.cursor,
		"ctrl+d must NOT move the cursor")

	// pgup scrolls back toward the top, again without moving the cursor.
	beforePgUp := m.overview.YOffset()
	m, _ = m.Update(tea.KeyPressMsg{Code: tea.KeyPgUp})
	assert.Less(t, m.overview.YOffset(), beforePgUp,
		"pgup must scroll the overview viewport back toward the top")
	assert.Equal(t, initialCursor, m.cursor,
		"pgup must NOT move the cursor")

	// ctrl+u behaves identically.
	beforeCtrlU := m.overview.YOffset()
	m, _ = m.Update(tea.KeyPressMsg{Code: 'u', Mod: tea.ModCtrl})
	assert.LessOrEqual(t, m.overview.YOffset(), beforeCtrlU,
		"ctrl+u must scroll up (or stay at the top if already there)")
	assert.Equal(t, initialCursor, m.cursor,
		"ctrl+u must NOT move the cursor")
}

// TestView_OverviewGJumpsToTop verifies the lowercase 'g' binding
// snaps both the cursor and the overview viewport to the top.
func TestView_OverviewGJumpsToTop(t *testing.T) {
	m := manyIterationsModel(t, 30, 80, 12)

	// Walk j enough times to move the cursor and pull the viewport
	// down with it. Once the cursor sits past the visible window the
	// EnsureVisible path forces YOffset > 0, giving 'g' real work to do.
	for range m.rows {
		m, _ = m.Update(keyPress('j'))
	}
	require.Greater(t, m.cursor, 0,
		"baseline: j-presses must have moved the cursor off the top")
	require.Greater(t, m.overview.YOffset(), 0,
		"baseline: j-presses must have scrolled the viewport off the top")

	// 'g' jumps both back to the top.
	m, _ = m.Update(keyPress('g'))
	assert.Equal(t, 0, m.cursor,
		"'g' must reset the cursor to the first row")
	assert.Equal(t, 0, m.overview.YOffset(),
		"'g' must pin the overview viewport at the top")
}

// TestView_OverviewCapitalGJumpsToBottom verifies the capital 'G'
// binding snaps the cursor to the last row and pins the overview
// viewport at the bottom. We reset to the top first so 'G' has real
// work to do — otherwise the assertion would pass trivially against
// the manyIterationsModel auto-scroll end state.
func TestView_OverviewCapitalGJumpsToBottom(t *testing.T) {
	m := manyIterationsModel(t, 30, 80, 12)

	m.cursor = 0
	m = m.syncOverview()
	m.overview.GotoTop()
	require.Equal(t, 0, m.overview.YOffset(),
		"baseline: viewport reset to top before 'G' press")

	m, _ = m.Update(keyPress('G'))
	assert.True(t, m.overview.AtBottom(),
		"'G' must pin the overview viewport at the bottom")
	assert.Equal(t, len(m.rows)-1, m.cursor,
		"'G' must move the cursor to the last selectable row")
}

// TestView_OverviewAutoScrollsOnPREvent is the PR-lifecycle counterpart
// to TestView_OverviewAutoScrollsOnBrokerEvent: a PR event landing on
// an overflowed model must also pin the viewport at the bottom so the
// most recent PR substate transition is visible. Without the
// PR-branch's syncOverview + GotoBottom call the operator would see
// stale rows after a PRPushed/PROpened/triage event.
func TestView_OverviewAutoScrollsOnPREvent(t *testing.T) {
	m := manyIterationsModel(t, 30, 80, 12)

	// Reset the viewport so the auto-scroll has somewhere to move to;
	// otherwise the assertion would pass trivially against the
	// manyIterationsModel end state.
	m.cursor = 0
	m = m.syncOverview()
	m.overview.GotoTop()
	require.Equal(t, 0, m.overview.YOffset(),
		"baseline: viewport reset to top before PR event")

	// EventPRPushed is the first PR-lifecycle event in the standard
	// arc and it routes through the same isPREvent branch as every
	// other PR transition, so it's a representative regression target.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventPRPushed,
		TicketID:  "ticket-1",
		RunID:     "run-1",
		Branch:    "honeycomb/run-1",
		Timestamp: time.Now(),
	}})

	assert.True(t, m.overview.AtBottom(),
		"PR-lifecycle BrokerEventMsg must auto-scroll the overview viewport to the bottom")
	assert.Greater(t, m.overview.YOffset(), 0,
		"YOffset must be non-zero on overflow — sanity check that this test actually exercises the auto-scroll path")
}
