package pipeline

import (
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/engine"
	"github.com/theappiary/honeycomb/internal/protocol"
)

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
				Gate:        &engine.GateConfig{Prompt: "Review refined spec"},
			},
			protocol.StageAnalyze: {
				Description: "Analyze the spec",
				OnSuccess:   []protocol.Stage{protocol.StageImplement},
				Gate:        &engine.GateConfig{Prompt: "Review analysis"},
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
			name: "EventGateStarted sets StateGated GateWaiting",
			event: broker.BrokerEvent{
				Type:      broker.EventGateStarted,
				Stage:     protocol.StageRefine,
				Timestamp: now,
			},
			wantState: StateGated,
			wantGate:  GateWaiting,
		},
		{
			name: "EventGateApproved sets GateApproved and StateCompleted",
			setup: func(m *Model) {
				m.stages[0].State = StateGated
				m.stages[0].GateState = GateWaiting
			},
			event: broker.BrokerEvent{
				Type:      broker.EventGateApproved,
				Stage:     protocol.StageRefine,
				Timestamp: now,
			},
			wantState: StateCompleted,
			wantGate:  GateApproved,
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
	assert.Equal(t, protocol.StageRefine, m.detailStage)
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
	assert.Equal(t, protocol.StageRefine, m.detailStage)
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
	assert.Equal(t, protocol.StageRefine, m.detailStage)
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
	m.detailStage = protocol.StageRefine
	m.detailFocus = FocusStage
	m.stageContent = "Loading\u2026"
	m.gateContent = "Loading\u2026"

	// Stage article fetch arrives.
	m, _ = m.Update(ArticleFetchedMsg{
		Stage:   protocol.StageRefine,
		Article: protocol.Article{Body: "stage output body"},
		IsGate:  false,
	})
	assert.Equal(t, "stage output body", m.stageContent)

	// Gate article fetch arrives.
	m, _ = m.Update(ArticleFetchedMsg{
		Stage:   protocol.StageRefine,
		Article: protocol.Article{Body: "gate review body"},
		IsGate:  true,
	})
	assert.Equal(t, "gate review body", m.gateContent)
}

func TestUpdate_TabSwitchesDetailFocus(t *testing.T) {
	m := testModel()

	// Set up a gated stage in detail.
	m.mode = ViewDetail
	m.detailStage = protocol.StageRefine
	m.detailFocus = FocusStage
	m.stageContent = "stage body"
	m.gateContent = "gate body"

	// Tab switches to gate.
	m, _ = m.Update(specialKey(tea.KeyTab))
	assert.Equal(t, FocusGate, m.detailFocus)

	// Tab switches back to stage.
	m, _ = m.Update(specialKey(tea.KeyTab))
	assert.Equal(t, FocusStage, m.detailFocus)
}

func TestUpdate_TabNoopForUngatedStage(t *testing.T) {
	m := testModel()

	// Set up an ungated stage (implement) in detail.
	m.mode = ViewDetail
	m.detailStage = protocol.StageImplement
	m.detailFocus = FocusStage

	// Tab should be a no-op for ungated stages.
	m, _ = m.Update(specialKey(tea.KeyTab))
	assert.Equal(t, FocusStage, m.detailFocus)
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
