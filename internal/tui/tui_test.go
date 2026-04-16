package tui

import (
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/engine"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/tui/pipeline"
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

	// First tab: focus moves to pipeline.
	next, _ := m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusPipeline, m.focus)
	assert.False(t, m.chat.Focused(), "chat should be blurred after tab to pipeline")
	assert.True(t, m.pipeline.Focused(), "pipeline should be focused after tab")

	// Second tab: focus returns to chat.
	next, _ = m.Update(tabKey())
	m = asModel(t, next)
	assert.Equal(t, FocusChat, m.focus)
	assert.True(t, m.chat.Focused(), "chat should be focused after tab back")
	assert.False(t, m.pipeline.Focused(), "pipeline should be blurred after tab back")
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
