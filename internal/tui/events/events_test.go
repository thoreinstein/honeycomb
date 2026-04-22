package events

import (
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/tui/style"
)

func TestAddEvent_AppendsAndRenders(t *testing.T) {
	style.Init()
	m := New().SetSize(60, 20)

	m = m.AddEvent("stage started: refine")
	m = m.AddEvent("stage completed: refine")

	assert.Equal(t, 2, m.Count(), "two AddEvent calls should yield two events")

	plain := ansi.Strip(m.viewport.GetContent())
	assert.Contains(t, plain, "stage started: refine",
		"viewport should contain the first appended event")
	assert.Contains(t, plain, "stage completed: refine",
		"viewport should contain the second appended event")
}

func TestAddEvent_IgnoresEmpty(t *testing.T) {
	style.Init()
	m := New().SetSize(60, 20)

	m = m.AddEvent("")
	m = m.AddEvent("something")
	m = m.AddEvent("")

	assert.Equal(t, 1, m.Count(),
		"empty events must be dropped so upstream callers can pass unfiltered strings")
}

func TestClear_ResetsEvents(t *testing.T) {
	style.Init()
	m := New().SetSize(60, 20)
	m = m.AddEvent("stage started: refine")
	m = m.AddEvent("stage completed: refine")
	require.Equal(t, 2, m.Count())

	m = m.Clear()
	assert.Zero(t, m.Count(), "Clear should reset the event count to zero")

	plain := ansi.Strip(m.viewport.GetContent())
	assert.NotContains(t, plain, "stage started",
		"viewport content should no longer show cleared events")
}

func TestSetFocus_TogglesFocusedState(t *testing.T) {
	style.Init()
	m := New()
	assert.False(t, m.Focused(), "events panel should start unfocused")

	m = m.SetFocus(true)
	assert.True(t, m.Focused())

	m = m.SetFocus(false)
	assert.False(t, m.Focused())
}

func TestUpdate_IgnoresKeypressWhenUnfocused(t *testing.T) {
	style.Init()
	m := New().SetSize(60, 20)

	// Add enough events to exceed viewport height so scrolling actually moves.
	for i := 0; i < 50; i++ {
		m = m.AddEvent("event line " + strings.Repeat("x", 5))
	}
	m.viewport.GotoTop()
	require.True(t, m.viewport.AtTop(), "precondition: viewport should be at top")

	// Unfocused: a down-arrow must not scroll.
	m, _ = m.Update(tea.KeyPressMsg{Text: "j"})
	assert.True(t, m.viewport.AtTop(),
		"unfocused events panel must not consume scroll keys")
}

func TestUpdate_ScrollsWhenFocused(t *testing.T) {
	style.Init()
	m := New().SetSize(60, 10)
	// Populate enough events that the viewport has scrollable content.
	for i := 0; i < 80; i++ {
		m = m.AddEvent("event line")
	}
	m = m.SetFocus(true)

	// Jump to top so we have somewhere to scroll down from.
	m.viewport.GotoTop()
	require.True(t, m.viewport.AtTop(), "precondition: viewport should be at top")

	m, _ = m.Update(tea.KeyPressMsg{Text: "j"})
	assert.False(t, m.viewport.AtTop(),
		"focused events panel should consume 'j' and scroll down")

	// G must jump to bottom.
	m, _ = m.Update(tea.KeyPressMsg{Text: "G"})
	assert.True(t, m.viewport.AtBottom(),
		"focused events panel should consume 'G' and jump to bottom")

	// g must jump back to top.
	m, _ = m.Update(tea.KeyPressMsg{Text: "g"})
	assert.True(t, m.viewport.AtTop(),
		"focused events panel should consume 'g' and jump to top")
}

func TestView_RendersHeader(t *testing.T) {
	style.Init()
	m := New().SetSize(40, 10)
	m = m.AddEvent("stage started: refine")

	plain := ansi.Strip(m.View())
	assert.Contains(t, plain, "Events",
		"events panel view should render a title header")
	assert.Contains(t, plain, "stage started: refine",
		"events panel view should include the appended event text")
}

func TestView_FocusedBorderDiffersFromBlurred(t *testing.T) {
	style.Init()
	m := New().SetSize(40, 10)

	blurred := m.View()
	focused := m.SetFocus(true).View()
	assert.NotEqual(t, blurred, focused,
		"focused render must differ from blurred so users can see where input lands")
}

// TestSetDimmed_TracksState verifies the dim flag flips on SetDimmed and
// that the Dimmed() getter reflects the change. Kept thin because the
// flag is a pure rendering cue with no side effects on the event list
// or viewport.
func TestSetDimmed_TracksState(t *testing.T) {
	style.Init()
	m := New()
	assert.False(t, m.Dimmed(), "new events model defaults to not dimmed")

	m = m.SetDimmed(true)
	assert.True(t, m.Dimmed())

	m = m.SetDimmed(false)
	assert.False(t, m.Dimmed())
}

// TestView_BorderTrio exercises the focus/dim/normal precedence on the
// events panel: focus always wins, dim applies only when unfocused,
// default unfocused+not-dimmed falls through to the muted border. Three
// distinct Views confirm the trio hasn't collapsed.
func TestView_BorderTrio(t *testing.T) {
	style.Init()
	base := New().SetSize(40, 10)

	focused := base.SetFocus(true).SetDimmed(false)
	dimmed := base.SetFocus(false).SetDimmed(true)
	normal := base.SetFocus(false).SetDimmed(false)

	focusedView := focused.View()
	dimmedView := dimmed.View()
	normalView := normal.View()

	assert.NotEqual(t, focusedView, dimmedView, "focused and dimmed must render different borders")
	assert.NotEqual(t, focusedView, normalView, "focused and normal must render different borders")
	assert.NotEqual(t, dimmedView, normalView, "dimmed and normal must render different borders")

	// Focus trumps dim: a focused+dimmed panel should look identical to
	// focused+not-dimmed so the active input target stays anchored even
	// with an overlay masking the workspace.
	focusedAndDimmed := base.SetFocus(true).SetDimmed(true)
	assert.Equal(t, focusedView, focusedAndDimmed.View(),
		"focus must trump dim so the active input never reads as inactive chrome")
}

func TestAddEvent_TimestampPresent(t *testing.T) {
	style.Init()
	m := New().SetSize(60, 20)

	m = m.AddEvent("stage started: refine")

	plain := ansi.Strip(m.viewport.GetContent())
	// The timestamp is formatted as HH:MM:SS; assert on the colon structure.
	// This is a loose check — we just want to know something resembling a
	// timestamp precedes the event text.
	assert.Regexp(t, `\d{2}:\d{2}:\d{2}`, plain,
		"events should be prefixed with a HH:MM:SS timestamp")
}
