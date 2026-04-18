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
