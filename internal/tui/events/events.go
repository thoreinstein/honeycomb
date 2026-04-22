// Package events provides a Bubble Tea model for the Events Log panel —
// an append-only scrollback of broker pipeline events that sits beside the
// pipeline overview. Events persist for the lifetime of a pipeline run and
// are cleared when a new /run is dispatched.
//
// The panel is ephemeral in the sense that it does not replace the pipeline
// overview and is not meant to hold conversational context — just the
// chronological event stream (stage started/completed/failed, gate
// approved/rejected, etc.) that would otherwise clutter the chat history.
package events

import (
	"strings"
	"time"

	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/tui/style"
)

// borderOverhead accounts for the rounded border (1 row/col on each side).
const borderOverhead = 2

// headerHeight is the number of rows consumed by the header + separator
// above the viewport so content never renders under the title.
const headerHeight = 2

// Model is the Bubble Tea model for the Events Log panel. It owns a
// viewport for scrollback plus an in-memory list of formatted event lines.
// The model is a value type; mutation methods return an updated model so
// callers can chain with the rest of the TUI's functional-state idiom.
type Model struct {
	viewport viewport.Model
	events   []string // rendered lines, one entry per AddEvent call
	width    int
	height   int
	focused  bool
	dimmed   bool // true when an overlay is masking the workspace; trumps the "normal" (unfocused) border
}

// New creates an empty Events Log model. The viewport starts with SoftWrap
// enabled so long event lines wrap inside the panel rather than scrolling
// horizontally — event text is meant to be glanceable, not navigated.
func New() Model {
	vp := viewport.New()
	vp.SoftWrap = true
	return Model{viewport: vp}
}

// SetSize updates the panel dimensions and reconfigures the viewport.
// width/height describe the outer panel including the rounded border; the
// viewport absorbs the inner area minus the header rows.
func (m Model) SetSize(width, height int) Model {
	m.width = width
	m.height = height

	innerWidth := width - borderOverhead
	if innerWidth < 1 {
		innerWidth = 1
	}
	innerHeight := height - borderOverhead - headerHeight
	if innerHeight < 1 {
		innerHeight = 1
	}

	m.viewport.SetWidth(innerWidth)
	m.viewport.SetHeight(innerHeight)
	m = m.renderEvents()
	return m
}

// SetFocus toggles the panel's focused flag so View() picks the correct
// border style. Mirrors the pattern used by chat.Model and pipeline.Model
// so focus transitions are symmetric across all three panels.
func (m Model) SetFocus(focused bool) Model {
	m.focused = focused
	return m
}

// Focused reports whether the panel currently owns the outer keyboard focus.
func (m Model) Focused() bool { return m.focused }

// SetDimmed toggles the panel's dim state so the next View() picks the
// subordinate border treatment when an overlay is masking the workspace.
// The dim flag only affects rendering while the panel is unfocused —
// focused panels always render PanelFocusedBorderStyle. Mirrors the
// pattern on chat.Model and pipeline.Model so overlay transitions
// propagate symmetrically across every workspace panel.
func (m Model) SetDimmed(dimmed bool) Model {
	m.dimmed = dimmed
	return m
}

// Dimmed reports whether the panel is currently rendering with the dim
// treatment. Exposed for tests that need to verify overlay transitions
// without inspecting ANSI escape codes from View().
func (m Model) Dimmed() bool { return m.dimmed }

// AddEvent appends a formatted event line to the log and auto-scrolls to
// the bottom so the newest event is always visible. The line is stamped
// with the current wall clock so users can correlate events to pipeline
// progress without digging through logs.
//
// Empty text is ignored so callers that filter events via
// brokerEventStatusMessage (which returns "" for uninteresting events) can
// pass the result through without guarding themselves.
func (m Model) AddEvent(text string) Model {
	if text == "" {
		return m
	}
	stamp := time.Now().Format("15:04:05")
	line := style.SystemStyle.Render(stamp) + " " + text
	m.events = append(m.events, line)
	m = m.renderEvents()
	m.viewport.GotoBottom()
	return m
}

// Clear resets the event list. Used at the start of a new pipeline run so
// the log reflects only the current run's events.
func (m Model) Clear() Model {
	m.events = nil
	m.viewport.SetContent("")
	m.viewport.GotoTop()
	return m
}

// Count returns the number of events currently stored. Exposed for tests
// and for external callers that want to surface an events counter.
func (m Model) Count() int { return len(m.events) }

// renderEvents writes the accumulated event lines into the viewport and
// returns the updated model. Separated so SetSize and AddEvent can share
// the same rendering path without duplicating the join-and-set dance.
// Returns Model (rather than using a pointer receiver) to match the
// value-type Bubble Tea idiom the rest of this package uses.
func (m Model) renderEvents() Model {
	m.viewport.SetContent(strings.Join(m.events, "\n"))
	return m
}

// Init satisfies the tea.Model interface. The events panel has no
// background work of its own — all input arrives via AddEvent calls from
// the root model — so Init is a no-op.
func (m Model) Init() tea.Cmd { return nil }

// Update routes viewport scroll keystrokes when this panel has focus.
// Non-scroll keys and all messages received while unfocused are ignored
// so the panel never competes with chat or pipeline for input.
func (m Model) Update(msg tea.Msg) (Model, tea.Cmd) {
	if !m.focused {
		return m, nil
	}
	switch msg := msg.(type) {
	case tea.KeyPressMsg:
		switch msg.String() {
		case "j", "down":
			m.viewport.ScrollDown(1)
			return m, nil
		case "k", "up":
			m.viewport.ScrollUp(1)
			return m, nil
		case "g":
			m.viewport.GotoTop()
			return m, nil
		case "G":
			m.viewport.GotoBottom()
			return m, nil
		case "pgdown", "ctrl+d":
			m.viewport.PageDown()
			return m, nil
		case "pgup", "ctrl+u":
			m.viewport.PageUp()
			return m, nil
		}
	}
	return m, nil
}

// View renders the events panel inside a rounded border that matches the
// chat and pipeline panels so the three sit flush against each other. The
// header is a single title line followed by a horizontal separator.
func (m Model) View() string {
	innerWidth := m.width - borderOverhead
	if innerWidth < 1 {
		innerWidth = 1
	}

	header := " Events"
	separator := style.SeparatorStyle.Render(strings.Repeat("─", innerWidth))

	body := strings.Join([]string{
		header,
		separator,
		m.viewport.View(),
	}, "\n")

	// Trio precedence: focus > dim > normal. A focused panel always wins
	// so the operator's active input target stays anchored even while an
	// overlay is open on top of the workspace. Dim is only picked while
	// unfocused and the workspace is masked.
	border := style.PanelBorderStyle
	switch {
	case m.focused:
		border = style.PanelFocusedBorderStyle
	case m.dimmed:
		border = style.PanelDimBorderStyle
	}

	panelWidth := m.width
	if panelWidth < 1 {
		panelWidth = 1
	}
	panelHeight := m.height
	if panelHeight < 1 {
		panelHeight = 1
	}

	return border.
		Width(panelWidth).
		Height(panelHeight).
		BorderTop(true).
		BorderBottom(true).
		BorderLeft(true).
		BorderRight(true).
		Render(body)
}
