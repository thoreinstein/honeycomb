package overlay

import (
	"context"
	"fmt"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// HistoryModel displays a tabular list of historical pipeline runs with
// interactive filtering and selection. It is read-only — the overlay never
// mutates broker state, so the operator can browse without worrying about
// accidental side effects.
//
// The model stores the full record set fetched from the RunStore and
// applies filters client-side so keystrokes in the filter mode feel
// instant even against large datasets (>1000 rows).
type HistoryModel struct {
	// runs is the full, unfiltered snapshot fetched from the RunStore.
	// We keep it immutable after the initial fetch so filter tweaks can
	// re-derive the visible set without an additional query.
	runs []broker.RunRecord
	// err holds the most recent fetch error, if any. When non-nil the
	// view renders an error body instead of the table.
	err error
	// loaded flips to true after the first HistoryFetchedMsg so the
	// empty-state message ("Loading...") only appears before data
	// arrives.
	loaded bool
	width  int
	height int
}

// NewHistory creates an empty HistoryModel sized for an overlay panel of
// width x height. The actual row data arrives via HistoryFetchedMsg.
func NewHistory(width, height int) HistoryModel {
	return HistoryModel{
		width:  width,
		height: height,
	}
}

// fetchHistoryTimeout bounds a single RunStore.List call so a stalled Dolt
// connection can't hang the TUI. 5s is generous for a local substrate; a
// wedged server surfaces an error quickly rather than silently freezing
// the overlay.
const fetchHistoryTimeout = 5 * time.Second

// FetchHistoryCmd returns a tea.Cmd that calls store.List with an empty
// filter (fetch all runs) and returns a HistoryFetchedMsg. The call runs
// in a background goroutine via tea.Cmd so a slow Dolt query never blocks
// the main UI loop.
func FetchHistoryCmd(store broker.RunStore) tea.Cmd {
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), fetchHistoryTimeout)
		defer cancel()
		runs, err := store.List(ctx, broker.RunFilter{})
		return HistoryFetchedMsg{Runs: runs, Err: err}
	}
}

// Init returns nil — the fetch command is issued by the caller in
// openHistoryOverlay so the overlay can render a Loading state before
// data arrives.
func (m HistoryModel) Init() tea.Cmd {
	return nil
}

// Update handles the fetch result and esc-to-dismiss.
func (m HistoryModel) Update(msg tea.Msg) (HistoryModel, tea.Cmd) {
	switch msg := msg.(type) {
	case HistoryFetchedMsg:
		m.runs = msg.Runs
		m.err = msg.Err
		m.loaded = true
		return m, nil
	case tea.KeyPressMsg:
		if msg.String() == "esc" {
			return m, func() tea.Msg { return OverlayDismissMsg{} }
		}
	}
	return m, nil
}

// View renders the history panel. Phase 1 prints a simple title + status
// line so the dismiss loop and fetch plumbing can be exercised end-to-end
// before the table-rendering work in later phases.
func (m HistoryModel) View() string {
	var body strings.Builder

	body.WriteString(" Run History\n\n")

	switch {
	case m.err != nil:
		fmt.Fprintf(&body, "  Error: %s\n", m.err)
	case !m.loaded:
		body.WriteString("  Loading...\n")
	case len(m.runs) == 0:
		body.WriteString("  No runs recorded yet.\n")
	default:
		fmt.Fprintf(&body, "  %d run(s) recorded — table view lands in Phase 2.\n", len(m.runs))
	}

	body.WriteString("\n  Esc=close")

	return style.PanelBorderStyle.
		Width(m.width).
		Height(m.height).
		Render(body.String())
}
