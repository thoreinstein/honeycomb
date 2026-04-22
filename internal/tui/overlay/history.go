package overlay

import (
	"context"
	"fmt"
	"strings"
	"time"

	"charm.land/bubbles/v2/table"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// runIDDisplayLen is the fixed width of the run_id column in the table.
// Run IDs are UUIDs — 8 characters is enough to disambiguate in practice
// and fits comfortably on narrow terminals. Longer ids are truncated in
// the table cell; the full id still ships in RunSelectedMsg so downstream
// consumers get the unabridged value.
const runIDDisplayLen = 8

// stateFilterOptions is the cycle order for the State filter. The first
// entry ("") means "no state filter" — the overlay starts there, tapping
// 's' advances to the next option, wrapping back to "" after the last.
//
// We hard-code the set (rather than deriving from the observed records)
// so operators can cycle to a filter even on empty datasets — useful when
// the first fetch returned nothing and they want to narrow a retry.
var stateFilterOptions = []task.State{
	"",
	task.StateRunning,
	task.StateGated,
	task.StateFailed,
	task.StateCompleted,
	task.StateCancelled,
	task.StateQueued,
	task.StateRouting,
}

// stageFilterOptions mirrors stateFilterOptions for the Stage axis. Same
// design rationale: hard-coded so operators can always cycle, even on
// empty datasets.
var stageFilterOptions = []protocol.Stage{
	"",
	protocol.StageRefine,
	protocol.StageAnalyze,
	protocol.StageImplement,
	protocol.StageReview,
	protocol.StageCompound,
}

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
	// filtered is the subset of runs currently displayed in the table.
	// Rebuilt whenever a filter changes. Kept on the model so selection
	// indices can be mapped back to the source record without scanning.
	filtered []broker.RunRecord
	// err holds the most recent fetch error, if any. When non-nil the
	// view renders an error body instead of the table.
	err error
	// loaded flips to true after the first HistoryFetchedMsg so the
	// empty-state message ("Loading...") only appears before data
	// arrives.
	loaded bool
	table  table.Model

	// Interactive filter state. filterMode gates whether the textinput
	// owns keystrokes; outside of filter mode keys route to table
	// navigation. ticketQuery is a substring match against TicketID;
	// stateIdx and stageIdx cycle through the hard-coded option lists.
	filterMode  bool
	ticketQuery string
	ticketInput textinput.Model
	stateIdx    int
	stageIdx    int

	width  int
	height int
}

// NewHistory creates an empty HistoryModel sized for an overlay panel of
// width x height. The actual row data arrives via HistoryFetchedMsg; the
// table starts with zero rows so the viewport can already render the
// header/border on first paint.
func NewHistory(width, height int) HistoryModel {
	cols, tableWidth := historyColumns(width)
	tableHeight := historyTableHeight(height)

	t := table.New(
		table.WithColumns(cols),
		table.WithFocused(true),
		table.WithWidth(tableWidth),
		table.WithHeight(tableHeight),
	)
	t.SetStyles(historyTableStyles())

	ti := textinput.New()
	ti.Placeholder = "substring match on ticket id"
	ti.CharLimit = 128
	ti.SetWidth(tableWidth - 10)

	return HistoryModel{
		table:       t,
		ticketInput: ti,
		width:       width,
		height:      height,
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

// Update handles the fetch result, table navigation, filter-mode text
// input, filter cycling, selection, and esc-to-dismiss.
//
// Key routing:
//
//   - Esc:     exit filter mode (if active), otherwise dismiss overlay.
//   - /, f:    enter filter mode — ticket substring search.
//   - Enter:   exit filter mode (commit query), or select highlighted row.
//   - s:       cycle state filter (outside filter mode).
//   - S:       cycle stage filter (outside filter mode).
//   - others:  textinput (filter mode) or table (normal mode).
func (m HistoryModel) Update(msg tea.Msg) (HistoryModel, tea.Cmd) {
	switch msg := msg.(type) {
	case HistoryFetchedMsg:
		m.runs = msg.Runs
		m.err = msg.Err
		m.loaded = true
		m.applyFilters()
		return m, nil

	case tea.KeyPressMsg:
		return m.handleKey(msg)
	}

	if m.filterMode {
		var cmd tea.Cmd
		m.ticketInput, cmd = m.ticketInput.Update(msg)
		return m, cmd
	}

	var cmd tea.Cmd
	m.table, cmd = m.table.Update(msg)
	return m, cmd
}

// handleKey centralises key-press handling so filter/navigation/selection
// routing stays in one place. Extracting it keeps Update narrow enough to
// reason about without deeply nested switches.
func (m HistoryModel) handleKey(msg tea.KeyPressMsg) (HistoryModel, tea.Cmd) {
	keyStr := msg.String()

	// Esc exits filter mode without dismissing; a second Esc closes the
	// overlay. This matches other "escape clears, then closes" conventions.
	if keyStr == "esc" {
		if m.filterMode {
			m.filterMode = false
			m.ticketInput.Blur()
			return m, nil
		}
		return m, func() tea.Msg { return OverlayDismissMsg{} }
	}

	// Enter: commit filter (if in filter mode) or select the highlighted
	// row. Selecting in filter mode would conflict with "press Enter to
	// dismiss the text input", so we treat Enter as the filter-commit
	// action whenever the input owns focus.
	if keyStr == "enter" {
		if m.filterMode {
			m.filterMode = false
			m.ticketInput.Blur()
			m.ticketQuery = strings.TrimSpace(m.ticketInput.Value())
			m.applyFilters()
			return m, nil
		}
		return m, m.emitSelection()
	}

	if m.filterMode {
		var cmd tea.Cmd
		m.ticketInput, cmd = m.ticketInput.Update(msg)
		// The query is live — every keystroke re-derives the visible
		// rows so the table updates as the operator types.
		m.ticketQuery = strings.TrimSpace(m.ticketInput.Value())
		m.applyFilters()
		return m, cmd
	}

	switch keyStr {
	case "/", "f":
		m.filterMode = true
		m.ticketInput.SetValue(m.ticketQuery)
		m.ticketInput.CursorEnd()
		return m, m.ticketInput.Focus()
	case "s":
		m.stateIdx = (m.stateIdx + 1) % len(stateFilterOptions)
		m.applyFilters()
		return m, nil
	case "S":
		m.stageIdx = (m.stageIdx + 1) % len(stageFilterOptions)
		m.applyFilters()
		return m, nil
	case "c":
		// Clear every filter in one keystroke. Shortens the common
		// "back to everything" flow from 3-4 taps to 1.
		m.ticketQuery = ""
		m.ticketInput.Reset()
		m.stateIdx = 0
		m.stageIdx = 0
		m.applyFilters()
		return m, nil
	}

	var cmd tea.Cmd
	m.table, cmd = m.table.Update(msg)
	return m, cmd
}

// emitSelection returns a tea.Cmd that produces a RunSelectedMsg for the
// currently-highlighted row, or nil when the table is empty. The full
// RunID (not the truncated display form) is forwarded so downstream
// consumers can look up the record.
func (m HistoryModel) emitSelection() tea.Cmd {
	cursor := m.table.Cursor()
	if cursor < 0 || cursor >= len(m.filtered) {
		return nil
	}
	runID := m.filtered[cursor].RunID
	return func() tea.Msg { return RunSelectedMsg{RunID: runID} }
}

// View renders the history panel: title + filter-status row, optional
// filter input, the table (or a placeholder when empty), and a hint line.
func (m HistoryModel) View() string {
	var body strings.Builder

	body.WriteString(" Run History")
	if m.loaded && m.err == nil {
		fmt.Fprintf(&body, "  (%d of %d)", len(m.filtered), len(m.runs))
	}
	if summary := m.filterSummary(); summary != "" {
		fmt.Fprintf(&body, "  %s", summary)
	}
	body.WriteString("\n")

	switch {
	case m.err != nil:
		fmt.Fprintf(&body, "\n  Error: %s\n", m.err)
	case !m.loaded:
		body.WriteString("\n  Loading...\n")
	case len(m.runs) == 0:
		body.WriteString("\n  No runs recorded yet.\n")
	case len(m.filtered) == 0:
		body.WriteString("\n  No runs match the current filters.\n")
	default:
		body.WriteString(m.table.View())
		body.WriteString("\n")
	}

	if m.filterMode {
		fmt.Fprintf(&body, "\n ticket: %s\n", m.ticketInput.View())
		body.WriteString(" Enter=apply  Esc=cancel")
	} else {
		body.WriteString("\n j/k=scroll  g/G=top/bottom  /=filter  s=state  S=stage  c=clear  Enter=select  Esc=close")
	}

	// Overlays use OverlayBorderStyle (Highlight / purple) so the modal
	// reads as a distinct visual layer above the dimmed workspace.
	return style.OverlayBorderStyle.
		Width(m.width).
		Height(m.height).
		Render(body.String())
}

// filterSummary returns a compact "filters: …" string for the title row.
// Empty when no filter is active so the line doesn't grow needlessly.
func (m HistoryModel) filterSummary() string {
	var parts []string
	if m.ticketQuery != "" {
		parts = append(parts, "ticket~"+m.ticketQuery)
	}
	if s := stateFilterOptions[m.stateIdx]; s != "" {
		parts = append(parts, "state="+string(s))
	}
	if s := stageFilterOptions[m.stageIdx]; s != "" {
		parts = append(parts, "stage="+string(s))
	}
	if len(parts) == 0 {
		return ""
	}
	return "filters: " + strings.Join(parts, " ")
}

// applyFilters walks m.runs and populates m.filtered with every record
// that matches the active filters, then rebuilds the table rows. Called
// after every filter change so keystrokes feel instant.
func (m *HistoryModel) applyFilters() {
	stateFilter := stateFilterOptions[m.stateIdx]
	stageFilter := stageFilterOptions[m.stageIdx]
	query := strings.ToLower(m.ticketQuery)

	filtered := m.filtered[:0]
	if cap(filtered) < len(m.runs) {
		filtered = make([]broker.RunRecord, 0, len(m.runs))
	}
	for _, r := range m.runs {
		if query != "" && !strings.Contains(strings.ToLower(r.TicketID), query) {
			continue
		}
		if stateFilter != "" && r.State != stateFilter {
			continue
		}
		if stageFilter != "" && r.Stage != stageFilter {
			continue
		}
		filtered = append(filtered, r)
	}
	m.filtered = filtered
	m.rebuildRows()
}

// rebuildRows refreshes the table rows from m.filtered. Kept separate
// from applyFilters so future callers (e.g. a "sort by column" feature)
// can re-render without re-filtering.
func (m *HistoryModel) rebuildRows() {
	rows := make([]table.Row, 0, len(m.filtered))
	now := time.Now()
	for _, r := range m.filtered {
		rows = append(rows, table.Row{
			truncate(r.RunID, runIDDisplayLen),
			r.TicketID,
			string(r.Stage),
			string(r.State),
			relativeTime(now, r.UpdatedAt),
			fmt.Sprintf("%d", r.RetryCount),
		})
	}
	m.table.SetRows(rows)
	// Clamp the cursor: shrinking the row count can leave the highlight
	// past the end, which the table model tolerates silently but renders
	// as an invisible selection on Enter.
	if cursor := m.table.Cursor(); cursor >= len(rows) && len(rows) > 0 {
		m.table.SetCursor(len(rows) - 1)
	}
}

// historyColumns returns the column definitions and computed table width
// for a panel of the given outer overlay width. Columns are sized so the
// common case (wide terminals) gets comfortable padding, while narrow
// terminals still show every column without horizontal scrolling — the
// flexible column (ticket) absorbs the slack.
func historyColumns(overlayWidth int) (cols []table.Column, width int) {
	// The overlay reserves 2 chars for the border. The table renders its
	// own 1-char gutter between cells, so budget accordingly.
	inner := overlayWidth - 2
	if inner < 10 {
		inner = 10
	}

	// Preferred widths for wide terminals. On narrow terminals the ticket
	// column absorbs slack first, then the less-info-dense fixed columns
	// shrink to their floors. If even the floors overflow, columns are
	// dropped from the right (least-informative first) until Run + Ticket
	// alone fit — those two are the non-negotiable minimum for the table
	// to be useful.
	runColW := 10 // 8-char id + 2-char padding
	stageColW := 10
	stateColW := 10
	timeColW := 10
	retryColW := 8
	const minTicketColW = 4

	fixedW := runColW + stageColW + stateColW + timeColW + retryColW
	ticketColW := inner - fixedW

	if ticketColW < minTicketColW {
		// Tight: clamp ticket to its floor, then shrink the less-critical
		// fixed columns progressively to claw back the overflow.
		ticketColW = minTicketColW
		shortfall := (fixedW + ticketColW) - inner
		trim := func(col *int, floor int) {
			if shortfall <= 0 {
				return
			}
			take := *col - floor
			if take > shortfall {
				take = shortfall
			}
			if take > 0 {
				*col -= take
				shortfall -= take
			}
		}
		// Order by info-density (sparsest first).
		trim(&retryColW, 4)
		trim(&timeColW, 5)
		trim(&stateColW, 6)
		trim(&stageColW, 6)
		trim(&runColW, 6)
	}

	type colDef struct {
		title string
		width int
	}
	defs := []colDef{
		{"Run", runColW},
		{"Ticket", ticketColW},
		{"Stage", stageColW},
		{"State", stateColW},
		{"Updated", timeColW},
		{"Retries", retryColW},
	}

	// Sum widths; if we still overflow after the shrink phase, drop
	// columns from the right until the total fits. Always keep at least
	// Run + Ticket (len > 2 guard) — those two are the table's core
	// identity and are no worse than an empty panel.
	total := 0
	for _, d := range defs {
		total += d.width
	}
	for total > inner && len(defs) > 2 {
		total -= defs[len(defs)-1].width
		defs = defs[:len(defs)-1]
	}

	cols = make([]table.Column, len(defs))
	for i, d := range defs {
		cols[i] = table.Column{Title: d.title, Width: d.width}
	}
	width = total
	return cols, width
}

// historyTableHeight returns the usable table height (rows of data +
// header) for a panel of the given outer height. The overlay reserves
// space for the border (2 rows), the title, and the hint footer.
func historyTableHeight(overlayHeight int) int {
	// border (2) + title row (1) + blank above table (0 — absorbed) +
	// blank + hint (1) + blank + hint (1) ~= 5 rows of overhead. Guard
	// against tiny terminals with a sane floor.
	h := overlayHeight - 5
	if h < 3 {
		h = 3
	}
	return h
}

// historyTableStyles returns a styling set that matches the rest of the
// overlay palette: bold header, subdued default rows, primary-accented
// selected row.
func historyTableStyles() table.Styles {
	s := table.DefaultStyles()
	theme := style.CurrentTheme()
	s.Header = s.Header.
		Foreground(theme.Primary).
		Bold(true).
		BorderBottom(true)
	s.Selected = s.Selected.
		Foreground(theme.BackgroundSecondary).
		Background(theme.Primary).
		Bold(false)
	return s
}

// truncate clips s to at most n runes, inserting an ellipsis "…" when a
// character was dropped. Works on runes rather than bytes so multi-byte
// text (UUID hex is ASCII, but ticket ids and stages may not be) stays
// valid.
func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	if n <= 1 {
		return string(r[:n])
	}
	return string(r[:n-1]) + "…"
}

// relativeTime formats an updated-at timestamp relative to now, e.g.
// "2h ago" or "3d ago". Matches the plan's brief to save column width
// on narrow terminals. Zero timestamps render as "—" to keep columns
// visibly non-empty even when the store has not populated updated_at.
func relativeTime(now, t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	d := now.Sub(t)
	if d < 0 {
		return "just now"
	}
	switch {
	case d < time.Minute:
		return "just now"
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d/time.Minute))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d/time.Hour))
	default:
		return fmt.Sprintf("%dd ago", int(d/(24*time.Hour)))
	}
}
