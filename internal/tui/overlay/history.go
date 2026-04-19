package overlay

import (
	"context"
	"fmt"
	"strings"
	"time"

	"charm.land/bubbles/v2/table"
	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// runIDDisplayLen is the fixed width of the run_id column in the table.
// Run IDs are UUIDs — 8 characters is enough to disambiguate in practice
// and fits comfortably on narrow terminals. Longer ids are truncated in
// the table cell; the full id still ships in RunSelectedMsg so downstream
// consumers get the unabridged value.
const runIDDisplayLen = 8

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
	table  table.Model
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

	return HistoryModel{
		table:  t,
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

// Update handles the fetch result, table navigation, and esc-to-dismiss.
// The table sub-model is forwarded every key press so j/k/pgup/pgdn/g/G
// all drive the cursor.
func (m HistoryModel) Update(msg tea.Msg) (HistoryModel, tea.Cmd) {
	switch msg := msg.(type) {
	case HistoryFetchedMsg:
		m.runs = msg.Runs
		m.err = msg.Err
		m.loaded = true
		m.refreshRows()
		return m, nil
	case tea.KeyPressMsg:
		if msg.String() == "esc" {
			return m, func() tea.Msg { return OverlayDismissMsg{} }
		}
	}

	var cmd tea.Cmd
	m.table, cmd = m.table.Update(msg)
	return m, cmd
}

// View renders the history panel: title, status row (record count or
// error), the table (or a placeholder when empty), and a hint line.
func (m HistoryModel) View() string {
	var body strings.Builder

	body.WriteString(" Run History")
	if m.loaded && m.err == nil {
		fmt.Fprintf(&body, "  (%d runs)", len(m.runs))
	}
	body.WriteString("\n")

	switch {
	case m.err != nil:
		fmt.Fprintf(&body, "\n  Error: %s\n", m.err)
	case !m.loaded:
		body.WriteString("\n  Loading...\n")
	case len(m.runs) == 0:
		body.WriteString("\n  No runs recorded yet.\n")
	default:
		body.WriteString(m.table.View())
		body.WriteString("\n")
	}

	body.WriteString("\n j/k=scroll  g/G=top/bottom  Esc=close")

	return style.PanelBorderStyle.
		Width(m.width).
		Height(m.height).
		Render(body.String())
}

// refreshRows rebuilds the table row set from m.runs. Separated so Phase 3
// can reuse the same path when filters are applied (filter → derive visible
// rows → refreshRows).
func (m *HistoryModel) refreshRows() {
	rows := make([]table.Row, 0, len(m.runs))
	now := time.Now()
	for _, r := range m.runs {
		rows = append(rows, table.Row{
			truncate(r.RunID, runIDDisplayLen),
			truncateTicket(r.TicketID),
			string(r.Stage),
			string(r.State),
			relativeTime(now, r.UpdatedAt),
			fmt.Sprintf("%d", r.RetryCount),
		})
	}
	m.table.SetRows(rows)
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

	const (
		runColW   = 10 // 8-char id + 2-char padding
		stageColW = 10
		stateColW = 10
		timeColW  = 10
		retryColW = 8
	)

	fixedW := runColW + stageColW + stateColW + timeColW + retryColW
	ticketColW := inner - fixedW
	if ticketColW < 8 {
		ticketColW = 8
	}

	cols = []table.Column{
		{Title: "Run", Width: runColW},
		{Title: "Ticket", Width: ticketColW},
		{Title: "Stage", Width: stageColW},
		{Title: "State", Width: stateColW},
		{Title: "Updated", Width: timeColW},
		{Title: "Retries", Width: retryColW},
	}
	width = runColW + ticketColW + stageColW + stateColW + timeColW + retryColW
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

// truncateTicket returns a reasonable display form for a ticket id. We
// use the "Ticket" column width indirectly: truncation happens inside
// the table renderer, so we return the full value. The helper exists so
// Phase 3 can plug in filter-highlighting without churning the call
// site.
func truncateTicket(t string) string {
	return t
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
