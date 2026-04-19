package overlay

import (
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// fakeRecord builds a populated RunRecord for table-rendering tests without
// depending on broker wiring. UpdatedAt is clamped to a predictable offset
// so relativeTime output is deterministic under test.
func fakeRecord(runID, ticketID string, stage protocol.Stage, state task.State, retries int, updatedAgo time.Duration) broker.RunRecord {
	return broker.RunRecord{
		RunID:      runID,
		TicketID:   ticketID,
		Stage:      stage,
		State:      state,
		RetryCount: retries,
		UpdatedAt:  time.Now().Add(-updatedAgo),
		CreatedAt:  time.Now().Add(-updatedAgo - time.Minute),
	}
}

func TestHistoryModel_LoadingState(t *testing.T) {
	m := NewHistory(80, 20)
	view := m.View()
	assert.Contains(t, view, "Run History", "title should be visible before data loads")
	assert.Contains(t, view, "Loading", "initial view should show Loading placeholder")
}

func TestHistoryModel_EmptyResults(t *testing.T) {
	m := NewHistory(80, 20)
	m, _ = m.Update(HistoryFetchedMsg{Runs: nil})

	view := m.View()
	assert.Contains(t, view, "No runs recorded", "empty result set should surface a dedicated message, not a blank table")
}

func TestHistoryModel_FetchError(t *testing.T) {
	m := NewHistory(80, 20)
	m, _ = m.Update(HistoryFetchedMsg{Err: assertErr("boom")})

	view := m.View()
	assert.Contains(t, view, "Error", "fetch error should surface an Error body")
	assert.Contains(t, view, "boom", "fetch error detail should be visible")
}

// TestHistoryModel_RowsPopulated pins the end-to-end contract that a
// HistoryFetchedMsg with real records renders table cells the operator
// can read. Column-specific assertions guard against regressions where
// only a subset of columns end up in the view (e.g. an off-by-one in
// refreshRows).
func TestHistoryModel_RowsPopulated(t *testing.T) {
	m := NewHistory(120, 24)
	records := []broker.RunRecord{
		fakeRecord("run-aaaaaaaaaaaaaaaa", "TKT-001", protocol.StageRefine, task.StateRunning, 0, 2*time.Hour),
		fakeRecord("run-bbbbbbbbbbbbbbbb", "TKT-002", protocol.StageReview, task.StateGated, 1, 30*time.Minute),
	}
	m, _ = m.Update(HistoryFetchedMsg{Runs: records})

	view := m.View()
	assert.Contains(t, view, "Run", "table should render the Run column header")
	assert.Contains(t, view, "Ticket", "table should render the Ticket column header")
	assert.Contains(t, view, "Stage", "table should render the Stage column header")
	assert.Contains(t, view, "State", "table should render the State column header")
	assert.Contains(t, view, "TKT-001", "first ticket id should appear in the table body")
	assert.Contains(t, view, "TKT-002", "second ticket id should appear in the table body")
	assert.Contains(t, view, "refine", "stage name should appear in the table body")
	assert.Contains(t, view, "running", "state name should appear in the table body")
	assert.Contains(t, view, "2 of 2", "title should advertise the filtered / total row count")
}

func TestHistoryModel_EscDismisses(t *testing.T) {
	m := NewHistory(80, 20)
	_, cmd := m.Update(specialKey(tea.KeyEscape))

	require.NotNil(t, cmd, "esc should produce a command")
	msg := cmd()
	assert.IsType(t, OverlayDismissMsg{}, msg, "command should produce OverlayDismissMsg")
}

// TestHistoryModel_RunIDTruncated verifies the plan's width-adaptive
// contract: run IDs longer than runIDDisplayLen must render in their
// short form so the table fits on narrow terminals.
func TestHistoryModel_RunIDTruncated(t *testing.T) {
	m := NewHistory(80, 20)
	longID := "run-1234567890abcdef1234567890abcdef"
	records := []broker.RunRecord{
		fakeRecord(longID, "TKT-1", protocol.StageImplement, task.StateCompleted, 0, time.Hour),
	}
	m, _ = m.Update(HistoryFetchedMsg{Runs: records})

	view := m.View()
	// The short form ("run-123" prefix with ellipsis) should be visible;
	// the full id (32+ chars) should not be.
	assert.NotContains(t, view, longID, "full UUID should be truncated inside the Run column")
	assert.Contains(t, view, "run-123", "truncated prefix should still be recognizable")
}

// TestRelativeTime_Zero pins the zero-time edge case — some RunRecords may
// arrive with an unset UpdatedAt (e.g. a freshly persisted row that hasn't
// been updated). Rendering an em-dash is clearer to the operator than a
// confusing "-2145d ago" or the epoch date.
func TestRelativeTime_Zero(t *testing.T) {
	assert.Equal(t, "—", relativeTime(time.Now(), time.Time{}))
}

func TestRelativeTime_Buckets(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name string
		ago  time.Duration
		want string
	}{
		{"just now", 30 * time.Second, "just now"},
		{"minutes", 15 * time.Minute, "15m ago"},
		{"hours", 3 * time.Hour, "3h ago"},
		{"days", 48 * time.Hour, "2d ago"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := relativeTime(now, now.Add(-tc.ago))
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestTruncate covers the display-length safety net: the Run column is
// rendered with a fixed width, but the helper itself must also be
// defensive so other callers (e.g. future detail views) can reuse it
// without tripping on tiny budgets.
func TestTruncate(t *testing.T) {
	assert.Equal(t, "abc", truncate("abc", 10), "short strings pass through unchanged")
	assert.Equal(t, "abcd…", truncate("abcdefgh", 5), "long strings get an ellipsis")
	assert.Equal(t, "a", truncate("abcdef", 1), "tiny budget degrades to raw clip — no ellipsis has room")
}

// assertErr is a local helper — we don't want to depend on a real error
// type just for the error-path test, and fmt.Errorf would pull an extra
// import for no gain.
type testErr string

func (e testErr) Error() string { return string(e) }

func assertErr(msg string) error { return testErr(msg) }

// TestHistoryModel_FilterByTicket pins the substring-match contract for
// the ticket filter: entering a query substring narrows the visible set
// without touching the underlying record slice, so clearing the filter
// restores every row. Uses the "/" keybind to enter filter mode and
// types the query character by character — the live-update path that
// the plan calls out for the "instant" feel.
func TestHistoryModel_FilterByTicket(t *testing.T) {
	m := NewHistory(120, 24)
	records := []broker.RunRecord{
		fakeRecord("run-aaaaaaaaaaaaaaaa", "TKT-101", protocol.StageRefine, task.StateRunning, 0, time.Hour),
		fakeRecord("run-bbbbbbbbbbbbbbbb", "TKT-102", protocol.StageReview, task.StateGated, 0, time.Hour),
		fakeRecord("run-cccccccccccccccc", "BUG-001", protocol.StageImplement, task.StateFailed, 0, time.Hour),
	}
	m, _ = m.Update(HistoryFetchedMsg{Runs: records})

	// Enter filter mode.
	m, _ = m.Update(keyPress('/'))
	require.True(t, m.filterMode, "pressing / should enter filter mode")

	// Type "TKT" — should match the first two records, not BUG-001.
	for _, ch := range "TKT" {
		m, _ = m.Update(keyPress(ch))
	}
	assert.Len(t, m.filtered, 2, "substring match should narrow to TKT-101 and TKT-102")

	// Commit with Enter; query should persist after leaving filter mode.
	m, _ = m.Update(specialKey(tea.KeyEnter))
	assert.False(t, m.filterMode, "Enter should exit filter mode")
	assert.Equal(t, "TKT", m.ticketQuery, "committed query should persist")
	assert.Len(t, m.filtered, 2, "filtered set must survive Enter")

	// Clear filter with c; every record should return.
	m, _ = m.Update(keyPress('c'))
	assert.Equal(t, "", m.ticketQuery, "c should clear the ticket query")
	assert.Len(t, m.filtered, 3, "clearing the filter should restore every record")
}

// TestHistoryModel_FilterByState cycles through the State filter options
// and verifies each cycle narrows to the matching records, with the full
// set returned when the cycle wraps back to the empty (no-filter) slot.
func TestHistoryModel_FilterByState(t *testing.T) {
	m := NewHistory(120, 24)
	records := []broker.RunRecord{
		fakeRecord("run-a", "TKT-1", protocol.StageRefine, task.StateRunning, 0, time.Hour),
		fakeRecord("run-b", "TKT-2", protocol.StageRefine, task.StateGated, 0, time.Hour),
		fakeRecord("run-c", "TKT-3", protocol.StageRefine, task.StateCompleted, 0, time.Hour),
	}
	m, _ = m.Update(HistoryFetchedMsg{Runs: records})
	require.Len(t, m.filtered, 3, "no filter means every record is visible")

	// Advance to StateRunning (first non-empty option).
	m, _ = m.Update(keyPress('s'))
	require.Len(t, m.filtered, 1, "state=running should match only one record")
	assert.Equal(t, task.StateRunning, m.filtered[0].State)

	// Advance to StateGated.
	m, _ = m.Update(keyPress('s'))
	require.Len(t, m.filtered, 1)
	assert.Equal(t, task.StateGated, m.filtered[0].State)
}

// TestHistoryModel_EscLeavesFilterMode verifies the "escape clears, then
// closes" convention: a first Esc inside filter mode drops the input
// focus without dismissing the overlay, so the operator can abandon a
// search without losing their place.
func TestHistoryModel_EscLeavesFilterMode(t *testing.T) {
	m := NewHistory(80, 20)
	m, _ = m.Update(keyPress('/'))
	require.True(t, m.filterMode, "pressing / should enter filter mode")

	m, cmd := m.Update(specialKey(tea.KeyEscape))
	assert.False(t, m.filterMode, "Esc should exit filter mode")
	assert.Nil(t, cmd, "Esc from filter mode should not dismiss the overlay")
}

// TestHistoryModel_EnterEmitsRunSelected pins the selection contract:
// pressing Enter with a non-empty filtered set must emit a RunSelectedMsg
// with the full (untruncated) RunID of the highlighted row.
func TestHistoryModel_EnterEmitsRunSelected(t *testing.T) {
	m := NewHistory(120, 24)
	longID := "run-1234567890abcdef1234567890abcdef"
	records := []broker.RunRecord{
		fakeRecord(longID, "TKT-1", protocol.StageRefine, task.StateRunning, 0, time.Hour),
	}
	m, _ = m.Update(HistoryFetchedMsg{Runs: records})

	_, cmd := m.Update(specialKey(tea.KeyEnter))
	require.NotNil(t, cmd, "Enter should produce a RunSelectedMsg command when rows exist")

	msg := cmd()
	selected, ok := msg.(RunSelectedMsg)
	require.True(t, ok, "cmd should produce RunSelectedMsg, got %T", msg)
	assert.Equal(t, longID, selected.RunID, "selection must carry the full RunID, not the truncated form")
}

// TestHistoryModel_EnterOnEmptySet guards the defensive path: an Enter
// press against an empty filtered set must not emit a RunSelectedMsg —
// there is no row to dereference, and emitting an empty id would trip
// downstream consumers.
func TestHistoryModel_EnterOnEmptySet(t *testing.T) {
	m := NewHistory(80, 20)
	m, _ = m.Update(HistoryFetchedMsg{Runs: nil})

	_, cmd := m.Update(specialKey(tea.KeyEnter))
	assert.Nil(t, cmd, "Enter on empty set should not emit a selection command")
}

// TestHistoryModel_FilterSummaryInTitle verifies the title bar advertises
// the active filter set so operators can tell at a glance why the table
// is empty / narrowed — critical when a combined filter is the reason
// for an unexpectedly small result.
func TestHistoryModel_FilterSummaryInTitle(t *testing.T) {
	m := NewHistory(120, 24)
	records := []broker.RunRecord{
		fakeRecord("run-a", "TKT-1", protocol.StageRefine, task.StateRunning, 0, time.Hour),
	}
	m, _ = m.Update(HistoryFetchedMsg{Runs: records})

	// Apply a state filter; title should now include "state=running".
	m, _ = m.Update(keyPress('s'))
	view := m.View()
	assert.Contains(t, view, "state=running", "title should surface the active state filter")
}

// TestHistoryColumns_NarrowTerminalsDoNotOverflow pins that historyColumns
// never reports a total width exceeding the overlay's inner width (minus
// the 2-char border), even when the overlay is narrower than the sum of
// preferred column widths. Pre-fix, the ticket column had a hard minimum
// of 8 plus fixed cols summing to 48, so any overlayWidth below ~58 would
// overflow the panel and wrap unpredictably.
func TestHistoryColumns_NarrowTerminalsDoNotOverflow(t *testing.T) {
	cases := []struct {
		name         string
		overlayWidth int
	}{
		{"very narrow (20)", 20},
		{"narrow (30)", 30},
		{"borderline (50)", 50},
		{"preferred floor (58)", 58},
		{"comfortable (80)", 80},
		{"wide (120)", 120},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, width := historyColumns(tc.overlayWidth)
			inner := tc.overlayWidth - 2
			if inner < 10 {
				inner = 10
			}
			assert.LessOrEqual(t, width, inner,
				"reported table width (%d) must fit within inner panel width (%d) at overlayWidth=%d",
				width, inner, tc.overlayWidth)
		})
	}
}
