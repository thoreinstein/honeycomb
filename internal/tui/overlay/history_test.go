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
	assert.Contains(t, view, "2 runs", "title should advertise the row count")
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
