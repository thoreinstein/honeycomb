package overlay

import (
	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/substrate"
)

// OverlayDismissMsg signals the root model to close the active overlay.
type OverlayDismissMsg struct{}

// StatusFetchedMsg carries substrate health check results.
type StatusFetchedMsg struct {
	Services []substrate.ServiceStatus
	Err      error
}

// HistoryFetchedMsg carries pipeline run history results from a RunStore
// List call. Runs is ordered by updated_at DESC (most recent first) to match
// the store contract; Err is non-nil on any store failure and causes the
// overlay to surface an error body instead of the table.
type HistoryFetchedMsg struct {
	Runs []broker.RunRecord
	Err  error
}

// RunSelectedMsg is emitted when the operator presses Enter on a history
// row. Phase 3 routes this to a toast for visual confirmation; later work
// will swap the handler for a detail view. Carrying just the RunID keeps
// the message small — detail lookups re-query the store.
type RunSelectedMsg struct {
	RunID string
}
