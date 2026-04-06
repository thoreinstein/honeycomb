package overlay

import "github.com/theappiary/honeycomb/internal/substrate"

// OverlayDismissMsg signals the root model to close the active overlay.
type OverlayDismissMsg struct{}

// StatusFetchedMsg carries substrate health check results.
type StatusFetchedMsg struct {
	Services []substrate.ServiceStatus
	Err      error
}
