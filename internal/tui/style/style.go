// Package style provides shared lipgloss styles for the Honeycomb TUI.
package style

import "charm.land/lipgloss/v2"

var (
	// Message roles.
	UserStyle        = lipgloss.NewStyle().Foreground(lipgloss.Color("12")) // blue
	SystemStyle      = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))  // gray
	CoordinatorStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("10")) // green

	// Input area.
	SeparatorStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))

	// Pipeline stage states.
	StagePendingStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))   // gray
	StageRunningStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("11"))  // yellow
	StageCompletedStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("10"))  // green
	StageFailedStyle    = lipgloss.NewStyle().Foreground(lipgloss.Color("9"))   // red
	StageAbortedStyle   = lipgloss.NewStyle().Foreground(lipgloss.Color("244")) // dimmed gray
	StageGatedStyle     = lipgloss.NewStyle().Foreground(lipgloss.Color("13"))  // magenta
	StageSelectedStyle  = lipgloss.NewStyle().Bold(true).Reverse(true)

	// Gate indicators.
	GateApprovedStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("10")) // green
	GateRejectedStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("9"))  // red
	GateWaitingStyle  = lipgloss.NewStyle().Foreground(lipgloss.Color("11")) // yellow

	// Panel borders.
	PanelBorderStyle = lipgloss.NewStyle().
				BorderStyle(lipgloss.RoundedBorder()).
				BorderForeground(lipgloss.Color("8"))
	PanelFocusedBorderStyle = lipgloss.NewStyle().
				BorderStyle(lipgloss.RoundedBorder()).
				BorderForeground(lipgloss.Color("12"))
)
