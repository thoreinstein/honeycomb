package tui

import "charm.land/lipgloss/v2"

var (
	// Message roles.
	UserStyle        = lipgloss.NewStyle().Foreground(lipgloss.Color("12")) // blue
	SystemStyle      = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))  // gray
	CoordinatorStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("10")) // green

	// Input area.
	InputPrompt    = lipgloss.NewStyle().Foreground(lipgloss.Color("12")).Bold(true)
	SeparatorStyle = lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
)
