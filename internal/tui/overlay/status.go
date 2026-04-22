package overlay

import (
	"fmt"
	"strings"

	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// StatusModel displays substrate service health and optional pipeline task info.
type StatusModel struct {
	services []substrate.ServiceStatus
	taskInfo string // active pipeline task summary, or empty
	err      error
	width    int
	height   int
	loaded   bool
}

// NewStatus creates an empty StatusModel with loaded=false.
func NewStatus(width, height int) StatusModel {
	return StatusModel{
		width:  width,
		height: height,
	}
}

// SetTaskInfo sets the active pipeline task summary displayed below service health.
func (m StatusModel) SetTaskInfo(info string) StatusModel {
	m.taskInfo = info
	return m
}

// FetchStatusCmd returns a tea.Cmd that calls mgr.Status() and returns a StatusFetchedMsg.
func FetchStatusCmd(mgr *substrate.Manager) tea.Cmd {
	return func() tea.Msg {
		statuses := mgr.Status()
		return StatusFetchedMsg{Services: statuses}
	}
}

// Init returns nil; the fetch command is issued by the caller.
func (m StatusModel) Init() tea.Cmd {
	return nil
}

// Update handles StatusFetchedMsg and esc key dismissal.
func (m StatusModel) Update(msg tea.Msg) (StatusModel, tea.Cmd) {
	switch msg := msg.(type) {
	case StatusFetchedMsg:
		m.services = msg.Services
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

// View renders the substrate status panel.
func (m StatusModel) View() string {
	var body strings.Builder

	body.WriteString(" Substrate Status\n")

	if !m.loaded {
		body.WriteString("\n  Loading...\n")
	} else if m.err != nil {
		fmt.Fprintf(&body, "\n  Error: %s\n", m.err)
	} else {
		body.WriteString("\n")
		for _, svc := range m.services {
			if svc.Healthy {
				line := fmt.Sprintf("  %s %-10s healthy", style.StageCompletedStyle.Render("\u2713"), svc.Name)
				body.WriteString(line + "\n")
			} else {
				errMsg := svc.Error
				if errMsg == "" {
					errMsg = "unhealthy"
				}
				line := fmt.Sprintf("  %s %-10s %s", style.StageFailedStyle.Render("\u2717"), svc.Name, errMsg)
				body.WriteString(line + "\n")
			}
		}
	}

	if m.taskInfo != "" {
		fmt.Fprintf(&body, "\n  Pipeline: %s\n", m.taskInfo)
	}

	// Overlays use OverlayBorderStyle (Highlight / purple) so the modal
	// reads as its own visual layer, distinct from the Muted/Subtle
	// borders the dimmed workspace panels are wearing beneath it.
	return style.OverlayBorderStyle.
		Width(m.width).
		Height(m.height).
		Render(body.String())
}
