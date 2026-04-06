package pipeline

import (
	"fmt"
	"strings"
	"time"

	"charm.land/lipgloss/v2"

	"github.com/theappiary/honeycomb/internal/tui/style"
)

// stageIcon returns the display icon for a given stage state.
func stageIcon(state StageState) string {
	switch state {
	case StateRunning:
		return style.StageRunningStyle.Render("\u25b6")
	case StateCompleted:
		return style.StageCompletedStyle.Render("\u25cf")
	case StateFailed:
		return style.StageFailedStyle.Render("\u2717")
	case StateGated:
		return style.StageGatedStyle.Render("\u23f8")
	default:
		return style.StagePendingStyle.Render("\u25cb")
	}
}

// stageStatus returns the right-side status indicator for a stage.
func stageStatus(state StageState) string {
	switch state {
	case StateCompleted:
		return style.StageCompletedStyle.Render("\u2713")
	case StateFailed:
		return style.StageFailedStyle.Render("\u2717")
	case StateRunning:
		return style.StageRunningStyle.Render("\u23f1")
	default:
		return " "
	}
}

// gateIcon returns the display icon for a gate state.
func gateIcon(state GateState) string {
	switch state {
	case GateApproved:
		return style.GateApprovedStyle.Render("\u2713")
	case GateRejected:
		return style.GateRejectedStyle.Render("\u2717")
	default:
		return style.GateWaitingStyle.Render("\u2026")
	}
}

// formatDuration formats a duration as a compact elapsed string.
// Zero returns "". Under 1m: "0:05". Minutes: "2:34". Over 1h: "1:02:34".
func formatDuration(d time.Duration) string {
	if d <= 0 {
		return ""
	}

	totalSec := int(d.Seconds())
	hours := totalSec / 3600
	minutes := (totalSec % 3600) / 60
	seconds := totalSec % 60

	if hours > 0 {
		return fmt.Sprintf("%d:%02d:%02d", hours, minutes, seconds)
	}
	return fmt.Sprintf("%d:%02d", minutes, seconds)
}

// renderOverview renders the pipeline overview with all stages listed.
func (m Model) renderOverview() string {
	// Border consumes 2 chars on each side.
	const borderH = 2
	innerWidth := m.width - borderH
	if innerWidth < 20 {
		innerWidth = 40
	}

	header := fmt.Sprintf(" Pipeline: %s ", m.ticketID)

	var lines []string
	lines = append(lines, "")

	for i, si := range m.stages {
		name := string(si.Name)
		icon := stageIcon(si.State)
		status := stageStatus(si.State)
		elapsed := formatDuration(si.Elapsed)

		// Build the right side: status + space + elapsed (or just status).
		var right string
		if elapsed != "" {
			right = status + "  " + elapsed
		} else if si.State != StatePending {
			right = status
		}

		// Calculate dot leader length.
		// "  {icon} {name} " = 2 + iconWidth(~1) + 1 + len(name) + 1
		// We use lipgloss.Width for the icon since it may contain ANSI codes.
		prefix := "  " + icon + " "
		prefixWidth := lipgloss.Width(prefix) + len(name) + 1
		rightWidth := lipgloss.Width(right)

		dotsLen := innerWidth - prefixWidth - rightWidth - 1
		if dotsLen < 1 {
			dotsLen = 1
		}

		dots := style.StagePendingStyle.Render(strings.Repeat("\u00b7", dotsLen))

		var line string
		if right != "" {
			line = prefix + name + " " + dots + " " + right
		} else {
			line = prefix + name
		}

		// Apply selected style if this is the cursor position.
		if i == m.cursor {
			line = style.StageSelectedStyle.Render(line)
		}

		lines = append(lines, line)

		// Gate line, if applicable.
		if si.HasGate {
			gateText := fmt.Sprintf("    \u251c\u2500 gate: %s %s", si.GateState, gateIcon(si.GateState))
			lines = append(lines, gateText)
		}
	}

	lines = append(lines, "")

	body := strings.Join(lines, "\n")

	panel := style.PanelBorderStyle.
		Width(innerWidth).
		Height(m.height - borderH).
		BorderTop(true).
		BorderBottom(true).
		BorderLeft(true).
		BorderRight(true).
		Render(body)

	// Inject the header into the top border.
	if len(header) > 0 && len(panel) > 0 {
		panel = injectBorderTitle(panel, header)
	}

	return panel
}

// injectBorderTitle replaces part of the first line of a bordered panel with
// a title string, keeping the rounded border characters intact.
func injectBorderTitle(panel, title string) string {
	lines := strings.SplitN(panel, "\n", 2)
	if len(lines) == 0 {
		return panel
	}

	top := []rune(lines[0])
	titleRunes := []rune(title)

	// Start injecting after the border corner + one border char.
	const insertAt = 2
	if len(top) < insertAt+len(titleRunes) {
		return panel
	}

	for i, r := range titleRunes {
		top[insertAt+i] = r
	}

	if len(lines) == 2 {
		return string(top) + "\n" + lines[1]
	}
	return string(top)
}

// renderDetail renders the drill-in detail view for a single stage.
func (m Model) renderDetail() string {
	const borderH = 2
	innerWidth := m.width - borderH
	if innerWidth < 20 {
		innerWidth = 40
	}

	header := fmt.Sprintf(" %s ", m.detailStage)
	hint := style.StagePendingStyle.Render("Esc to return")

	body := header + "\n" + hint + "\n\n" + m.detail.View()

	panel := style.PanelBorderStyle.
		Width(innerWidth).
		Height(m.height - borderH).
		BorderTop(true).
		BorderBottom(true).
		BorderLeft(true).
		BorderRight(true).
		Render(body)

	return panel
}
