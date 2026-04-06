package overlay

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// LogsTickMsg triggers a refresh of the logs viewport content.
type LogsTickMsg struct{}

// LogsModel is a Bubble Tea model that displays log records from a RingHandler
// in a scrollable viewport with level filtering.
type LogsModel struct {
	ring     *log.RingHandler
	viewport viewport.Model
	level    slog.Level
	width    int
	height   int
}

// NewLogs creates a LogsModel that reads from the given RingHandler.
// The viewport is sized to fit within a bordered panel of width x height.
func NewLogs(ring *log.RingHandler, width, height int) LogsModel {
	vp := viewport.New()
	vp.SoftWrap = true
	vpWidth := width - 2 // border left + right
	if vpWidth < 1 {
		vpWidth = 1
	}
	vpHeight := height - 4 // border top/bottom + title + hint
	if vpHeight < 1 {
		vpHeight = 1
	}
	vp.SetWidth(vpWidth)
	vp.SetHeight(vpHeight)

	m := LogsModel{
		ring:     ring,
		viewport: vp,
		level:    slog.LevelInfo,
		width:    width,
		height:   height,
	}
	m.rebuildContent()

	return m
}

// logsTickCmd returns a command that sends a LogsTickMsg after 1 second.
func logsTickCmd() tea.Cmd {
	return tea.Tick(time.Second, func(time.Time) tea.Msg {
		return LogsTickMsg{}
	})
}

// Init returns a tick command to start periodic log refresh.
func (m LogsModel) Init() tea.Cmd {
	return logsTickCmd()
}

// Update handles key presses for level filtering, scrolling, and dismissal.
// LogsTickMsg triggers periodic content refresh.
func (m LogsModel) Update(msg tea.Msg) (LogsModel, tea.Cmd) {
	switch msg := msg.(type) {
	case LogsTickMsg:
		m.rebuildContent()
		return m, logsTickCmd()
	case tea.KeyPressMsg:
		switch msg.String() {
		case "d":
			m.level = slog.LevelDebug
			m.rebuildContent()
			return m, nil
		case "i":
			m.level = slog.LevelInfo
			m.rebuildContent()
			return m, nil
		case "w":
			m.level = slog.LevelWarn
			m.rebuildContent()
			return m, nil
		case "e":
			m.level = slog.LevelError
			m.rebuildContent()
			return m, nil
		case "g":
			m.viewport.GotoTop()
			return m, nil
		case "G":
			m.viewport.GotoBottom()
			return m, nil
		case "j", "down", "k", "up":
			var cmd tea.Cmd
			m.viewport, cmd = m.viewport.Update(msg)
			return m, cmd
		case "esc":
			return m, func() tea.Msg { return OverlayDismissMsg{} }
		}
	}

	return m, nil
}

// View renders the logs panel: a title line, the viewport, and a hint line,
// all wrapped in a rounded border.
func (m LogsModel) View() string {
	title := fmt.Sprintf(" Logs (level: %s) ", m.levelName())
	hint := "d=debug i=info w=warn e=error  j/k=scroll  Esc=close"

	body := title + "\n" + m.viewport.View() + "\n" + hint

	return style.PanelBorderStyle.
		Width(m.width).
		Height(m.height).
		Render(body)
}

// levelName returns a lowercase string for the current filter level.
func (m LogsModel) levelName() string {
	switch m.level {
	case slog.LevelDebug:
		return "debug"
	case slog.LevelInfo:
		return "info"
	case slog.LevelWarn:
		return "warn"
	case slog.LevelError:
		return "error"
	default:
		return "info"
	}
}

// rebuildContent reads records from the ring buffer, formats them with
// level-colored output, and sets the viewport content. Only auto-scrolls
// to the bottom if the viewport was already there, so the user can scroll
// up without being snapped back on the next tick refresh.
func (m *LogsModel) rebuildContent() {
	wasAtBottom := m.viewport.AtBottom()

	records := m.ring.Records(m.level)

	debugStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("8")) // gray
	infoStyle := lipgloss.NewStyle()                                  // default
	warnStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("11")) // yellow
	errorStyle := lipgloss.NewStyle().Foreground(lipgloss.Color("9")) // red

	lines := make([]string, 0, len(records))
	for _, rec := range records {
		var styled string
		switch {
		case rec.Level < slog.LevelInfo:
			styled = debugStyle.Render(rec.Message)
		case rec.Level < slog.LevelWarn:
			styled = infoStyle.Render(rec.Message)
		case rec.Level < slog.LevelError:
			styled = warnStyle.Render(rec.Message)
		default:
			styled = errorStyle.Render(rec.Message)
		}
		lines = append(lines, styled)
	}

	m.viewport.SetContent(strings.Join(lines, "\n"))
	if wasAtBottom {
		m.viewport.GotoBottom()
	}
}
