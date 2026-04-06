package tui

import (
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/tui/chat"
	"github.com/theappiary/honeycomb/internal/tui/pipeline"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// Focus tracks which panel has keyboard focus.
type Focus int

const (
	FocusChat Focus = iota
	FocusPipeline
)

// Model is the root TUI model. It owns the chat sub-model and an optional
// pipeline viewer panel, managing terminal dimensions and keyboard focus.
type Model struct {
	chat     chat.Model
	pipeline *pipeline.Model // nil when no pipeline visible
	focus    Focus
	observer *broker.Observer // stored to re-issue StartListening
	width    int
	height   int
	ready    bool
}

// New creates the root model.
func New() Model {
	return Model{
		chat: chat.New(),
	}
}

// Init initializes child models.
func (m Model) Init() tea.Cmd {
	return m.chat.Init()
}

// splitWidths returns the chat and pipeline panel widths when the pipeline is
// visible. The separator takes 1 column.
func (m Model) splitWidths() (chatWidth, pipeWidth int) {
	chatWidth = m.width * 40 / 100
	pipeWidth = m.width - chatWidth - 1
	return
}

// recalcSizes sets child model sizes based on current dimensions and whether
// the pipeline panel is visible.
func (m *Model) recalcSizes() {
	if m.pipeline != nil {
		cw, pw := m.splitWidths()
		m.chat = m.chat.SetSize(cw, m.height)
		p := m.pipeline.SetSize(pw, m.height)
		m.pipeline = &p
	} else {
		m.chat = m.chat.SetSize(m.width, m.height)
	}
}

// Update handles messages.
func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {

	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		m.recalcSizes()
		if !m.ready {
			m.ready = true
			m.chat = m.chat.AddMessage(chat.Message{
				Role:    "system",
				Content: "honeycomb — type /help for commands, or just start talking",
				Time:    time.Now(),
			})
		}
		return m, nil

	case pipeline.PipelineStartMsg:
		p := pipeline.New(msg.Config, msg.RunID, msg.TicketID, msg.NNTPAddr, msg.Observer)
		m.pipeline = &p
		m.observer = msg.Observer
		m.focus = FocusPipeline
		m.recalcSizes()
		m.chat.Blur()
		cmd := m.pipeline.Init()
		return m, cmd

	case pipeline.PipelineDismissMsg:
		m.pipeline = nil
		m.observer = nil
		m.focus = FocusChat
		m.recalcSizes()
		cmd := m.chat.Focus()
		return m, cmd

	case pipeline.BrokerEventMsg:
		if m.pipeline != nil {
			var cmd tea.Cmd
			p := *m.pipeline
			p, cmd = p.Update(msg)
			m.pipeline = &p
			return m, cmd
		}
		return m, nil

	case pipeline.TickMsg:
		if m.pipeline != nil {
			var cmd tea.Cmd
			p := *m.pipeline
			p, cmd = p.Update(msg)
			m.pipeline = &p
			return m, cmd
		}
		return m, nil

	case pipeline.ArticleFetchedMsg:
		if m.pipeline != nil {
			var cmd tea.Cmd
			p := *m.pipeline
			p, cmd = p.Update(msg)
			m.pipeline = &p
			return m, cmd
		}
		return m, nil

	case tea.KeyPressMsg:
		switch msg.String() {
		case "ctrl+c":
			return m, tea.Quit
		case "tab":
			if m.pipeline != nil {
				if m.focus == FocusChat {
					m.focus = FocusPipeline
					m.chat.Blur()
					return m, nil
				}
				m.focus = FocusChat
				cmd := m.chat.Focus()
				return m, cmd
			}
		}

		// Route to focused model.
		if m.focus == FocusPipeline && m.pipeline != nil {
			var cmd tea.Cmd
			p := *m.pipeline
			p, cmd = p.Update(msg)
			m.pipeline = &p
			return m, cmd
		}
	}

	var cmd tea.Cmd
	m.chat, cmd = m.chat.Update(msg)
	return m, cmd
}

// View renders the TUI. In bubbletea v2, View() returns a tea.View struct.
// AltScreen is set declaratively so the TUI always runs in the alternate
// screen buffer, including the initial loading state.
func (m Model) View() tea.View {
	content := "loading..."
	if m.ready {
		if m.pipeline != nil {
			cw, pw := m.splitWidths()
			chatBlock := lipgloss.NewStyle().Width(cw).Height(m.height).Render(m.chat.View())

			// Vertical separator: a column of │ characters.
			lines := make([]string, m.height)
			for i := range lines {
				lines[i] = style.SeparatorStyle.Render("│")
			}
			sep := strings.Join(lines, "\n")

			pipeBlock := lipgloss.NewStyle().Width(pw).Height(m.height).Render(m.pipeline.View())
			content = lipgloss.JoinHorizontal(lipgloss.Top, chatBlock, sep, pipeBlock)
		} else {
			content = m.chat.View()
		}
	}
	v := tea.NewView(content)
	v.AltScreen = true
	return v
}
