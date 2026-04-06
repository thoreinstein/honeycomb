package tui

import (
	"time"

	tea "charm.land/bubbletea/v2"

	"github.com/theappiary/honeycomb/internal/tui/chat"
)

// Model is the root TUI model. It owns the chat sub-model and manages terminal
// dimensions. The root model satisfies tea.Model: Init/Update return tea.Cmd,
// and View returns a tea.View struct (bubbletea v2 declarative API).
type Model struct {
	chat   chat.Model
	width  int
	height int
	ready  bool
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

// Update handles messages.
func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		m.chat = m.chat.SetSize(m.width, m.height)
		if !m.ready {
			m.ready = true
			m.chat = m.chat.AddMessage(chat.Message{
				Role:    "system",
				Content: "honeycomb — type /help for commands, or just start talking",
				Time:    time.Now(),
			})
		}
		return m, nil

	case tea.KeyPressMsg:
		switch msg.String() {
		case "ctrl+c":
			return m, tea.Quit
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
		content = m.chat.View()
	}
	v := tea.NewView(content)
	v.AltScreen = true
	return v
}
