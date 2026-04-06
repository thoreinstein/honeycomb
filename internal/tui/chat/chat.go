// Package chat provides a Bubble Tea chat model with a viewport for message
// history and a textarea for input.
package chat

import (
	"strings"
	"time"

	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// Message represents a single chat message with a role, content, and timestamp.
type Message struct {
	Role    string // "user", "system", or "coordinator"
	Content string
	Time    time.Time
}

// Model is the Bubble Tea model for the chat UI. It holds a viewport for
// message history, a textarea for user input, and the accumulated messages.
type Model struct {
	viewport viewport.Model
	textarea textarea.Model
	messages []Message
	width    int
	height   int
}

const (
	separatorHeight = 1
	textareaHeight  = 3
)

// New creates a new chat Model with a focused textarea and empty viewport.
func New() Model {
	ta := textarea.New()
	ta.Placeholder = "Type a message..."
	ta.CharLimit = 0
	ta.ShowLineNumbers = false
	ta.SetHeight(textareaHeight)

	vp := viewport.New()
	vp.SoftWrap = true

	return Model{
		viewport: vp,
		textarea: ta,
		messages: []Message{},
	}
}

// SetSize updates the model dimensions and recalculates child component sizes.
// Textarea gets textareaHeight rows, the separator gets separatorHeight row,
// and the viewport fills the remaining height.
func (m Model) SetSize(width, height int) Model {
	m.width = width
	m.height = height

	viewportHeight := height - separatorHeight - textareaHeight
	if viewportHeight < 0 {
		viewportHeight = 0
	}

	m.viewport.SetWidth(width)
	m.viewport.SetHeight(viewportHeight)
	m.textarea.SetWidth(width)
	m.textarea.SetHeight(textareaHeight)

	m.renderMessages()
	return m
}

// AddMessage appends a message to the history, re-renders the viewport, and
// scrolls to the bottom so the newest message is visible.
func (m Model) AddMessage(msg Message) Model {
	m.messages = append(m.messages, msg)
	m.renderMessages()
	m.viewport.GotoBottom()
	return m
}

// renderMessages rebuilds the viewport content string from all messages,
// applying the appropriate lipgloss style for each role.
func (m *Model) renderMessages() {
	var sb strings.Builder
	for i, msg := range m.messages {
		var styled string
		switch msg.Role {
		case "user":
			styled = style.UserStyle.Render(msg.Content)
		case "system":
			styled = style.SystemStyle.Render(msg.Content)
		case "coordinator":
			styled = style.CoordinatorStyle.Render(msg.Content)
		default:
			styled = msg.Content
		}
		sb.WriteString(styled)
		if i < len(m.messages)-1 {
			sb.WriteString("\n")
		}
	}
	m.viewport.SetContent(sb.String())
}

// Init returns the textarea's init command (starts the cursor blink animation).
func (m Model) Init() tea.Cmd {
	return m.textarea.Focus()
}

// Update handles incoming messages. On Enter, if the textarea is non-empty the
// content is added as a user message and the textarea is reset. All other
// messages are delegated to the textarea and viewport.
func (m Model) Update(msg tea.Msg) (Model, tea.Cmd) {
	var cmds []tea.Cmd

	switch msg := msg.(type) {
	case tea.KeyPressMsg:
		if msg.String() == "enter" {
			input := strings.TrimSpace(m.textarea.Value())
			if input != "" {
				m = m.AddMessage(Message{
					Role:    "user",
					Content: input,
					Time:    time.Now(),
				})
				m.textarea.Reset()
			}
			return m, tea.Batch(cmds...)
		}
	}

	var taCmd tea.Cmd
	m.textarea, taCmd = m.textarea.Update(msg)
	cmds = append(cmds, taCmd)

	var vpCmd tea.Cmd
	m.viewport, vpCmd = m.viewport.Update(msg)
	cmds = append(cmds, vpCmd)

	return m, tea.Batch(cmds...)
}

// View renders the full chat UI: viewport on top, a separator line, then the
// textarea with a prompt prefix.
func (m Model) View() string {
	separator := style.SeparatorStyle.Render(strings.Repeat("─", m.width))
	prompt := style.InputPrompt.Render("> ")
	return m.viewport.View() + "\n" + separator + "\n" + prompt + m.textarea.View()
}
