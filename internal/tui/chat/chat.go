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

// RunCommandMsg is emitted when the user types /run <ticket-id> in the chat.
type RunCommandMsg struct {
	TicketID string
}

// PipelineCommandMsg is emitted when the user types /pipeline to reopen the
// pipeline panel.
type PipelineCommandMsg struct{}

// ChatRequestMsg is emitted when the user sends a normal (non-slash-command) message.
// The TUI root handles this by dispatching to the coordinator LLM.
type ChatRequestMsg struct {
	Input   string
	History []ChatHistory
}

// ChatHistory is a stripped-down message for LLM context.
type ChatHistory struct {
	Role    string
	Content string
}

// Message represents a single chat message with a role, content, and timestamp.
type Message struct {
	Role    string // "user", "system", or "coordinator"
	Content string
	Time    time.Time
}

// Model is the Bubble Tea model for the chat UI. It holds a viewport for
// message history, a textarea for user input, and the accumulated messages.
// The textarea is stored as a pointer because bubbles v2 textarea uses
// pointer receivers for mutations (Focus, Reset, SetValue, SetWidth, etc.).
type Model struct {
	viewport viewport.Model
	textarea *textarea.Model
	renderer *Renderer
	messages []Message
	width    int
	height   int
	focusCmd tea.Cmd // stored from Focus() in New(), returned by Init()
}

const (
	separatorHeight = 1
	textareaHeight  = 3
)

// New creates a new chat Model with a focused textarea and empty viewport.
func New() Model {
	ta := textarea.New()
	ta.Prompt = "> "
	ta.Placeholder = "Type a message..."
	ta.CharLimit = 0
	ta.ShowLineNumbers = false
	ta.SetHeight(textareaHeight)

	// Focus must be called on the pointer before the value is copied
	// into the Model — Focus is a pointer receiver that sets internal state.
	focusCmd := ta.Focus()

	vp := viewport.New()
	vp.SoftWrap = true

	return Model{
		viewport: vp,
		textarea: &ta,
		renderer: NewRenderer(80),
		messages: []Message{},
		focusCmd: focusCmd,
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
	m.renderer.SetWidth(width)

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

// ReplaceLastMessage swaps the last message in history. Used to replace
// the "..." thinking indicator with the actual LLM response.
func (m Model) ReplaceLastMessage(msg Message) Model {
	if len(m.messages) == 0 {
		return m
	}
	m.messages[len(m.messages)-1] = msg
	m.renderMessages()
	m.viewport.GotoBottom()
	return m
}

// ReplaceMessageAt swaps the message at the given index. Returns the model
// unchanged if idx is out of bounds. Used to replace the "..." placeholder
// by tracked index, avoiding races with broker events that append messages.
func (m Model) ReplaceMessageAt(idx int, msg Message) Model {
	if idx < 0 || idx >= len(m.messages) {
		return m
	}
	m.messages[idx] = msg
	m.renderMessages()
	m.viewport.GotoBottom()
	return m
}

// MessageCount returns the number of messages in the chat history.
func (m Model) MessageCount() int {
	return len(m.messages)
}

// buildChatHistory extracts the last `limit` user and coordinator messages
// for LLM context. System messages (pipeline status noise) are excluded.
func buildChatHistory(msgs []Message, limit int) []ChatHistory {
	var filtered []ChatHistory
	for _, m := range msgs {
		if m.Role == "user" || m.Role == "coordinator" {
			filtered = append(filtered, ChatHistory{Role: m.Role, Content: m.Content})
		}
	}
	if len(filtered) > limit {
		filtered = filtered[len(filtered)-limit:]
	}
	return filtered
}

// renderSingleMessage applies role-appropriate rendering to a single message.
// User messages are rendered as plain text with lipgloss styling (preserving
// markdown syntax literally). Coordinator messages are rendered as styled
// markdown via glamour. System messages get a framed presentation.
func (m *Model) renderSingleMessage(msg Message) string {
	switch msg.Role {
	case "user":
		return style.UserStyle.Render(msg.Content)
	case "system":
		return RenderSystemMessage(msg.Content)
	case "coordinator":
		return m.renderer.RenderMarkdown(msg.Content)
	default:
		return msg.Content
	}
}

// renderMessages rebuilds the viewport content string from all messages,
// applying the appropriate rendering for each role.
func (m *Model) renderMessages() {
	var sb strings.Builder
	for i, msg := range m.messages {
		sb.WriteString(m.renderSingleMessage(msg))
		if i < len(m.messages)-1 {
			sb.WriteString("\n")
		}
	}
	m.viewport.SetContent(sb.String())
}

// Init returns the cursor blink command captured during New().
func (m Model) Init() tea.Cmd {
	return m.focusCmd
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
			if input == "" {
				return m, nil
			}

			// Slash commands
			if strings.HasPrefix(input, "/") {
				m = m.AddMessage(Message{Role: "user", Content: input, Time: time.Now()})
				m.textarea.Reset()

				parts := strings.Fields(input)
				switch parts[0] {
				case "/run":
					if len(parts) < 2 {
						m = m.AddMessage(Message{
							Role: "system", Content: "usage: /run <ticket-id>", Time: time.Now(),
						})
						return m, nil
					}
					return m, func() tea.Msg { return RunCommandMsg{TicketID: parts[1]} }
				case "/pipeline":
					return m, func() tea.Msg { return PipelineCommandMsg{} }
				default:
					m = m.AddMessage(Message{
						Role: "system", Content: "unknown command: " + parts[0], Time: time.Now(),
					})
				}
				return m, nil
			}

			// Normal message — emit to coordinator.
			// Capture history before appending the new message so the current
			// input is not duplicated in the History slice.
			history := buildChatHistory(m.messages, 20)
			m = m.AddMessage(Message{Role: "user", Content: input, Time: time.Now()})
			m.textarea.Reset()
			return m, func() tea.Msg {
				return ChatRequestMsg{Input: input, History: history}
			}
		}
	}

	var taCmd tea.Cmd
	*m.textarea, taCmd = m.textarea.Update(msg)
	cmds = append(cmds, taCmd)

	var vpCmd tea.Cmd
	m.viewport, vpCmd = m.viewport.Update(msg)
	cmds = append(cmds, vpCmd)

	return m, tea.Batch(cmds...)
}

// Focus gives keyboard focus to the chat input.
func (m *Model) Focus() tea.Cmd {
	return m.textarea.Focus()
}

// Blur removes keyboard focus from the chat input.
func (m *Model) Blur() {
	m.textarea.Blur()
}

// View renders the full chat UI: viewport on top, a separator line, then the
// textarea. The textarea renders its own prompt (set in New()).
func (m Model) View() string {
	separator := style.SeparatorStyle.Render(strings.Repeat("─", m.width))
	return m.viewport.View() + "\n" + separator + "\n" + m.textarea.View()
}
