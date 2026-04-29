// Package chat provides a Bubble Tea chat model with a viewport for message
// history and a textarea for input.
package chat

import (
	"strings"
	"time"

	"charm.land/bubbles/v2/spinner"
	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"

	"github.com/theappiary/honeycomb/internal/tui/style"
)

// RunCommandMsg is emitted when the user types /run <ticket-id> in the chat.
type RunCommandMsg struct {
	TicketID string
}

// PipelineCommandMsg is emitted when the user types /pipeline to reopen the
// pipeline panel.
type PipelineCommandMsg struct{}

// HistoryCommandMsg is emitted when the user types /history to open the
// historical run viewer overlay. Carries no arguments — filtering is done
// interactively inside the overlay.
type HistoryCommandMsg struct{}

// ChangesCommandMsg is emitted when the user types /changes <text> to reject
// the currently gated stage with actionable feedback. The Feedback field holds
// the operator's free-text message, already trimmed; the root TUI is
// responsible for formatting the final VERDICT: FAIL article body around it.
type ChangesCommandMsg struct {
	Feedback string
}

// ApproveCommandMsg is emitted when the user types /approve [rationale] to
// approve the currently gated stage, optionally with a free-text rationale.
// The Rationale field is already trimmed and may be empty; the root TUI
// formats the final VERDICT: PASS article body around it and drives the
// broker ApproveGate callback.
//
// Symmetric with ChangesCommandMsg but with an important difference: the
// rationale is optional. Operators who just want to approve without
// justification can submit /approve (or press a + Enter with the pre-filled
// command); a rationale is supplied by typing it after the command prefix.
type ApproveCommandMsg struct {
	Rationale string
}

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
//
// When IsLoading is true, the message is rendered as an animated spinner
// followed by LoadingText instead of Content. This is how the TUI shows
// progress during LLM requests and long-running pipeline transitions — the
// same message slot is later replaced with the final content via
// ReplaceMessageAt once the work completes.
type Message struct {
	Role    string // "user", "system", or "coordinator"
	Content string
	Time    time.Time

	IsLoading   bool   // render as spinner + LoadingText instead of Content
	LoadingText string // status text shown next to the spinner (e.g. "Thinking...")
}

// Model is the Bubble Tea model for the chat UI. It holds a viewport for
// message history, a textarea for user input, and the accumulated messages.
// The textarea is stored as a pointer because bubbles v2 textarea uses
// pointer receivers for mutations (Focus, Reset, SetValue, SetWidth, etc.).
type Model struct {
	viewport      viewport.Model
	textarea      *textarea.Model
	renderer      *Renderer
	spinner       spinner.Model
	messages      []Message
	width         int
	height        int
	vpWidth       int     // viewport inner width, used by frameMessage to pre-wrap content
	focused       bool    // true when this panel has the outer keyboard focus
	dimmed        bool    // true when an overlay is masking the workspace; trumps the "normal" (unfocused) border
	focusCmd      tea.Cmd // stored from Focus() in New(), returned by Init()
	spinnerActive bool    // true while a spinner tick chain is in flight
}

const (
	separatorHeight = 1
	// textareaMinHeight is the resting height of the input field — one row
	// so the chat viewport reclaims the vertical real estate the old 3-row
	// default was consuming when the operator wasn't actively typing.
	textareaMinHeight = 1
	// textareaMaxHeight caps how tall the input can grow before it starts
	// scrolling internally. Three rows is enough for short multi-line
	// rationales (e.g. /changes with a couple of bullets) without eating
	// back the viewport space we just freed up.
	textareaMaxHeight = 3
	borderOverhead    = 2 // rounded border adds 1 row/col on each side
)

// promptGlyph returns the leading prompt for the textarea. A bold, high-contrast
// chevron is preferred on modern UTF-8 terminals; ASCII ">" is the fallback so
// the TUI stays legible under POSIX or minimal locales.
func promptGlyph() string {
	if style.SupportsUTF8() {
		return "❯ "
	}
	return "> "
}

// spinnerByName resolves a theme Spinner string to the bubbles/spinner frame
// set. Unknown names fall back to Dot; non-UTF-8 locales always get Line so
// the animation stays legible under ASCII-only terminals.
func spinnerByName(name string) spinner.Spinner {
	if !style.SupportsUTF8() {
		return spinner.Line
	}
	switch name {
	case "pulse":
		return spinner.Pulse
	case "miniDot":
		return spinner.MiniDot
	case "line":
		return spinner.Line
	case "points":
		return spinner.Points
	case "ellipsis":
		return spinner.Ellipsis
	case "dot", "":
		return spinner.Dot
	default:
		return spinner.Dot
	}
}

// New creates a new chat Model with a focused textarea and empty viewport.
func New() Model {
	ta := textarea.New()
	ta.Prompt = promptGlyph()
	ta.Placeholder = "Type a message..."
	ta.CharLimit = 0
	ta.ShowLineNumbers = false
	ta.SetHeight(textareaMinHeight)

	// Style the prompt bold + primary in both states so the chevron remains
	// a clear anchor when focus toggles to the pipeline panel. The textarea
	// theme defaults only adjust foreground; we extend with bold for weight.
	// The Model starts focused, so apply BackgroundSecondary here — subsequent
	// focus/blur transitions go through applyPanelFocusStyles.
	styles := ta.Styles()
	theme := style.CurrentTheme()
	promptStyle := lipgloss.NewStyle().Foreground(theme.Primary).Bold(true)
	styles.Focused.Prompt = promptStyle
	styles.Blurred.Prompt = promptStyle
	styles.Focused.Base = styles.Focused.Base.Background(theme.BackgroundSecondary)
	styles.Blurred.Base = styles.Blurred.Base.Background(theme.BackgroundSecondary)
	ta.SetStyles(styles)

	// Focus must be called on the pointer before the value is copied
	// into the Model — Focus is a pointer receiver that sets internal state.
	focusCmd := ta.Focus()

	vp := viewport.New()
	// SoftWrap is off: frameMessage pre-wraps content and prefixes each
	// display line with the role gutter. Leaving SoftWrap on would let the
	// viewport re-wrap already-framed lines and strip the gutter from the
	// continuation rows, breaking the "frame every message" contract.
	vp.SoftWrap = false

	sp := spinner.New(
		spinner.WithSpinner(spinnerByName(theme.Spinner)),
		spinner.WithStyle(style.SpinnerStyle),
	)

	return Model{
		viewport: vp,
		textarea: &ta,
		renderer: NewRenderer(80),
		spinner:  sp,
		messages: []Message{},
		focused:  true,
		focusCmd: focusCmd,
	}
}

// SpinnerTick returns the command that advances the spinner one frame, but
// only if a tick chain isn't already running. Callers issue this after
// inserting a message with IsLoading=true; the subsequent TickMsg flow is
// handled internally by Update. If multiple loading placeholders are inserted
// in quick succession, this is a no-op for all but the first — the existing
// tick loop continues to drive every loading message until none remain.
//
// The Model is mutated to track active state, so callers must reassign the
// returned Model.
func (m *Model) SpinnerTick() tea.Cmd {
	if m.spinnerActive {
		return nil
	}
	m.spinnerActive = true
	return m.spinner.Tick
}

// hasLoadingMessage reports whether any message in the history is currently
// rendering as a loading indicator. Used to decide whether to re-render the
// viewport on each spinner frame.
func (m *Model) hasLoadingMessage() bool {
	for _, msg := range m.messages {
		if msg.IsLoading {
			return true
		}
	}
	return false
}

// SetSize updates the model dimensions and recalculates child component sizes.
// width/height describe the full outer panel (including rounded border). The
// panel layout from top to bottom is:
//
//	border (1) · viewport · separator (1) · textarea (1..textareaMaxHeight) ·
//	  border (1)
//
// The textarea's height is dynamic: it rests at textareaMinHeight and grows
// one row at a time — up to textareaMaxHeight — as the operator types a
// multi-line message, then scrolls internally beyond the cap so the viewport
// can't be squeezed indefinitely. The viewport absorbs whatever vertical
// space is left after the fixed rows and the current textarea height.
func (m Model) SetSize(width, height int) Model {
	m.width = width
	m.height = height

	innerWidth := width - borderOverhead
	if innerWidth < 1 {
		innerWidth = 1
	}
	innerHeight := height - borderOverhead
	if innerHeight < 1 {
		innerHeight = 1
	}

	taHeight := m.textareaDynamicHeight()

	viewportHeight := innerHeight - separatorHeight - taHeight
	if viewportHeight < 0 {
		viewportHeight = 0
	}

	m.viewport.SetWidth(innerWidth)
	m.viewport.SetHeight(viewportHeight)
	m.textarea.SetWidth(innerWidth)
	m.textarea.SetHeight(taHeight)
	m.renderer.SetWidth(innerWidth)
	m.vpWidth = innerWidth

	m.renderMessages()
	return m
}

// textareaDynamicHeight returns the current desired height for the textarea,
// clamped between textareaMinHeight and textareaMaxHeight. The textarea's
// LineCount tracks logical (newline-delimited) lines, which is what drives
// growth here — beyond the cap, the textarea scrolls its own content so the
// viewport stays stable.
func (m Model) textareaDynamicHeight() int {
	lines := m.textarea.LineCount()
	if lines < textareaMinHeight {
		return textareaMinHeight
	}
	if lines > textareaMaxHeight {
		return textareaMaxHeight
	}
	return lines
}

// resyncLayoutIfTextareaChanged re-runs SetSize when the textarea's
// desired (clamped) height has moved relative to beforeHeight, so the
// dynamic taHeight picked by textareaDynamicHeight can reclaim or release
// viewport rows as the operator types. Callers snapshot the clamped
// height via textareaDynamicHeight() at the top of Update and hand it
// back here before returning. A no-op when the Model hasn't been sized
// yet (width/height zero) so tests that skip SetSize don't trip the
// resize path.
//
// Comparing the clamped height — rather than the raw LineCount — means
// growth past textareaMaxHeight (e.g. 3→4→5 lines, all mapping to the
// cap of 3 rows) doesn't trigger a SetSize + renderMessages cycle. The
// textarea scrolls internally past the cap and the viewport stays
// stable, so there's no visible layout change to pay for.
//
// The viewport's bottom-pinning is preserved across the resize: if the
// operator was already at the bottom (reading the latest message or
// their own loading placeholder), we scroll back to bottom after resizing
// so growth of the textarea doesn't stealthily scroll older rows into
// view. If they were scrolled up reading history, the resize leaves them
// where they were — same invariant the spinner-tick path enforces.
func (m Model) resyncLayoutIfTextareaChanged(beforeHeight int) Model {
	if m.textareaDynamicHeight() == beforeHeight {
		return m
	}
	if m.width <= 0 || m.height <= 0 {
		return m
	}
	wasAtBottom := m.viewport.AtBottom()
	m = m.SetSize(m.width, m.height)
	if wasAtBottom {
		m.viewport.GotoBottom()
	}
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

// UpdateLoadingTextAt mutates the LoadingText of a loading message in place.
// The index must point at a message with IsLoading=true; stale indices or
// non-loading targets yield an unchanged model so pipeline events can't
// accidentally overwrite a finalised response. Used to surface pipeline
// progress on the active coordinator placeholder without replacing it.
func (m Model) UpdateLoadingTextAt(idx int, text string) Model {
	if idx < 0 || idx >= len(m.messages) {
		return m
	}
	if !m.messages[idx].IsLoading {
		return m
	}
	m.messages[idx].LoadingText = text
	m.renderMessages()
	m.viewport.GotoBottom()
	return m
}

// MessageCount returns the number of messages in the chat history.
func (m Model) MessageCount() int {
	return len(m.messages)
}

// InputValue returns the current raw content of the textarea.
func (m Model) InputValue() string {
	return m.textarea.Value()
}

// LastMessageForTest returns the most recently appended message. Exported
// for cross-package tests in the root TUI that need to inspect the role and
// content of system messages emitted by command handlers — the renderer
// path would otherwise force assertions to grep through ANSI-escaped view
// output, which is brittle and adds noise to failure diagnostics. Returns
// the zero Message when history is empty.
func (m Model) LastMessageForTest() Message {
	if len(m.messages) == 0 {
		return Message{}
	}
	return m.messages[len(m.messages)-1]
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

// renderSingleMessage applies role-appropriate rendering to a single message
// and then frames the result with a role-colored vertical border + icon via
// frameMessage. User messages are rendered as plain text with lipgloss styling
// (preserving markdown syntax literally). Coordinator messages are rendered as
// styled markdown via glamour. System messages are passed through
// RenderSystemMessage which handles boxing and truncation. Loading messages
// short-circuit to an animated spinner + LoadingText but are still framed so
// every chat row has the same left-anchor.
func (m *Model) renderSingleMessage(msg Message) string {
	role := msg.Role
	var body string

	if msg.IsLoading {
		text := msg.LoadingText
		if text == "" {
			text = "Thinking..."
		}
		// Spinner glyph and label use distinct styles: glyph stays plain
		// primary; label is bold so the active operation visually anchors.
		body = m.spinner.View() + " " + style.LoadingTextStyle.Render(text)
	} else {
		switch role {
		case "user":
			body = style.UserStyle.Render(msg.Content)
		case "system":
			body = m.renderer.RenderSystemMessage(msg.Content)
		case "coordinator":
			body = m.renderer.RenderMarkdown(msg.Content)
		default:
			body = msg.Content
		}
	}

	return frameMessage(body, role, m.vpWidth)
}

// renderMessages rebuilds the viewport content string from all messages,
// applying the appropriate rendering for each role. A single blank line is
// inserted between adjacent messages so the chat stays easy to scan even
// when many framed rows stack on top of one another. The separator is
// intentionally unframed — the absence of a border telegraphs "this row is
// breathing room, not a message".
func (m *Model) renderMessages() {
	var sb strings.Builder
	for i, msg := range m.messages {
		if i > 0 {
			sb.WriteString("\n\n")
		}
		sb.WriteString(m.renderSingleMessage(msg))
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
//
// The textarea's desired (clamped) height is snapshotted at entry so every
// exit path can resync the dynamic layout when typing (or Reset on send)
// changes how many rows the input needs. Without that, a new newline would
// leave the textarea claiming one visual row while rendering two, stealing
// the bottom of the viewport. Snapshotting the clamped height rather than
// the raw LineCount means typing past textareaMaxHeight is a no-op —
// no pointless resize for content the textarea will scroll internally.
func (m Model) Update(msg tea.Msg) (Model, tea.Cmd) {
	beforeHeight := m.textareaDynamicHeight()
	var cmds []tea.Cmd

	switch msg := msg.(type) {
	case spinner.TickMsg:
		// Advance the spinner frame and keep the animation loop alive only
		// while at least one message is still rendering as loading. When the
		// last loading placeholder is replaced (via ReplaceMessageAt), the
		// returned command is nil and the tick loop terminates naturally.
		//
		// Spinner ticks never touch the textarea, so the dynamic-height
		// resync is a no-op here — skipping it avoids the extra SetSize
		// + renderMessages work that would otherwise run on every tick.
		// (renderMessages still fires in the loading branch below to
		// refresh the spinner glyph, but that's unavoidable — the
		// unnecessary work we're avoiding is a *second* renderMessages
		// inside the skipped resync.)
		var cmd tea.Cmd
		m.spinner, cmd = m.spinner.Update(msg)
		if m.hasLoadingMessage() {
			// Preserve scroll position: only auto-scroll if the user was
			// already at the bottom. Otherwise they're scrolled up reading
			// older messages and we must not yank the viewport.
			wasAtBottom := m.viewport.AtBottom()
			m.renderMessages()
			if wasAtBottom {
				m.viewport.GotoBottom()
			}
			return m, cmd
		}
		// No more loading messages — clear the active flag so the next
		// SpinnerTick() call starts a fresh tick chain when needed.
		m.spinnerActive = false
		return m, nil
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
						return m.resyncLayoutIfTextareaChanged(beforeHeight), nil
					}
					return m.resyncLayoutIfTextareaChanged(beforeHeight), func() tea.Msg { return RunCommandMsg{TicketID: parts[1]} }
				case "/pipeline":
					return m.resyncLayoutIfTextareaChanged(beforeHeight), func() tea.Msg { return PipelineCommandMsg{} }
				case "/history":
					return m.resyncLayoutIfTextareaChanged(beforeHeight), func() tea.Msg { return HistoryCommandMsg{} }
				case "/changes":
					// The feedback body must carry some content — an empty
					// rejection would give the retry agent nothing to act on.
					// TrimSpace first so "/changes    " still fails fast,
					// then preserve any internal whitespace the operator
					// typed.
					feedback := strings.TrimSpace(strings.TrimPrefix(input, "/changes"))
					if feedback == "" {
						m = m.AddMessage(Message{
							Role: "system", Content: "usage: /changes <feedback text>", Time: time.Now(),
						})
						return m.resyncLayoutIfTextareaChanged(beforeHeight), nil
					}
					return m.resyncLayoutIfTextareaChanged(beforeHeight), func() tea.Msg { return ChangesCommandMsg{Feedback: feedback} }
				case "/approve":
					// Rationale is optional — operators who just want to
					// approve (the legacy `a` key behaviour) should be able
					// to submit /approve alone. TrimSpace collapses the
					// "/approve " pre-fill case to an empty rationale so
					// `a` + Enter remains a two-keystroke approval.
					rationale := strings.TrimSpace(strings.TrimPrefix(input, "/approve"))
					return m.resyncLayoutIfTextareaChanged(beforeHeight), func() tea.Msg { return ApproveCommandMsg{Rationale: rationale} }
				default:
					m = m.AddMessage(Message{
						Role: "system", Content: "unknown command: " + parts[0], Time: time.Now(),
					})
				}
				return m.resyncLayoutIfTextareaChanged(beforeHeight), nil
			}

			// Normal message — emit to coordinator.
			// Capture history before appending the new message so the current
			// input is not duplicated in the History slice.
			history := buildChatHistory(m.messages, 20)
			m = m.AddMessage(Message{Role: "user", Content: input, Time: time.Now()})
			m.textarea.Reset()
			return m.resyncLayoutIfTextareaChanged(beforeHeight), func() tea.Msg {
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

	m = m.resyncLayoutIfTextareaChanged(beforeHeight)
	return m, tea.Batch(cmds...)
}

// Focus gives keyboard focus to the chat input and marks the panel as focused
// so View renders the highlighted border.
func (m *Model) Focus() tea.Cmd {
	m.focused = true
	m.applyPanelFocusStyles(true)
	return m.textarea.Focus()
}

// SetInput replaces the textarea contents with s and moves the cursor to the
// end. Used by the root TUI to pre-fill slash-command prefixes (e.g.
// "/approve ") when pivoting from a pipeline keybinding into chat input, so
// the operator can either just press Enter to dispatch the command or
// continue typing to supply an argument. Exposed as a pointer receiver
// because the underlying textarea mutates via pointer and callers already
// hold *Model during key-driven transitions.
func (m *Model) SetInput(s string) {
	m.textarea.SetValue(s)
	// SetValue leaves the cursor at the beginning; CursorEnd moves it to the
	// end so subsequent typing appends after the pre-fill rather than
	// inserting between the prefix and its trailing space.
	m.textarea.CursorEnd()
}

// Blur removes keyboard focus from the chat input and marks the panel as
// unfocused so View renders the muted border.
func (m *Model) Blur() {
	m.focused = false
	m.applyPanelFocusStyles(false)
	m.textarea.Blur()
}

// SetFocus toggles the panel's focus state without driving the textarea —
// callers that manage textarea focus separately (e.g. tests) use this to
// control border rendering only. The textarea background is still updated so
// the focused-panel cue stays in sync.
func (m Model) SetFocus(focused bool) Model {
	m.focused = focused
	m.applyPanelFocusStyles(focused)
	return m
}

// applyPanelFocusStyles updates the textarea's base background based on panel
// focus. When focused, the textarea picks up theme.BackgroundSecondary so the
// active input is visually distinct. When unfocused, the background is cleared
// so the panel blends with the terminal.
func (m *Model) applyPanelFocusStyles(focused bool) {
	styles := m.textarea.Styles()
	if focused {
		bg := style.CurrentTheme().BackgroundSecondary
		styles.Focused.Base = styles.Focused.Base.Background(bg)
		styles.Blurred.Base = styles.Blurred.Base.Background(bg)
	} else {
		styles.Focused.Base = styles.Focused.Base.UnsetBackground()
		styles.Blurred.Base = styles.Blurred.Base.UnsetBackground()
	}
	m.textarea.SetStyles(styles)
}

// Focused reports whether the panel currently owns the outer keyboard focus.
// Exposed for tests and for the root TUI to reconcile focus transitions.
func (m Model) Focused() bool { return m.focused }

// SetDimmed toggles the panel's dim state so the next View() picks the
// subordinate border treatment when an overlay is masking the workspace.
// The dim flag only affects rendering when the panel is unfocused —
// focused panels always render with PanelFocusedBorderStyle so the
// operator's active input target stays anchored even if an overlay is
// open on top of the workspace. Returns the updated model to match the
// functional-state idiom used by SetFocus / SetSize.
func (m Model) SetDimmed(dimmed bool) Model {
	m.dimmed = dimmed
	return m
}

// Dimmed reports whether the panel's border is currently set to render
// with the dim treatment. Exposed for tests that need to verify overlay
// transitions without inspecting ANSI escape codes from View().
func (m Model) Dimmed() bool { return m.dimmed }

// View renders the full chat UI inside a bordered panel. The layout stacks
// the viewport, a separator, and the textarea. The previous slash-command
// hint footer was removed to recover vertical real estate — the root TUI's
// statusbar carries the contextual keybinding hints instead.
func (m Model) View() string {
	innerWidth := m.width - borderOverhead
	if innerWidth < 1 {
		innerWidth = 1
	}
	separator := style.SeparatorStyle.Render(strings.Repeat("─", innerWidth))

	body := strings.Join([]string{
		m.viewport.View(),
		separator,
		m.textarea.View(),
	}, "\n")

	// Trio precedence: focus > dim > normal. A focused panel always wins
	// (the operator's active input target should never read as dimmed),
	// and the dim treatment only applies while the workspace is masked
	// by an overlay.
	border := style.PanelBorderStyle
	switch {
	case m.focused:
		border = style.PanelFocusedBorderStyle
	case m.dimmed:
		border = style.PanelDimBorderStyle
	}

	panelWidth := m.width
	if panelWidth < 1 {
		panelWidth = 1
	}
	panelHeight := m.height
	if panelHeight < 1 {
		panelHeight = 1
	}

	// lipgloss v2's Width/Height on a bordered style describe the outer
	// frame, so the inner content area is (panelWidth-2) x (panelHeight-2).
	// The children were sized for that inner area inside SetSize.
	return border.
		Width(panelWidth).
		Height(panelHeight).
		BorderTop(true).
		BorderBottom(true).
		BorderLeft(true).
		BorderRight(true).
		Render(body)
}
