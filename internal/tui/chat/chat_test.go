package chat

import (
	"fmt"
	"image/color"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/tui/style"
)

// enterKey builds a tea.KeyPressMsg for the Enter key.
func enterKey() tea.KeyPressMsg {
	return tea.KeyPressMsg{Code: tea.KeyEnter}
}

func TestUpdate_RunCommand(t *testing.T) {
	m := New()
	m.textarea.SetValue("/run test-ticket")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd, "should return a command for /run")
	msg := cmd()
	runMsg, ok := msg.(RunCommandMsg)
	require.True(t, ok, "cmd should produce a RunCommandMsg, got %T", msg)
	assert.Equal(t, "test-ticket", runMsg.TicketID)

	// The user's input should appear in messages.
	require.NotEmpty(t, m.messages)
	assert.Equal(t, "/run test-ticket", m.messages[0].Content)
	assert.Equal(t, "user", m.messages[0].Role)
}

func TestUpdate_RunCommandNoArgs(t *testing.T) {
	m := New()
	m.textarea.SetValue("/run")

	m, cmd := m.Update(enterKey())

	assert.Nil(t, cmd, "should not return a command for /run without args")

	// Should have user message and system usage message.
	require.Len(t, m.messages, 2)
	assert.Equal(t, "user", m.messages[0].Role)
	assert.Equal(t, "/run", m.messages[0].Content)
	assert.Equal(t, "system", m.messages[1].Role)
	assert.Contains(t, m.messages[1].Content, "usage: /run")
}

func TestUpdate_ChangesCommand(t *testing.T) {
	m := New()
	m.textarea.SetValue("/changes please tighten the spec scope")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd, "should return a command for /changes")
	msg := cmd()
	changesMsg, ok := msg.(ChangesCommandMsg)
	require.True(t, ok, "cmd should produce a ChangesCommandMsg, got %T", msg)
	assert.Equal(t, "please tighten the spec scope", changesMsg.Feedback,
		"feedback should carry the free-text argument verbatim (minus the command prefix)")

	// The user's input should appear in messages.
	require.NotEmpty(t, m.messages)
	assert.Equal(t, "/changes please tighten the spec scope", m.messages[0].Content)
	assert.Equal(t, "user", m.messages[0].Role)
}

func TestUpdate_ChangesCommandNoArgs(t *testing.T) {
	m := New()
	m.textarea.SetValue("/changes")

	m, cmd := m.Update(enterKey())

	assert.Nil(t, cmd, "should not return a command for /changes without feedback")

	// Should have user message and system usage message.
	require.Len(t, m.messages, 2)
	assert.Equal(t, "user", m.messages[0].Role)
	assert.Equal(t, "/changes", m.messages[0].Content)
	assert.Equal(t, "system", m.messages[1].Role)
	assert.Contains(t, m.messages[1].Content, "usage: /changes")
}

func TestUpdate_ChangesCommandWhitespaceOnly(t *testing.T) {
	// Whitespace-only arguments should be treated the same as missing args —
	// the retry agent would otherwise receive a blank feedback block, which
	// is worse than surfacing the usage hint to the operator.
	m := New()
	m.textarea.SetValue("/changes    ")

	m, cmd := m.Update(enterKey())

	assert.Nil(t, cmd, "whitespace-only feedback should not emit a command")
	require.Len(t, m.messages, 2)
	assert.Contains(t, m.messages[1].Content, "usage: /changes")
}

func TestUpdate_ChangesCommandPreservesInternalWhitespace(t *testing.T) {
	// Multiple spaces between words in the feedback body are operator
	// intent, not stray input — a regression that collapses them via
	// strings.Fields would destroy readable formatting in the posted
	// article.
	m := New()
	m.textarea.SetValue("/changes  tighten    the  spec")

	_, cmd := m.Update(enterKey())

	require.NotNil(t, cmd)
	msg := cmd()
	changesMsg, ok := msg.(ChangesCommandMsg)
	require.True(t, ok)
	assert.Equal(t, "tighten    the  spec", changesMsg.Feedback,
		"internal whitespace in the feedback body must be preserved")
}

// TestUpdate_ApproveCommand pins the happy path for /approve with a
// rationale: the emitted ApproveCommandMsg must carry the trimmed rationale
// so the root TUI can persist it in the VERDICT: PASS article.
func TestUpdate_ApproveCommand(t *testing.T) {
	m := New()
	m.textarea.SetValue("/approve looks good, shipping it")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd, "should return a command for /approve")
	msg := cmd()
	approveMsg, ok := msg.(ApproveCommandMsg)
	require.True(t, ok, "cmd should produce an ApproveCommandMsg, got %T", msg)
	assert.Equal(t, "looks good, shipping it", approveMsg.Rationale,
		"rationale should carry the trimmed free-text argument verbatim")

	require.NotEmpty(t, m.messages)
	assert.Equal(t, "/approve looks good, shipping it", m.messages[0].Content)
	assert.Equal(t, "user", m.messages[0].Role)
}

// TestUpdate_ApproveCommandNoArgs pins the central UX contract that
// differentiates /approve from /changes: approval may be submitted without a
// rationale. The emitted message carries an empty Rationale so the root TUI
// still posts a VERDICT: PASS article (the broker logs an empty-rationale
// approval) instead of surfacing a usage hint.
func TestUpdate_ApproveCommandNoArgs(t *testing.T) {
	m := New()
	m.textarea.SetValue("/approve")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd,
		"/approve with no argument must still dispatch — rationale is optional, unlike /changes")
	msg := cmd()
	approveMsg, ok := msg.(ApproveCommandMsg)
	require.True(t, ok, "cmd should produce an ApproveCommandMsg, got %T", msg)
	assert.Empty(t, approveMsg.Rationale,
		"an empty rationale should pass through so the approve handler treats it as an unexplained approval")

	// Only the user's own input should land in chat — no usage message.
	require.Len(t, m.messages, 1)
	assert.Equal(t, "user", m.messages[0].Role)
	assert.Equal(t, "/approve", m.messages[0].Content)
}

// TestUpdate_ApproveCommandWhitespaceOnly pins that a bare "/approve "
// (which is exactly what the root TUI pre-fills when the operator presses
// `a`) still dispatches as an unexplained approval. Whitespace-only args
// are collapsed to empty — the retry path needs a body, but approval
// doesn't.
func TestUpdate_ApproveCommandWhitespaceOnly(t *testing.T) {
	m := New()
	m.textarea.SetValue("/approve    ")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd,
		"whitespace-only rationale should still dispatch an empty-rationale approval")
	msg := cmd()
	approveMsg, ok := msg.(ApproveCommandMsg)
	require.True(t, ok)
	assert.Empty(t, approveMsg.Rationale,
		"whitespace-only rationale must be normalised to empty so article body stays clean")
}

// TestUpdate_ApproveCommandPreservesInternalWhitespace mirrors the /changes
// invariant: operator-typed intra-rationale whitespace survives untouched
// into the emitted message so readable formatting isn't destroyed.
func TestUpdate_ApproveCommandPreservesInternalWhitespace(t *testing.T) {
	m := New()
	m.textarea.SetValue("/approve  covers    edge  cases")

	_, cmd := m.Update(enterKey())

	require.NotNil(t, cmd)
	msg := cmd()
	approveMsg, ok := msg.(ApproveCommandMsg)
	require.True(t, ok)
	assert.Equal(t, "covers    edge  cases", approveMsg.Rationale,
		"internal whitespace in the rationale must be preserved")
}

// TestSetInput_PrefillsAndPositionsCursor pins the affordance the root TUI
// relies on when the operator presses `a` from the pipeline panel: calling
// SetInput must replace the textarea contents AND put the cursor at the
// end so the next keystroke appends to the pre-fill instead of being
// inserted before it.
func TestSetInput_PrefillsAndPositionsCursor(t *testing.T) {
	m := New()
	m.SetInput("/approve ")

	assert.Equal(t, "/approve ", m.textarea.Value(),
		"SetInput must replace the textarea value with the supplied string")

	// Pressing Enter directly after SetInput must produce the expected
	// slash-command message. This is the "a + Enter = approve" UX path
	// and a regression that clobbered cursor position could leave stray
	// characters around the prefix.
	_, cmd := m.Update(enterKey())
	require.NotNil(t, cmd,
		"Enter after SetInput(\"/approve \") must dispatch the approve command")
	msg := cmd()
	approveMsg, ok := msg.(ApproveCommandMsg)
	require.True(t, ok, "expected ApproveCommandMsg, got %T", msg)
	assert.Empty(t, approveMsg.Rationale,
		"pressing Enter on the pre-fill alone should approve without rationale")
}

func TestUpdate_PipelineCommand(t *testing.T) {
	m := New()
	m.textarea.SetValue("/pipeline")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd, "should return a command for /pipeline")
	msg := cmd()
	_, ok := msg.(PipelineCommandMsg)
	require.True(t, ok, "cmd should produce a PipelineCommandMsg, got %T", msg)

	// The user's input should appear in messages.
	require.NotEmpty(t, m.messages)
	assert.Equal(t, "/pipeline", m.messages[0].Content)
	assert.Equal(t, "user", m.messages[0].Role)
}

func TestUpdate_HistoryCommand(t *testing.T) {
	m := New()
	m.textarea.SetValue("/history")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd, "should return a command for /history")
	msg := cmd()
	_, ok := msg.(HistoryCommandMsg)
	require.True(t, ok, "cmd should produce a HistoryCommandMsg, got %T", msg)

	// The user's input should appear in messages.
	require.NotEmpty(t, m.messages)
	assert.Equal(t, "/history", m.messages[0].Content)
	assert.Equal(t, "user", m.messages[0].Role)
}

func TestUpdate_UnknownCommand(t *testing.T) {
	m := New()
	m.textarea.SetValue("/foo")

	m, cmd := m.Update(enterKey())

	assert.Nil(t, cmd, "should not return a command for unknown slash command")

	require.Len(t, m.messages, 2)
	assert.Equal(t, "user", m.messages[0].Role)
	assert.Equal(t, "/foo", m.messages[0].Content)
	assert.Equal(t, "system", m.messages[1].Role)
	assert.Contains(t, m.messages[1].Content, "unknown command: /foo")
}

func TestUpdate_NormalInput(t *testing.T) {
	m := New()
	m.textarea.SetValue("hello world")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd, "normal input should produce a ChatRequestMsg command")
	msg := cmd()
	chatMsg, ok := msg.(ChatRequestMsg)
	require.True(t, ok, "cmd should produce a ChatRequestMsg, got %T", msg)
	assert.Equal(t, "hello world", chatMsg.Input)

	require.Len(t, m.messages, 1)
	assert.Equal(t, "user", m.messages[0].Role)
	assert.Equal(t, "hello world", m.messages[0].Content)
}

func TestUpdate_NormalInputWithHistory(t *testing.T) {
	m := New()
	m = m.AddMessage(Message{Role: "user", Content: "first"})
	m = m.AddMessage(Message{Role: "coordinator", Content: "response"})
	m = m.AddMessage(Message{Role: "system", Content: "stage started: refine"})
	m.textarea.SetValue("second question")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd)
	msg := cmd()
	chatMsg, ok := msg.(ChatRequestMsg)
	require.True(t, ok)
	assert.Equal(t, "second question", chatMsg.Input)

	// History should include user and coordinator messages, not system.
	require.Len(t, chatMsg.History, 2)
	assert.Equal(t, "user", chatMsg.History[0].Role)
	assert.Equal(t, "first", chatMsg.History[0].Content)
	assert.Equal(t, "coordinator", chatMsg.History[1].Role)
	assert.Equal(t, "response", chatMsg.History[1].Content)
}

func TestReplaceLastMessage(t *testing.T) {
	m := New()
	m = m.SetSize(80, 24)
	m = m.AddMessage(Message{Role: "user", Content: "hello"})
	m = m.AddMessage(Message{Role: "coordinator", Content: "..."})

	m = m.ReplaceLastMessage(Message{Role: "coordinator", Content: "actual response"})

	require.Len(t, m.messages, 2)
	assert.Equal(t, "actual response", m.messages[1].Content)
}

func TestReplaceLastMessage_Empty(t *testing.T) {
	m := New()
	m = m.ReplaceLastMessage(Message{Role: "coordinator", Content: "noop"})
	assert.Empty(t, m.messages, "replace on empty messages should be no-op")
}

func TestBuildChatHistory(t *testing.T) {
	msgs := []Message{
		{Role: "system", Content: "welcome"},
		{Role: "user", Content: "hello"},
		{Role: "coordinator", Content: "hi there"},
		{Role: "system", Content: "stage started"},
		{Role: "user", Content: "what happened"},
	}
	history := buildChatHistory(msgs, 20)

	require.Len(t, history, 3, "should exclude system messages")
	assert.Equal(t, "hello", history[0].Content)
	assert.Equal(t, "hi there", history[1].Content)
	assert.Equal(t, "what happened", history[2].Content)
}

func TestBuildChatHistory_Limit(t *testing.T) {
	var msgs []Message
	for i := 0; i < 30; i++ {
		msgs = append(msgs, Message{Role: "user", Content: fmt.Sprintf("msg-%d", i)})
	}
	history := buildChatHistory(msgs, 5)

	require.Len(t, history, 5)
	assert.Equal(t, "msg-25", history[0].Content, "should take the last 5")
}

func TestRenderSingleMessage_UserPreservesMarkdown(t *testing.T) {
	m := New()
	m = m.SetSize(80, 24)

	// User messages containing markdown syntax should NOT be rendered as
	// markdown — the literal characters must be preserved.
	// lipgloss wraps each line with ANSI escapes, so for multi-line input
	// we check that each line appears in the output.
	cases := []struct {
		name  string
		input string
		// lines expected to appear verbatim in the rendered output
		expect []string
	}{
		{"italic", "*italic text*", []string{"*italic text*"}},
		{"heading", "### Header", []string{"### Header"}},
		{"code block", "```go\nfmt.Println()\n```", []string{"```go", "fmt.Println()", "```"}},
		{"bold", "**bold**", []string{"**bold**"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := Message{Role: "user", Content: tc.input}
			rendered := m.renderSingleMessage(msg)
			for _, line := range tc.expect {
				assert.Contains(t, rendered, line,
					"user message should preserve %q literally", line)
			}
		})
	}
}

func TestRenderSingleMessage_CoordinatorRendersMarkdown(t *testing.T) {
	m := New()
	m = m.SetSize(80, 24)

	msg := Message{Role: "coordinator", Content: "# Hello\n\nThis is **bold**."}
	rendered := m.renderSingleMessage(msg)

	// Strip ANSI escapes so we test the actual visible text, not sequences
	// that happen to split "# " from "Hello".
	plain := ansi.Strip(rendered)

	// The rendered output should NOT contain the literal "# " prefix —
	// glamour transforms it into styled text.
	assert.NotContains(t, plain, "# Hello",
		"coordinator message should render markdown, not preserve literal syntax")

	// Heading text should still be present (uppercased by H1 style).
	assert.Contains(t, plain, "HELLO",
		"heading text should still appear in the rendered output (uppercased for H1)")
}

func TestRenderSingleMessage_CoordinatorNoLeadingBlankLine(t *testing.T) {
	m := New()
	m = m.SetSize(80, 24)

	msg := Message{Role: "coordinator", Content: "Some simple text."}
	rendered := m.renderSingleMessage(msg)

	// The rendered output should not start with a blank line —
	// that wastes viewport space.
	assert.NotEqual(t, "\n", string(rendered[0]),
		"coordinator message should not start with a leading newline")
}

func TestRenderSystemMessage_Framing(t *testing.T) {
	// Force a UTF-8 locale so we can assert on the canonical glyphs. On
	// non-UTF-8 terminals the framing falls back to ASCII; that path is
	// covered separately in TestFrameMessage_ASCIIFallback.
	t.Setenv("LC_ALL", "en_US.UTF-8")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	style.Init()
	m := New()
	m = m.SetSize(80, 24)

	msg := Message{Role: "system", Content: "stage started: refine"}
	rendered := m.renderSingleMessage(msg)
	plain := ansi.Strip(rendered)

	assert.Contains(t, plain, "┃", "system messages should carry a thick vertical left border")
	assert.Contains(t, plain, "⚙", "system messages should use the gear icon")
	assert.Contains(t, plain, "stage started: refine",
		"system message content should appear inside the frame")
}

func TestFrameMessage_RoleIcons(t *testing.T) {
	t.Setenv("LC_ALL", "en_US.UTF-8")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	style.Init()

	cases := []struct {
		role string
		icon string
	}{
		{"coordinator", "✦"},
		{"user", ">"},
		{"system", "⚙"},
	}
	for _, tc := range cases {
		t.Run(tc.role, func(t *testing.T) {
			framed := frameMessage("hello", tc.role, 0)
			plain := ansi.Strip(framed)
			assert.Contains(t, plain, "┃",
				"frame must include the thick vertical border")
			assert.Contains(t, plain, tc.icon,
				"frame for %q must include the %q icon", tc.role, tc.icon)
			assert.Contains(t, plain, "hello",
				"frame must preserve the message content")
		})
	}
}

func TestFrameMessage_MultiLineAlignment(t *testing.T) {
	t.Setenv("LC_ALL", "en_US.UTF-8")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	style.Init()

	framed := frameMessage("line one\nline two\nline three", "coordinator", 0)
	plain := ansi.Strip(framed)
	lines := strings.Split(plain, "\n")

	require.Len(t, lines, 3, "frame must preserve line count")
	assert.Contains(t, lines[0], "✦",
		"first line should carry the role icon")
	assert.NotContains(t, lines[1], "✦",
		"continuation lines should not repeat the icon")
	assert.NotContains(t, lines[2], "✦",
		"continuation lines should not repeat the icon")
	for i, line := range lines {
		assert.True(t, strings.HasPrefix(line, "┃"),
			"line %d should start with the vertical border, got %q", i, line)
	}
}

func TestRenderSystemMessage_Boxed(t *testing.T) {
	style.Init()

	rendered := RenderSystemMessage("hello world")
	plain := ansi.Strip(rendered)

	// A rounded box adds top and bottom border lines; the content sits
	// between them. Assert on the corner glyphs so we know the box is
	// actually drawn, not just a raw string pass-through.
	assert.Contains(t, plain, "╭", "boxed system message should draw a rounded top-left corner")
	assert.Contains(t, plain, "╰", "boxed system message should draw a rounded bottom-left corner")
	assert.Contains(t, plain, "hello world", "boxed system message should preserve its content")
}

func TestRenderSystemMessage_TruncatesLongContent(t *testing.T) {
	style.Init()

	// Build a message with more lines than the cap so truncation kicks in.
	var lines []string
	for i := 0; i < SystemMessageMaxLines+5; i++ {
		lines = append(lines, fmt.Sprintf("line %d", i))
	}
	rendered := RenderSystemMessage(strings.Join(lines, "\n"))
	plain := ansi.Strip(rendered)

	// The first kept lines should survive; the ones past the cap should be
	// replaced by the truncation footer.
	assert.Contains(t, plain, "line 0", "truncation should keep the first line")
	assert.Contains(t, plain, fmt.Sprintf("line %d", SystemMessageKeepLines-1),
		"truncation should keep up to SystemMessageKeepLines")
	assert.NotContains(t, plain, fmt.Sprintf("line %d", SystemMessageMaxLines),
		"truncation should drop lines past the cap")
	assert.Contains(t, plain, "Truncated",
		"truncation should surface a footer pointing at the logs")
}

func TestRenderMessages_BlankLineBetweenMessages(t *testing.T) {
	t.Setenv("LC_ALL", "en_US.UTF-8")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	style.Init()
	m := New()
	m = m.SetSize(80, 24)
	m = m.AddMessage(Message{Role: "user", Content: "hello"})
	m = m.AddMessage(Message{Role: "coordinator", Content: "hi there"})

	// The viewport content should contain both frames separated by at least
	// one unframed blank line. We scan the stripped content for a line that
	// carries no vertical border — that's the separator.
	plain := ansi.Strip(m.viewport.View())
	lines := strings.Split(plain, "\n")

	var sawBlank bool
	var sawBorder bool
	for _, line := range lines {
		trimmed := strings.TrimRight(line, " ")
		if strings.Contains(trimmed, "┃") {
			sawBorder = true
			continue
		}
		if sawBorder && trimmed == "" {
			sawBlank = true
			break
		}
	}
	assert.True(t, sawBlank,
		"renderMessages should insert a blank (unframed) line between messages")
}

func TestRenderSystemMessage_WidthClampedToRenderer(t *testing.T) {
	style.Init()

	// A Renderer narrower than the content's intrinsic width should clamp the
	// box so the surrounding frameMessage prefix still has room on the right.
	// The box's outer width must be exactly outerWidth - systemBoxFrameOverhead
	// so the frame prefix (border + space + icon + space) can sit to its left
	// without pushing the right edge off the viewport.
	const outerWidth = 40
	wantBoxWidth := outerWidth - systemBoxFrameOverhead

	r := NewRenderer(outerWidth)
	rendered := r.RenderSystemMessage(strings.Repeat("x", 200))
	lines := strings.Split(rendered, "\n")
	require.NotEmpty(t, lines, "boxed output should produce at least one line")

	for i, line := range lines {
		assert.Equal(t, wantBoxWidth, lipgloss.Width(line),
			"line %d: box width must equal outerWidth (%d) - systemBoxFrameOverhead (%d)",
			i, outerWidth, systemBoxFrameOverhead)
	}
}

// styleForegroundHex returns the hex-encoded foreground of a lipgloss style.
// Used to assert on the concrete role-to-color binding without reaching into
// lipgloss internals.
func styleForegroundHex(s lipgloss.Style) string {
	fg := s.GetForeground()
	r, g, b, _ := fg.RGBA()
	return fmt.Sprintf("#%02X%02X%02X", r>>8, g>>8, b>>8)
}

// TestRoleStyles_ColorMapping pins the chat-framing spec's role-to-color
// mapping directly on the style package vars:
//
//	coordinator -> Primary
//	user        -> Accent
//	system      -> Muted
//
// This is the canonical regression guard for the swap: any future change to
// CoordinatorStyle / UserStyle / SystemStyle that drifts from this mapping
// leaves the markdown-color invariant (TestMarkdownStyle_CoordinatorColorsMatchCoordinatorStyle)
// free to render green while this test fires red.
func TestRoleStyles_ColorMapping(t *testing.T) {
	style.Init()
	theme := style.CurrentTheme()

	cases := []struct {
		name    string
		got     lipgloss.Style
		wantHex string
		wantTag string
	}{
		{"CoordinatorStyle", style.CoordinatorStyle, style.ColorToHex(theme.Primary), "Primary"},
		{"UserStyle", style.UserStyle, style.ColorToHex(theme.Accent), "Accent"},
		{"SystemStyle", style.SystemStyle, style.ColorToHex(theme.Muted), "Muted"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.wantHex, styleForegroundHex(tc.got),
				"%s must use theme.%s (%s) per the framing spec",
				tc.name, tc.wantTag, tc.wantHex)
		})
	}
}

// TestMarkdownStyle_CoordinatorColorsMatchCoordinatorStyle pins the invariant
// that glamour-rendered coordinator markdown uses the same Primary color as
// the plain-text CoordinatorStyle frame. Without this, the body of a
// coordinator message would render in Accent while its frame is Primary —
// the half-swap bug that the framing spec explicitly forbids.
//
// This test proves the markdown side of the invariant by comparing glamour's
// style config against theme.Primary. The other side — that CoordinatorStyle
// itself actually uses theme.Primary — is pinned in TestRoleStyles_ColorMapping
// above. Both sides are needed: a regression that flipped CoordinatorStyle
// back to Accent would leave this test green on its own.
func TestMarkdownStyle_CoordinatorColorsMatchCoordinatorStyle(t *testing.T) {
	style.Init()

	cfg := MarkdownStyle()
	theme := style.CurrentTheme()
	wantPrimary := style.ColorToHex(theme.Primary)
	wantAccent := style.ColorToHex(theme.Accent)

	// Anchor: the coordinator role must actually map to Primary at the style
	// level. If this ever flips, the per-element assertions below still pass
	// against theme.Primary but the frame colour no longer matches —
	// catching that requires asserting the role-to-style binding explicitly.
	assert.Equal(t, wantPrimary, styleForegroundHex(style.CoordinatorStyle),
		"CoordinatorStyle must use theme.Primary so the glamour body colour matches the frame")

	// Body text elements must resolve to the theme's Primary color so the
	// markdown output sits under the same Primary-colored coordinator frame.
	primaryCases := []struct {
		name string
		got  *string
	}{
		{"Document", cfg.Document.Color},
		{"Heading", cfg.Heading.Color},
		{"H1", cfg.H1.Color},
		{"H2", cfg.H2.Color},
		{"H3", cfg.H3.Color},
		{"Text", cfg.Text.Color},
		{"Emph", cfg.Emph.Color},
		{"Strong", cfg.Strong.Color},
		{"Code", cfg.Code.Color},
		{"LinkText", cfg.LinkText.Color},
	}
	for _, tc := range primaryCases {
		t.Run(tc.name+"_Primary", func(t *testing.T) {
			require.NotNil(t, tc.got, "%s.Color must be set", tc.name)
			assert.Equal(t, wantPrimary, *tc.got,
				"%s should use theme.Primary (%s) to match CoordinatorStyle",
				tc.name, wantPrimary)
		})
	}

	// Links themselves stay on Accent so they remain visually distinct from
	// the surrounding Primary body text.
	require.NotNil(t, cfg.Link.Color, "Link.Color must be set")
	assert.Equal(t, wantAccent, *cfg.Link.Color,
		"Link.Color should use theme.Accent to contrast the Primary body text")
}

// TestRenderSystemMessage_NarrowWidthDegradesSafely pins the overflow
// regression: at very narrow renderer widths the box can no longer sit
// inside the surrounding frame, so renderSystemMessage falls back to
// unboxed muted content instead of forcing a guaranteed-overflowing box.
// This is the behaviour the previous clamp violated by pinning maxBox
// at a minimum of 5 columns — a fixed-width box of 5 plus the frame
// prefix of 4 can never fit inside a viewport of 8 or below.
//
// The overflow that matters is fixed-width rendering: a plain muted
// content string wraps via the viewport's soft-wrap, but a lipgloss box
// with an explicit Width() set cannot be soft-wrapped and will spill off
// the right edge. We assert that no box glyphs render in the narrow path
// so no fixed-width element can overflow.
func TestRenderSystemMessage_NarrowWidthDegradesSafely(t *testing.T) {
	style.Init()

	// Widths below systemBoxFrameOverhead + systemBoxMinWidth (= 9) cannot
	// accommodate a legible box after the frame prefix has taken its 4
	// columns. The renderer must therefore skip the box entirely so the
	// surrounding frame-prefix can still fit on the narrow viewport.
	for _, w := range []int{1, 2, 3, 4, 5, 6, 7, 8} {
		t.Run(fmt.Sprintf("width-%d", w), func(t *testing.T) {
			r := NewRenderer(w)
			rendered := r.RenderSystemMessage("hello world")
			plain := ansi.Strip(rendered)

			// No rounded-corner glyphs means no box was drawn — the fall-back
			// branch fired as expected. The absence of a fixed-width box is
			// what actually prevents the forced overflow.
			assert.NotContains(t, plain, "╭",
				"width %d should not draw a box; got %q", w, plain)
			assert.NotContains(t, plain, "╰",
				"width %d should not draw a box; got %q", w, plain)
			assert.NotContains(t, plain, "╮",
				"width %d should not draw a box; got %q", w, plain)
			assert.NotContains(t, plain, "╯",
				"width %d should not draw a box; got %q", w, plain)

			// Content must still survive so the surrounding frame has
			// something to wrap via soft-wrap.
			assert.Contains(t, plain, "hello world",
				"width %d should preserve system content in the fall-back path", w)
		})
	}

	// At exactly the threshold the box should render again, sized so the
	// outer dimensions fit inside the frame budget. This is the boundary the
	// previous clamp's minimum-5 pin violated.
	t.Run("threshold-9", func(t *testing.T) {
		const w = 9
		r := NewRenderer(w)
		rendered := r.RenderSystemMessage("hi")
		plain := ansi.Strip(rendered)
		assert.Contains(t, plain, "╭",
			"width %d should draw a box (threshold case)", w)
		// Each rendered line must stay within outerWidth - frame overhead so
		// the surrounding frameMessage prefix can sit to its left without
		// pushing the right edge off the viewport.
		wantBoxWidth := w - systemBoxFrameOverhead
		for i, line := range strings.Split(rendered, "\n") {
			assert.Equal(t, wantBoxWidth, lipgloss.Width(line),
				"threshold line %d: box width must equal %d, got %d (%q)",
				i, wantBoxWidth, lipgloss.Width(line), line)
		}
	})
}

func TestRenderSystemMessage_ShortContentNotTruncated(t *testing.T) {
	style.Init()

	// A message shorter than the cap must not gain a truncation footer.
	rendered := RenderSystemMessage("stage started: refine")
	plain := ansi.Strip(rendered)

	assert.Contains(t, plain, "stage started: refine")
	assert.NotContains(t, plain, "Truncated",
		"short system messages should not be truncated")
}

// TestFrameMessage_WrapsLongLinesWithGutter is the regression guard for the
// soft-wrap-without-gutter bug that killed hc-k3t.3's first implement run.
// A long single-line message must be pre-wrapped so EVERY display line the
// viewport gets already carries the border prefix — viewport.SoftWrap is
// off, and even if it weren't, continuation lines must never lose the gutter.
func TestFrameMessage_WrapsLongLinesWithGutter(t *testing.T) {
	t.Setenv("LC_ALL", "en_US.UTF-8")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	style.Init()

	// A sentence longer than contentWidth (20 - 4 = 16). Word-wrap produces
	// multiple lines; each must carry the border.
	msg := "this message is longer than the narrow viewport can display"
	framed := frameMessage(msg, "coordinator", 20)
	plain := ansi.Strip(framed)
	lines := strings.Split(plain, "\n")

	require.Greater(t, len(lines), 1, "message must wrap into multiple display lines")
	assert.Contains(t, lines[0], "✦",
		"first line should carry the role icon")
	for i, line := range lines {
		assert.True(t, strings.HasPrefix(line, "┃"),
			"line %d must begin with the vertical border gutter, got %q", i, line)
	}
	for i, line := range lines[1:] {
		assert.NotContains(t, line, "✦",
			"continuation line %d should not repeat the icon", i+1)
	}
}

func TestFrameMessage_ASCIIFallback(t *testing.T) {
	t.Setenv("LC_ALL", "POSIX")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	style.Init()

	framed := frameMessage("hello", "coordinator", 0)
	plain := ansi.Strip(framed)
	assert.Contains(t, plain, "|",
		"non-UTF-8 locale should fall back to '|' border glyph")
	assert.Contains(t, plain, "*",
		"non-UTF-8 locale should fall back to '*' coordinator icon")
	assert.NotContains(t, plain, "┃",
		"non-UTF-8 locale must not emit the Unicode border")
}

func TestRenderSingleMessage_LoadingIndicator(t *testing.T) {
	// Force a UTF-8 locale so spinnerByName picks the Braille "dot" set.
	// On non-UTF-8 environments (CI containers with LANG=C) the chat package
	// would fall back to spinner.Line and the Braille assertion below would
	// flake.
	t.Setenv("LC_ALL", "en_US.UTF-8")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	style.Init()
	m := New()
	m = m.SetSize(80, 24)

	msg := Message{Role: "coordinator", IsLoading: true, LoadingText: "Thinking..."}
	rendered := m.renderSingleMessage(msg)
	plain := ansi.Strip(rendered)

	// The loading text should appear verbatim in the rendered output.
	assert.Contains(t, plain, "Thinking...",
		"loading message should render its LoadingText")

	// A spinner frame should precede the text. The default theme spinner is
	// "dot" which renders Braille glyphs (Unicode U+2800–U+28FF). Confirm at
	// least one Braille rune appears in the rendered output so we know the
	// spinner is actually animating, not just padding the text.
	hasBraille := false
	for _, r := range plain {
		if r >= 0x2800 && r <= 0x28FF {
			hasBraille = true
			break
		}
	}
	assert.True(t, hasBraille,
		"loading message should render a Braille spinner frame; got %q", plain)
}

func TestRenderSingleMessage_LoadingIndicator_DefaultsText(t *testing.T) {
	style.Init()
	m := New()
	m = m.SetSize(80, 24)

	// With no LoadingText, renderSingleMessage should fall back to a sensible
	// default so the spinner doesn't appear to spin next to empty space.
	msg := Message{Role: "coordinator", IsLoading: true}
	plain := ansi.Strip(m.renderSingleMessage(msg))
	assert.Contains(t, plain, "Thinking...",
		"loading message without explicit text should default to 'Thinking...'")
}

func TestReplaceLastMessage_SwapsLoadingPlaceholder(t *testing.T) {
	m := New()
	m = m.SetSize(80, 24)
	m = m.AddMessage(Message{Role: "user", Content: "hello"})
	m = m.AddMessage(Message{
		Role:        "coordinator",
		IsLoading:   true,
		LoadingText: "Thinking...",
	})

	// Precondition: a loading message exists and should be visible in the
	// viewport.
	require.True(t, m.messages[1].IsLoading,
		"precondition: second message is the loading placeholder")

	// Replace it with the final coordinator response.
	final := Message{Role: "coordinator", Content: "done"}
	m = m.ReplaceLastMessage(final)

	require.Len(t, m.messages, 2)
	assert.False(t, m.messages[1].IsLoading,
		"replaced message must no longer be in loading state")
	assert.Equal(t, "done", m.messages[1].Content)

	// After replacement, the spinner tick loop should terminate — hasLoadingMessage
	// must return false so a subsequent TickMsg yields a nil command.
	assert.False(t, m.hasLoadingMessage(),
		"no loading messages should remain after replacement")
}

func TestSpinnerTick_ReturnsCommand(t *testing.T) {
	style.Init()
	m := New()
	cmd := m.SpinnerTick()
	require.NotNil(t, cmd, "SpinnerTick must return a command to drive the animation")
}

func TestSpinnerTick_NoOpWhenAlreadyActive(t *testing.T) {
	style.Init()
	m := New()

	// First call starts the tick chain.
	first := m.SpinnerTick()
	require.NotNil(t, first, "first SpinnerTick must return a command")

	// Second call while a chain is already in flight must be a no-op so we
	// don't spawn a parallel tick loop (which would advance the spinner at
	// 2x rate and waste wakeups).
	second := m.SpinnerTick()
	assert.Nil(t, second, "subsequent SpinnerTick while active must return nil")
}

func TestSpinnerActive_ClearedWhenLoadingDone(t *testing.T) {
	style.Init()
	m := New()
	m = m.SetSize(80, 24)
	m = m.AddMessage(Message{
		Role: "coordinator", IsLoading: true, LoadingText: "Thinking...",
	})

	// Start ticking.
	tick := m.SpinnerTick()()
	updated, _ := m.Update(tick)
	require.True(t, updated.spinnerActive, "spinnerActive should remain true while loading messages exist")

	// Replace the loading message with a completed one. The next tick should
	// terminate the loop and clear the active flag, allowing a fresh chain
	// to start later.
	updated = updated.ReplaceMessageAt(0, Message{Role: "coordinator", Content: "done"})
	tick = updated.spinner.Tick()
	updated, cmd := updated.Update(tick)
	assert.Nil(t, cmd, "tick handler should return nil when no loading messages remain")
	assert.False(t, updated.spinnerActive, "spinnerActive should be cleared when loading completes")

	// A fresh SpinnerTick after the chain terminated must return a new cmd.
	again := updated.SpinnerTick()
	assert.NotNil(t, again, "SpinnerTick after termination must start a new chain")
}

func TestUpdate_SpinnerTick_KeepsTickingWhileLoading(t *testing.T) {
	style.Init()
	m := New()
	m = m.SetSize(80, 24)
	m = m.AddMessage(Message{
		Role: "coordinator", IsLoading: true, LoadingText: "Thinking...",
	})

	// Simulate a tick delivered by the bubbletea runtime. The chat model must
	// advance the spinner and return a follow-up command so the animation
	// continues.
	tick := m.SpinnerTick()()
	updated, cmd := m.Update(tick)

	require.NotNil(t, cmd,
		"tick handler should return a follow-up tick command while a loading message exists")
	assert.True(t, updated.hasLoadingMessage(),
		"loading state must be preserved across tick handling")
}

func TestUpdate_SpinnerTick_StopsWhenLoadingCleared(t *testing.T) {
	style.Init()
	m := New()
	m = m.SetSize(80, 24)

	// No loading messages in the history — a tick should be a no-op and
	// return nil so the animation loop terminates.
	tick := m.SpinnerTick()()
	_, cmd := m.Update(tick)
	assert.Nil(t, cmd,
		"tick handler should return nil when no loading messages remain")
}

func TestDetectCodeLanguage_GoDetected(t *testing.T) {
	// Untagged block with clearly Go code — chroma should detect it.
	input := "```\npackage main\n\nimport \"fmt\"\n\nfunc main() {\n\tfmt.Println(\"hello\")\n}\n```"
	result := detectCodeLanguage(input)
	assert.Contains(t, result, "```go",
		"untagged Go code should be detected and tagged by chroma")
}

func TestDetectCodeLanguage_TaggedPreserved(t *testing.T) {
	input := "```python\nprint('hello')\n```"
	result := detectCodeLanguage(input)
	assert.Equal(t, input, result, "already-tagged fences should not be modified")
}

func TestDetectCodeLanguage_UnknownLeftUntagged(t *testing.T) {
	// Plain text that chroma cannot confidently identify should remain untagged.
	input := "```\nsome random text\nthat is not code\n```"
	result := detectCodeLanguage(input)
	assert.Equal(t, input, result,
		"untagged blocks that chroma cannot identify should remain untagged")
}

func TestNew_PromptMatchesLocaleCapability(t *testing.T) {
	// Ensure the theme is resolved before we inspect derived fields.
	style.Init()
	m := New()
	got := m.textarea.Prompt
	want := "❯ "
	if !style.SupportsUTF8() {
		want = "> "
	}
	assert.Equal(t, want, got, "prompt should adapt to the active locale's UTF-8 support")
}

// TestSetSize_DynamicTextareaHeight pins the core behaviour of the reclaimed
// vertical real estate: the textarea rests at one row, grows one row per
// logical newline up to textareaMaxHeight, and clamps beyond the cap so the
// viewport can't be squeezed arbitrarily small. This is the automated half
// of the plan's verification — the manual path exercises keypress flow
// through Update(), which we cover separately in
// TestUpdate_ResyncsLayoutWhenTextareaGrows.
func TestSetSize_DynamicTextareaHeight(t *testing.T) {
	style.Init()

	cases := []struct {
		name       string
		value      string
		wantHeight int
	}{
		{"empty resting", "", textareaMinHeight},
		{"single line", "hello", textareaMinHeight},
		{"two logical lines", "line1\nline2", 2},
		{"three logical lines at cap", "l1\nl2\nl3", textareaMaxHeight},
		{"five logical lines clamped", "a\nb\nc\nd\ne", textareaMaxHeight},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := New()
			m.textarea.SetValue(tc.value)
			m = m.SetSize(80, 24)
			assert.Equal(t, tc.wantHeight, m.textarea.Height(),
				"%s: textarea.Height() should track LineCount clamped to [%d,%d]",
				tc.name, textareaMinHeight, textareaMaxHeight)
		})
	}
}

// TestSetSize_ViewportReclaimsRowsFromTextarea pins the complementary
// invariant: the viewport grows or shrinks inversely to the textarea. A
// three-row textarea plus a one-row textarea on the same outer panel must
// leave the viewport exactly two rows shorter in the grown case. Without
// this, a regression that decoupled viewportHeight from taHeight could
// leave the textarea stealing space from the border row or overlapping
// with the separator.
func TestSetSize_ViewportReclaimsRowsFromTextarea(t *testing.T) {
	style.Init()

	m := New()
	m = m.SetSize(80, 24)
	restingVPHeight := m.viewport.Height()
	require.Equal(t, textareaMinHeight, m.textarea.Height(),
		"precondition: textarea rests at min height")

	m.textarea.SetValue("a\nb\nc")
	m = m.SetSize(80, 24)
	grownVPHeight := m.viewport.Height()

	assert.Equal(t, textareaMaxHeight, m.textarea.Height(),
		"textarea should grow to max height with three logical lines")
	delta := textareaMaxHeight - textareaMinHeight
	assert.Equal(t, restingVPHeight-delta, grownVPHeight,
		"viewport should cede exactly %d rows when textarea grows from %d to %d",
		delta, textareaMinHeight, textareaMaxHeight)
}

// TestResyncLayoutIfTextareaChanged_GrowAndShrink directly exercises the
// resync helper to pin the height math: when the clamped desired height
// moves (e.g. 1→3 on growth, 3→1 on Reset) the textarea picks up the new
// size on the next resync call. This guards against refactors that
// decouple textarea.Height() from textareaDynamicHeight() or forget to
// call resync after Reset.
//
// (Originally named TestUpdate_ResyncsLayoutWhenTextareaGrows, but that
// name misrepresented what it covers — this test only exercises the
// helper directly. Update-driven coverage lives in
// TestUpdate_ResyncShrinksTextareaOnEnterSend below.)
func TestResyncLayoutIfTextareaChanged_GrowAndShrink(t *testing.T) {
	style.Init()

	m := New()
	m = m.SetSize(80, 24)
	require.Equal(t, textareaMinHeight, m.textarea.Height(),
		"precondition: textarea starts at min height")

	// Seed a multi-line value and re-run SetSize manually so the textarea
	// actually rendered at textareaMinHeight while its LineCount is above
	// it — i.e. the desync state the resync is responsible for healing.
	m.textarea.SetHeight(textareaMinHeight)
	m.textarea.SetValue("l1\nl2\nl3")
	require.Equal(t, textareaMinHeight, m.textarea.Height(),
		"precondition: SetValue alone must not resize the textarea")

	// Drive the resync directly. beforeHeight reflects the clamped snapshot
	// Update would have captured at the prior frame's entry (when the
	// textarea was still single-line).
	m = m.resyncLayoutIfTextareaChanged(textareaMinHeight)
	assert.Equal(t, textareaMaxHeight, m.textarea.Height(),
		"resync should pick up the new clamped height and grow the textarea to the cap")

	// Resetting the textarea (as Enter-on-send does) must shrink back to
	// the minimum on the next resync, not strand the taller layout.
	m.textarea.Reset()
	m = m.resyncLayoutIfTextareaChanged(textareaMaxHeight)
	assert.Equal(t, textareaMinHeight, m.textarea.Height(),
		"after Reset, resync should shrink the textarea back to min height")
}

// TestResyncLayoutIfTextareaChanged_AboveCapIsNoop pins the Copilot-flagged
// invariant: going from 4 logical lines to 5 (both clamped to
// textareaMaxHeight) must NOT trigger a SetSize cycle. The previous
// implementation compared raw LineCount and would rerun SetSize +
// renderMessages on every newline past the cap, even though neither the
// textarea height nor the viewport height actually changes. Comparing
// clamped heights instead closes that loophole.
func TestResyncLayoutIfTextareaChanged_AboveCapIsNoop(t *testing.T) {
	style.Init()

	m := New()
	m = m.SetSize(80, 24)
	m.textarea.SetValue("l1\nl2\nl3\nl4") // 4 lines → clamped to textareaMaxHeight
	m = m.SetSize(80, 24)
	require.Equal(t, textareaMaxHeight, m.textarea.Height(),
		"precondition: textarea is clamped at max height")
	vpHeightAtCap := m.viewport.Height()

	// Adding a fifth logical line keeps the clamped height at max; the
	// viewport must not churn.
	m.textarea.SetValue("l1\nl2\nl3\nl4\nl5")
	m = m.resyncLayoutIfTextareaChanged(textareaMaxHeight)
	assert.Equal(t, textareaMaxHeight, m.textarea.Height(),
		"textarea stays at cap when growing past max")
	assert.Equal(t, vpHeightAtCap, m.viewport.Height(),
		"viewport height must not change when clamped height is unchanged — avoids pointless SetSize/renderMessages cycles on every keystroke past the cap")
}

// TestUpdate_ResyncShrinksTextareaOnEnterSend drives the real Update
// path with an Enter keypress to verify the grown→reset transition flows
// through the production code — not just the helper. A multi-line
// textarea sends its content on Enter (Reset is called internally) and
// Update's deferred resync must shrink the textarea back to min height
// before returning. Without this, a user who sends a multi-line message
// would see the input stay tall with no content in it.
func TestUpdate_ResyncShrinksTextareaOnEnterSend(t *testing.T) {
	style.Init()

	m := New()
	m = m.SetSize(80, 24)
	// Seed a multi-line value and call SetSize so the textarea is
	// actually rendered at max height, matching the state an operator
	// would see after typing three lines.
	m.textarea.SetValue("first\nsecond\nthird")
	m = m.SetSize(80, 24)
	require.Equal(t, textareaMaxHeight, m.textarea.Height(),
		"precondition: textarea is at max height before Enter")

	// Enter through Update triggers the send branch — the content is
	// emitted as a user message and the textarea is Reset internally.
	updated, _ := m.Update(enterKey())
	assert.Equal(t, textareaMinHeight, updated.textarea.Height(),
		"Update must resync the textarea back to min height after Enter-on-send Reset; otherwise the input stays visually tall with no content in it")
}

func TestSetFocus_TogglesFocusedState(t *testing.T) {
	style.Init()
	m := New()
	require.True(t, m.Focused(), "chat panel should start focused")

	m = m.SetFocus(false)
	assert.False(t, m.Focused(), "SetFocus(false) should clear focus")

	m = m.SetFocus(true)
	assert.True(t, m.Focused(), "SetFocus(true) should restore focus")
}

// bgColorHex extracts the background color hex from a lipgloss.Style's
// base. Lipgloss never returns nil here — an unset background surfaces as
// a zero-valued color (RGBA 0,0,0,0), which we report as "".
func bgColorHex(s lipgloss.Style) string {
	bg := s.GetBackground()
	r, g, b, a := bg.RGBA()
	if r == 0 && g == 0 && b == 0 && a == 0 {
		return ""
	}
	return style.ColorToHex(color.RGBA{R: uint8(r >> 8), G: uint8(g >> 8), B: uint8(b >> 8), A: 0xFF})
}

func TestSetFocus_AppliesBackgroundSecondary(t *testing.T) {
	style.Init()
	m := New()

	// Panel starts focused, so the textarea base should already have
	// BackgroundSecondary applied (set by New).
	wantHex := style.ColorToHex(style.CurrentTheme().BackgroundSecondary)
	require.NotEmpty(t, wantHex, "theme should resolve BackgroundSecondary to a color")

	focused := m.textarea.Styles().Focused.Base
	assert.Equal(t, wantHex, bgColorHex(focused),
		"focused textarea should use BackgroundSecondary when panel starts focused")

	// Blurring should clear the background.
	m = m.SetFocus(false)
	blurredAfterBlur := m.textarea.Styles().Blurred.Base
	assert.NotEqual(t, wantHex, bgColorHex(blurredAfterBlur),
		"blurred textarea should not carry BackgroundSecondary when panel is unfocused")

	// Refocusing should restore it.
	m = m.SetFocus(true)
	focusedAfterRefocus := m.textarea.Styles().Focused.Base
	assert.Equal(t, wantHex, bgColorHex(focusedAfterRefocus),
		"refocused textarea should restore BackgroundSecondary")
}

func TestDetectCodeLanguage_MultipleBlocks(t *testing.T) {
	// Multiple blocks: one tagged (preserved), one untagged plaintext (unchanged).
	input := "```json\n{\"key\": \"value\"}\n```\n\nSome text\n\n```\nplain text notes\n```"
	result := detectCodeLanguage(input)
	assert.Contains(t, result, "```json",
		"already-tagged json fence should be preserved")
	// The plaintext block should remain untagged since chroma won't detect it.
	lines := strings.Split(result, "\n")
	// Find the second ``` opening fence
	fenceCount := 0
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") && trimmed != "```json" {
			fenceCount++
			if fenceCount == 2 { // second untagged opening fence
				assert.Equal(t, "```", trimmed,
					"undetectable plaintext block should remain untagged")
			}
		}
	}
}

// TestSetDimmed_TracksState verifies the dim flag flips on SetDimmed and
// that the Dimmed() getter reflects the change. The flag is a pure
// rendering cue — no side effects on viewport, messages, or textarea
// state — so the assertion set is intentionally thin.
func TestSetDimmed_TracksState(t *testing.T) {
	m := New()
	assert.False(t, m.Dimmed(), "new chat model defaults to not dimmed")

	m = m.SetDimmed(true)
	assert.True(t, m.Dimmed(), "SetDimmed(true) toggles the dim flag on")

	m = m.SetDimmed(false)
	assert.False(t, m.Dimmed(), "SetDimmed(false) toggles the dim flag off")
}

// TestView_BorderTrio verifies the focus/dim/normal precedence: focus
// always wins, dim applies only when unfocused, and the default
// (unfocused + not dimmed) falls through to the muted border. Rather
// than grep for ANSI escapes we compare View outputs across states —
// distinct borders must produce distinct renders when the child body is
// identical.
func TestView_BorderTrio(t *testing.T) {
	style.Init()

	base := New().SetSize(40, 10)

	// Focused + not dimmed: the active input target.
	focused := base
	focused.focused = true
	focused = focused.SetDimmed(false)

	// Unfocused + dimmed: workspace is masked by an overlay.
	dimmed := base
	dimmed.focused = false
	dimmed = dimmed.SetDimmed(true)

	// Unfocused + not dimmed: the default resting state when another
	// workspace panel owns focus and no overlay is present.
	normal := base
	normal.focused = false
	normal = normal.SetDimmed(false)

	focusedView := focused.View()
	dimmedView := dimmed.View()
	normalView := normal.View()

	// All three states must render distinct output — if any two match
	// then the border trio has collapsed and the visual contract is broken.
	assert.NotEqual(t, focusedView, dimmedView, "focused and dimmed must render different borders")
	assert.NotEqual(t, focusedView, normalView, "focused and normal must render different borders")
	assert.NotEqual(t, dimmedView, normalView, "dimmed and normal must render different borders")

	// Focus trumps dim: a focused+dimmed panel must render identically
	// to focused+not-dimmed (the dim flag is ignored when focused).
	focusedAndDimmed := base
	focusedAndDimmed.focused = true
	focusedAndDimmed = focusedAndDimmed.SetDimmed(true)
	assert.Equal(t, focusedView, focusedAndDimmed.View(),
		"focus must trump dim so the active input never reads as inactive chrome")
}
