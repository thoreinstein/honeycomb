// Package chat — renderer.go provides markdown rendering for coordinator messages.
package chat

import (
	"image/color"
	"strings"
	"sync"

	"charm.land/lipgloss/v2"
	"github.com/alecthomas/chroma/v2/lexers"
	"github.com/charmbracelet/glamour"
	"github.com/charmbracelet/glamour/ansi"
	xansi "github.com/charmbracelet/x/ansi"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// MaxMarkdownSize is the maximum byte length of content that will be
// rendered as markdown. Anything larger is returned as plain text.
const MaxMarkdownSize = 1 << 20 // 1 MiB

// Renderer wraps a glamour TermRenderer with width-aware re-creation.
type Renderer struct {
	mu       sync.Mutex
	width    int
	renderer *glamour.TermRenderer
}

// NewRenderer creates a Renderer with the given initial width.
func NewRenderer(width int) *Renderer {
	r := &Renderer{width: width}
	r.rebuild()
	return r
}

// SetWidth updates the wrap width and rebuilds the internal renderer.
func (r *Renderer) SetWidth(width int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.width == width {
		return
	}
	r.width = width
	r.rebuild()
}

// RenderMarkdown renders content as styled markdown for coordinator messages.
// Returns the plain content on error or if the content exceeds MaxMarkdownSize.
func (r *Renderer) RenderMarkdown(content string) string {
	if len(content) > MaxMarkdownSize {
		return content
	}

	// Pre-process untagged code blocks with language detection hint.
	content = detectCodeLanguage(content)

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.renderer == nil {
		return content
	}

	out, err := r.renderer.Render(content)
	if err != nil {
		return content
	}
	// glamour adds leading/trailing newlines; trim for inline display.
	return strings.Trim(out, "\n")
}

// SystemMessageMaxLines is the cap on how many lines of system content the
// chat renders inline. Anything above the cap is truncated to the first
// SystemMessageKeepLines and replaced with a footer pointing at the full
// logs, so a burst of pipeline chatter can't drown the conversation.
const (
	SystemMessageMaxLines  = 12
	SystemMessageKeepLines = 10
	systemTruncationFooter = "... [Truncated. Use ctrl+l for full logs]"
)

// systemBoxFrameOverhead is the number of columns the frameMessage prefix
// steals from the viewport width when computing how wide the boxed content
// can be. Aliased to framePrefixWidth so the system box and the frame share
// a single source of truth for the reserved gutter.
const systemBoxFrameOverhead = framePrefixWidth

// RenderSystemMessage wraps system content in a muted, rounded box and
// truncates long payloads. The box visually quarantines pipeline chatter and
// tool output from the conversation stream; the truncation footer points the
// user at the logs overlay when content has been clipped. The surrounding
// vertical-border frame (see frameMessage) is added outside this function so
// the box sits inside the role-colored frame without double-bordering.
//
// This is a free function so callers without a Renderer (tests, stateless
// paths) can still produce a boxed system message; width clamping lives on
// the Renderer method variant below.
func RenderSystemMessage(content string) string {
	return renderSystemMessage(content, 0)
}

// RenderSystemMessage on a Renderer respects the current wrap width so the
// box never overflows the viewport. A width of 0 disables clamping, which
// matches the free-function behaviour used by tests.
func (r *Renderer) RenderSystemMessage(content string) string {
	r.mu.Lock()
	width := r.width
	r.mu.Unlock()
	return renderSystemMessage(content, width)
}

// systemBoxMinWidth is the smallest outer-width a rounded system box can be
// drawn at without truncating below a single content column: two border
// columns + two padding columns + one content column. Below this the box
// cannot render legibly, so renderSystemMessage falls back to unboxed
// content instead of forcing an overflow.
const systemBoxMinWidth = 5

func renderSystemMessage(content string, outerWidth int) string {
	lines := strings.Split(content, "\n")
	if len(lines) > SystemMessageMaxLines {
		kept := append([]string{}, lines[:SystemMessageKeepLines]...)
		kept = append(kept, systemTruncationFooter)
		lines = kept
	}
	boxed := strings.Join(lines, "\n")

	theme := style.CurrentTheme()

	// Cap the box's outer width so the surrounding frameMessage prefix
	// doesn't push the right edge off the viewport. When the available width
	// cannot fit a legible box (border + padding + at least one content
	// column) the box is skipped entirely and the content is returned
	// unboxed — the surrounding frame still wraps it, but we refuse to draw
	// a guaranteed-overflowing box just to preserve the visual.
	if outerWidth > 0 {
		maxBox := outerWidth - systemBoxFrameOverhead
		if maxBox < systemBoxMinWidth {
			return lipgloss.NewStyle().Foreground(theme.Muted).Render(boxed)
		}
		return lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(theme.Muted).
			Foreground(theme.Muted).
			Padding(0, 1).
			Width(maxBox).
			Render(boxed)
	}

	return lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(theme.Muted).
		Foreground(theme.Muted).
		Padding(0, 1).
		Render(boxed)
}

// roleGlyphs resolves the vertical border, leading icon, and color for a
// given chat role. The ornaments fall back to ASCII on non-UTF-8 locales so
// the panel stays legible under minimal terminals.
//
// Border/icon pairs:
//   - coordinator: "┃" + "✦" (Primary)
//   - user:        "┃" + ">" (Accent)
//   - system:      "┃" + "⚙" (Muted)
//
// Unknown roles inherit the system palette so stray messages still render
// with a visible frame instead of silently disappearing.
func roleGlyphs(role string) (border, icon string, fg color.Color) {
	theme := style.CurrentTheme()
	utf8 := style.SupportsUTF8()

	border = "┃"
	if !utf8 {
		border = "|"
	}

	switch role {
	case "coordinator":
		icon = "✦"
		if !utf8 {
			icon = "*"
		}
		fg = theme.Primary
	case "user":
		icon = ">"
		fg = theme.Accent
	case "system":
		icon = "⚙"
		if !utf8 {
			icon = "#"
		}
		fg = theme.Muted
	default:
		icon = "⚙"
		if !utf8 {
			icon = "#"
		}
		fg = theme.Muted
	}
	return border, icon, fg
}

// framePrefixWidth is the number of visible columns consumed by the
// frameMessage prefix: border glyph (1) + space + icon-width column + space.
// Icons in roleGlyphs are all single-column, so this is constant regardless
// of role. Kept as a named constant so renderSystemMessage and any future
// width-aware renderer can reserve the same gutter.
const framePrefixWidth = 4

// frameMessage prepends a role-colored vertical border to every visual line
// of content and a role-specific icon to the first line. Content is pre-wrapped
// to outerWidth - framePrefixWidth before prefixing, so continuation display
// lines carry the gutter alongside the first line. Passing outerWidth <= 0
// disables wrapping — callers without a known viewport width get the legacy
// split-on-'\n' behavior.
//
// The border and icon pick up their color from the role's theme entry; the
// content itself is passed through untouched so pre-rendered styling (e.g.
// glamour markdown) survives intact. If content is empty the helper returns
// a single framed blank line so the frame is visible even for placeholder
// messages.
func frameMessage(content, role string, outerWidth int) string {
	borderGlyph, iconGlyph, fg := roleGlyphs(role)
	frameStyle := lipgloss.NewStyle().Foreground(fg)

	// Build the two line prefixes once: the first carries the icon, the
	// rest carry blank space of equal visual width so wrapped lines stay
	// aligned under the content column.
	iconWidth := lipgloss.Width(iconGlyph)
	firstPrefix := frameStyle.Render(borderGlyph+" "+iconGlyph) + " "
	contPrefix := frameStyle.Render(borderGlyph) + " " + strings.Repeat(" ", iconWidth) + " "

	if content == "" {
		return firstPrefix
	}

	// Pre-wrap so viewport soft-wrap never splits a line after the prefix
	// has been applied. Word-wrap first (preserves words where possible),
	// then hard-wrap to guarantee no line exceeds the content width even
	// in pathological cases (long URLs, unbroken tokens, ANSI-padded
	// output). A non-positive outerWidth means the caller hasn't sized us
	// yet; skip wrapping and fall back to the raw '\n' split.
	if outerWidth > 0 {
		contentWidth := outerWidth - framePrefixWidth
		if contentWidth < 1 {
			contentWidth = 1
		}
		content = xansi.Wordwrap(content, contentWidth, "")
		content = xansi.Hardwrap(content, contentWidth, true)
	}

	lines := strings.Split(content, "\n")
	var b strings.Builder
	for i, line := range lines {
		if i == 0 {
			b.WriteString(firstPrefix)
		} else {
			b.WriteString("\n")
			b.WriteString(contPrefix)
		}
		b.WriteString(line)
	}
	return b.String()
}

// rebuild recreates the glamour TermRenderer with the current width and
// theme-derived style. Callers must either hold r.mu or guarantee exclusive
// access (e.g. during construction in NewRenderer).
func (r *Renderer) rebuild() {
	// Glamour wraps markdown to the space available under the frame gutter,
	// matching frameMessage's pre-wrap budget so the two layers don't argue.
	wrapWidth := r.width - framePrefixWidth
	if wrapWidth < 20 {
		wrapWidth = 20
	}

	tr, err := glamour.NewTermRenderer(
		glamour.WithStyles(MarkdownStyle()),
		glamour.WithWordWrap(wrapWidth),
	)
	if err != nil {
		// Fallback: auto style should always succeed; if it doesn't,
		// RenderMarkdown will return plain text via the nil check.
		tr, _ = glamour.NewTermRenderer(
			glamour.WithAutoStyle(),
			glamour.WithWordWrap(wrapWidth),
		)
	}
	r.renderer = tr
}

// MarkdownStyle builds a glamour ansi.StyleConfig for coordinator messages.
// Body text (document, headings, emphasis, strong, inline code, link labels)
// uses the theme's Primary color so glamour-rendered coordinator output sits
// under the same Primary-colored frame that CoordinatorStyle applies to
// plain-text coordinator lines. Links themselves fall back to Accent so they
// remain visually distinct from the surrounding body text.
//
// Exported so other packages (e.g. pipeline) can reuse the same styling.
func MarkdownStyle() ansi.StyleConfig {
	theme := style.CurrentTheme()
	primary := style.ColorToHex(theme.Primary)
	accent := style.ColorToHex(theme.Accent)
	muted := style.ColorToHex(theme.Muted)

	boolTrue := true
	margin := uint(0)
	indent1 := uint(1)

	boolUnderline := true

	return ansi.StyleConfig{
		Document: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				BlockSuffix: "\n",
				Color:       &primary,
			},
			Margin: &margin,
		},
		BlockQuote: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				Color: &muted,
			},
			Indent:      &indent1,
			IndentToken: stringPtr("│ "),
		},
		List: ansi.StyleList{
			LevelIndent: 2,
		},
		Heading: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				BlockSuffix: "\n",
				Color:       &primary,
				Bold:        &boolTrue,
			},
		},
		H1: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				Color:     &primary,
				Bold:      &boolTrue,
				Underline: &boolUnderline,
				Upper:     &boolTrue,
			},
		},
		H2: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				Color: &primary,
				Bold:  &boolTrue,
			},
		},
		H3: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				Color:  &primary,
				Italic: &boolTrue,
			},
		},
		Text: ansi.StylePrimitive{
			Color: &primary,
		},
		Emph: ansi.StylePrimitive{
			Italic: &boolTrue,
			Color:  &primary,
		},
		Strong: ansi.StylePrimitive{
			Bold:  &boolTrue,
			Color: &primary,
		},
		Strikethrough: ansi.StylePrimitive{
			CrossedOut: &boolTrue,
		},
		HorizontalRule: ansi.StylePrimitive{
			Color:  &muted,
			Format: "\n────────\n",
		},
		Item: ansi.StylePrimitive{
			BlockPrefix: "• ",
		},
		Enumeration: ansi.StylePrimitive{
			BlockPrefix: ". ",
		},
		Task: ansi.StyleTask{
			StylePrimitive: ansi.StylePrimitive{},
			Ticked:         "[✓] ",
			Unticked:       "[ ] ",
		},
		Link: ansi.StylePrimitive{
			Color:     &accent,
			Underline: &boolTrue,
		},
		LinkText: ansi.StylePrimitive{
			Color: &primary,
		},
		Code: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				Color: &primary,
			},
		},
		CodeBlock: ansi.StyleCodeBlock{
			StyleBlock: ansi.StyleBlock{
				Margin: &margin,
			},
			Theme: chromaTheme(),
		},
	}
}

func stringPtr(s string) *string { return &s }

// chromaTheme returns the chroma syntax highlighting theme appropriate for
// the detected terminal background.
func chromaTheme() string {
	if style.IsDark() {
		return "dracula"
	}
	return "github"
}

// detectCodeLanguage uses chroma's lexer analysis to add language hints to
// untagged fenced code blocks. It extracts the code body from each untagged
// block, runs chroma.Analyse on it, and inserts the detected language tag.
// Blocks that already have a language tag or that chroma cannot confidently
// identify are left unchanged.
func detectCodeLanguage(content string) string {
	// Normalize CRLF to LF so fence detection works on all inputs.
	content = strings.ReplaceAll(content, "\r\n", "\n")
	content = strings.ReplaceAll(content, "\r", "\n")
	lines := strings.Split(content, "\n")
	var result []string
	var blockLines []string
	inBlock := false
	fenceStart := -1

	for i, line := range lines {
		trimmed := strings.TrimRight(line, " \t")

		if !inBlock {
			if strings.HasPrefix(trimmed, "```") {
				tag := strings.TrimPrefix(trimmed, "```")
				tag = strings.TrimSpace(tag)
				if tag != "" {
					// Already tagged — pass through until closing fence.
					inBlock = true
					fenceStart = -1 // signal: already tagged, no rewrite needed
					result = append(result, line)
				} else {
					// Untagged opening fence — start collecting body.
					inBlock = true
					fenceStart = i
					blockLines = nil
					result = append(result, line) // placeholder, may be rewritten
				}
			} else {
				result = append(result, line)
			}
		} else {
			if trimmed == "```" {
				// Closing fence.
				if fenceStart >= 0 && len(blockLines) > 0 {
					// Analyse the block body with chroma.
					body := strings.Join(blockLines, "\n")
					if lang := analyseLanguage(body); lang != "" {
						result[fenceStart] = "```" + lang
					}
				}
				result = append(result, line)
				inBlock = false
				fenceStart = -1
				blockLines = nil
			} else {
				if fenceStart >= 0 {
					blockLines = append(blockLines, line)
				}
				result = append(result, line)
			}
		}
	}

	return strings.Join(result, "\n")
}

// analyseLanguage runs chroma's lexer analysis on code content and returns
// the lowercase language name if a lexer matches, or "" if no confident
// match is found.
func analyseLanguage(code string) string {
	lexer := lexers.Analyse(code)
	if lexer == nil {
		return ""
	}
	config := lexer.Config()
	if config == nil {
		return ""
	}
	return strings.ToLower(config.Name)
}
