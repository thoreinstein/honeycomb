// Package chat — renderer.go provides markdown rendering for coordinator messages.
package chat

import (
	"regexp"
	"strings"
	"sync"

	"github.com/charmbracelet/glamour"
	"github.com/charmbracelet/glamour/ansi"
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

	out, err := r.renderer.Render(content)
	if err != nil {
		return content
	}
	// glamour adds leading/trailing newlines; trim for inline display.
	return strings.Trim(out, "\n")
}

// RenderSystemMessage frames a system message with a dot prefix and
// horizontal rule, using the SystemStyle from the theme.
func RenderSystemMessage(content string) string {
	styled := style.SystemStyle.Render("● " + content)
	rule := style.SystemStyle.Render("─────")
	return rule + "\n" + styled + "\n" + rule
}

// rebuild recreates the glamour TermRenderer with the current width and
// theme-derived style. Must be called with r.mu held.
func (r *Renderer) rebuild() {
	wrapWidth := r.width - 4
	if wrapWidth < 20 {
		wrapWidth = 20
	}

	tr, err := glamour.NewTermRenderer(
		glamour.WithStyles(markdownStyle()),
		glamour.WithWordWrap(wrapWidth),
	)
	if err != nil {
		// Fallback: create a minimal renderer with auto style.
		tr, _ = glamour.NewTermRenderer(
			glamour.WithAutoStyle(),
			glamour.WithWordWrap(wrapWidth),
		)
	}
	r.renderer = tr
}

// markdownStyle builds a glamour ansi.StyleConfig that uses the theme's
// Accent color for primary text elements, consistent with CoordinatorStyle.
func markdownStyle() ansi.StyleConfig {
	theme := style.CurrentTheme()
	accent := style.ColorToHex(theme.Accent)
	muted := style.ColorToHex(theme.Muted)
	primary := style.ColorToHex(theme.Primary)

	boolTrue := true
	margin := uint(0)
	indent1 := uint(1)

	boolUnderline := true

	return ansi.StyleConfig{
		Document: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				BlockSuffix: "\n",
				Color:       &accent,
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
				Color:       &accent,
				Bold:        &boolTrue,
			},
		},
		H1: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				Color:     &accent,
				Bold:      &boolTrue,
				Underline: &boolUnderline,
				Upper:     &boolTrue,
			},
		},
		H2: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				Color: &accent,
				Bold:  &boolTrue,
			},
		},
		H3: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				Color:  &accent,
				Italic: &boolTrue,
			},
		},
		Text: ansi.StylePrimitive{
			Color: &accent,
		},
		Emph: ansi.StylePrimitive{
			Italic: &boolTrue,
			Color:  &accent,
		},
		Strong: ansi.StylePrimitive{
			Bold:  &boolTrue,
			Color: &accent,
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
			Color:     &primary,
			Underline: &boolTrue,
		},
		LinkText: ansi.StylePrimitive{
			Color: &accent,
		},
		Code: ansi.StyleBlock{
			StylePrimitive: ansi.StylePrimitive{
				Color: &accent,
			},
		},
		CodeBlock: ansi.StyleCodeBlock{
			StyleBlock: ansi.StyleBlock{
				Margin: &margin,
			},
			Theme: "dracula",
		},
	}
}

func stringPtr(s string) *string { return &s }

// fenceLine matches any line that is exactly ``` with optional trailing whitespace,
// or ``` followed by a language tag.
var fenceLine = regexp.MustCompile("(?m)^```([a-zA-Z]*)\\s*$")

// detectCodeLanguage adds a "go" language hint to untagged code fences.
// It walks fence lines in order, tracking open/close state. Only an opening
// fence that has no language tag gets the hint. Already-tagged fences and
// closing fences are left unchanged.
func detectCodeLanguage(content string) string {
	inBlock := false
	return fenceLine.ReplaceAllStringFunc(content, func(match string) string {
		if inBlock {
			// This is a closing fence — leave as-is.
			inBlock = false
			return match
		}
		// This is an opening fence.
		inBlock = true
		sub := fenceLine.FindStringSubmatch(match)
		if len(sub) > 1 && sub[1] != "" {
			// Already has a language tag — leave as-is.
			return match
		}
		return "```go"
	})
}
