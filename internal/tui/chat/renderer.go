// Package chat — renderer.go provides markdown rendering for coordinator messages.
package chat

import (
	"strings"
	"sync"

	"github.com/alecthomas/chroma/v2/lexers"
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

// RenderSystemMessage frames a system message with a dot prefix and
// horizontal rule, using the SystemStyle from the theme.
func RenderSystemMessage(content string) string {
	styled := style.SystemStyle.Render("● " + content)
	rule := style.SystemStyle.Render("─────")
	return rule + "\n" + styled + "\n" + rule
}

// rebuild recreates the glamour TermRenderer with the current width and
// theme-derived style. Callers must either hold r.mu or guarantee exclusive
// access (e.g. during construction in NewRenderer).
func (r *Renderer) rebuild() {
	wrapWidth := r.width - 4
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

// MarkdownStyle builds a glamour ansi.StyleConfig that uses the theme's
// Accent color for primary text elements, consistent with CoordinatorStyle.
// Exported so other packages (e.g. pipeline) can reuse the same styling.
func MarkdownStyle() ansi.StyleConfig {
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
