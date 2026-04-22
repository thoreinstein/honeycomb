// Package style provides shared lipgloss styles for the Honeycomb TUI.
// Colors are resolved lazily on first access using LightDark to adapt
// to the terminal's background color.
package style

import (
	"fmt"
	"image/color"
	"os"
	"strings"
	"sync"

	"charm.land/lipgloss/v2"
)

// Theme holds the semantic colors for the TUI.
//
// The role-to-color mapping for chat messages (see the *Style package vars
// below) is: coordinator -> Primary, user -> Accent, system -> Muted. Keep
// these comments in sync with the CoordinatorStyle / UserStyle / SystemStyle
// assignments in resolveTheme — they're the canonical reference for any
// future role swap.
type Theme struct {
	Primary             color.Color // coordinator messages, focused borders, spinners
	Accent              color.Color // user messages, success, approved gates, links
	Warning             color.Color // running stages, waiting gates
	Danger              color.Color // failures, rejected gates
	Muted               color.Color // system messages, separators, pending
	Subtle              color.Color // aborted stages
	Highlight           color.Color // gated stages
	BackgroundSecondary color.Color // secondary surface — focused input background

	// Spinner selects the animation used by loading indicators. Accepted
	// values: "dot" (default), "pulse", "miniDot", "line", "points",
	// "ellipsis". Unknown values fall back to "dot". The chat package
	// resolves the name to the concrete bubbles spinner type.
	Spinner string
}

var (
	currentTheme Theme
	isDark       bool
	themeOnce    sync.Once
)

func resolveTheme() {
	hasDark := lipgloss.HasDarkBackground(os.Stdin, os.Stdout)
	isDark = hasDark
	ld := lipgloss.LightDark(hasDark)

	currentTheme = Theme{
		Primary:   ld(lipgloss.Color("#1A5FB4"), lipgloss.Color("#62A0EA")),
		Accent:    ld(lipgloss.Color("#26A269"), lipgloss.Color("#57E389")),
		Warning:   ld(lipgloss.Color("#C88800"), lipgloss.Color("#F8E45C")),
		Danger:    ld(lipgloss.Color("#C01C28"), lipgloss.Color("#ED333B")),
		Muted:     ld(lipgloss.Color("#77767B"), lipgloss.Color("#9A9996")),
		Subtle:    ld(lipgloss.Color("#9A9996"), lipgloss.Color("#77767B")),
		Highlight: ld(lipgloss.Color("#A347BA"), lipgloss.Color("#C061CB")),
		// Nord-inspired secondary background: snow-storm for light mode,
		// polar-night for dark mode — keeps the focused textarea readable
		// on both without washing out on bright terminals.
		BackgroundSecondary: ld(lipgloss.Color("#ECEFF4"), lipgloss.Color("#2E3440")),
		// Default spinner animation. "dot" renders as braille dots which are
		// legible on modern terminals; the fallback for non-UTF-8 locales is
		// handled at render time in the chat component.
		Spinner: "dot",
	}

	// Spinner foreground picks up the primary theme color so it visually
	// anchors to user-focus cues without stealing attention from messages.
	SpinnerStyle = lipgloss.NewStyle().Foreground(currentTheme.Primary)
	// LoadingTextStyle is the bold Primary treatment applied to status text
	// next to the spinner glyph. Bold separates the active operation from
	// the surrounding system messages without changing the spinner color.
	LoadingTextStyle = lipgloss.NewStyle().Foreground(currentTheme.Primary).Bold(true)

	// Message roles. Colors follow the role-to-color mapping in the chat
	// framing spec: coordinator output is the Primary anchor, user input is
	// the Accent counterpoint, and system chatter stays Muted so it never
	// competes with the conversation for attention.
	UserStyle = lipgloss.NewStyle().Foreground(currentTheme.Accent)
	SystemStyle = lipgloss.NewStyle().Foreground(currentTheme.Muted)
	CoordinatorStyle = lipgloss.NewStyle().Foreground(currentTheme.Primary)

	// Input area.
	SeparatorStyle = lipgloss.NewStyle().Foreground(currentTheme.Muted)

	// Pipeline layout.
	PipelineSeparatorStyle = lipgloss.NewStyle().Foreground(currentTheme.Muted)

	// Pipeline stage states.
	StagePendingStyle = lipgloss.NewStyle().Foreground(currentTheme.Muted)
	StageRunningStyle = lipgloss.NewStyle().Foreground(currentTheme.Warning)
	StageCompletedStyle = lipgloss.NewStyle().Foreground(currentTheme.Accent)
	StageFailedStyle = lipgloss.NewStyle().Foreground(currentTheme.Danger)
	StageAbortedStyle = lipgloss.NewStyle().Foreground(currentTheme.Subtle)
	StageGatedStyle = lipgloss.NewStyle().Foreground(currentTheme.Highlight)
	StageSelectedStyle = lipgloss.NewStyle().Bold(true).Background(currentTheme.Accent).Foreground(lipgloss.Color("#000000"))

	// Gate indicators.
	GateApprovedStyle = lipgloss.NewStyle().Foreground(currentTheme.Accent)
	GateRejectedStyle = lipgloss.NewStyle().Foreground(currentTheme.Danger)
	GateWaitingStyle = lipgloss.NewStyle().Foreground(currentTheme.Warning)
	GateWaitingManualStyle = lipgloss.NewStyle().Foreground(currentTheme.Warning).Bold(true)

	// Log levels.
	LogDebugStyle = lipgloss.NewStyle().Foreground(currentTheme.Muted)
	LogWarnStyle = lipgloss.NewStyle().Foreground(currentTheme.Warning)
	LogErrorStyle = lipgloss.NewStyle().Foreground(currentTheme.Danger)

	// Panel borders. The trio covers the three workspace states an unfocused
	// panel can be in: focused (bright Primary anchor for the active input
	// target), normal (Muted — visible secondary border for unfocused
	// panels), and dim (Subtle — subordinate border used while an overlay is
	// masking the workspace, so the operator's eye is drawn to the overlay
	// and the background reads as inactive chrome). Overlays themselves use
	// OverlayBorderStyle, anchored on Highlight (purple), to brand the modal
	// and distinguish it from the trio applied to the workspace beneath.
	PanelBorderStyle = lipgloss.NewStyle().
		BorderStyle(lipgloss.RoundedBorder()).
		BorderForeground(currentTheme.Muted)
	PanelFocusedBorderStyle = lipgloss.NewStyle().
		BorderStyle(lipgloss.RoundedBorder()).
		BorderForeground(currentTheme.Primary)
	PanelDimBorderStyle = lipgloss.NewStyle().
		BorderStyle(lipgloss.RoundedBorder()).
		BorderForeground(currentTheme.Subtle)
	OverlayBorderStyle = lipgloss.NewStyle().
		BorderStyle(lipgloss.RoundedBorder()).
		BorderForeground(currentTheme.Highlight)

	// Status bar. The secondary background paints the whole row so the bar
	// visually separates from the workspace without a border; the muted
	// foreground keeps hint text readable on both light and dark themes.
	StatusBarStyle = lipgloss.NewStyle().
		Background(currentTheme.BackgroundSecondary).
		Foreground(currentTheme.Muted)

	// Header bar. Mirrors the status bar surface (secondary background +
	// muted foreground) so both pinned rows read as the same chrome; any
	// emphasised segment (branding) opts into HeaderBrandingStyle, which
	// keeps the same background and swaps the foreground to Primary.
	HeaderBarStyle = lipgloss.NewStyle().
		Background(currentTheme.BackgroundSecondary).
		Foreground(currentTheme.Muted)
	HeaderBrandingStyle = lipgloss.NewStyle().
		Background(currentTheme.BackgroundSecondary).
		Foreground(currentTheme.Primary).
		Bold(true)

	// Toast notifications. Each severity reuses the semantic palette so
	// toasts read at a glance: info stays anchored on the primary color,
	// warnings pick up the Warning hue, errors/critical pick up Danger.
	// Rounded borders mirror the panel treatment so toasts feel part of
	// the same visual family, and horizontal padding keeps the glyph,
	// severity tag, and message legible without hugging the border.
	ToastStyle = lipgloss.NewStyle().
		BorderStyle(lipgloss.RoundedBorder()).
		BorderForeground(currentTheme.Primary).
		Foreground(currentTheme.Primary).
		Padding(0, 1)
	ToastWarningStyle = lipgloss.NewStyle().
		BorderStyle(lipgloss.RoundedBorder()).
		BorderForeground(currentTheme.Warning).
		Foreground(currentTheme.Warning).
		Padding(0, 1)
	ToastErrorStyle = lipgloss.NewStyle().
		BorderStyle(lipgloss.RoundedBorder()).
		BorderForeground(currentTheme.Danger).
		Foreground(currentTheme.Danger).
		Padding(0, 1)
	ToastCriticalStyle = lipgloss.NewStyle().
		BorderStyle(lipgloss.RoundedBorder()).
		BorderForeground(currentTheme.Danger).
		Foreground(currentTheme.Danger).
		Bold(true).
		Padding(0, 1)
	// Health dot glyphs inherit the bar background so they sit flush on the
	// secondary surface and only their foreground signals service state.
	HealthDotHealthyStyle = lipgloss.NewStyle().
		Background(currentTheme.BackgroundSecondary).
		Foreground(currentTheme.Accent)
	HealthDotUnhealthyStyle = lipgloss.NewStyle().
		Background(currentTheme.BackgroundSecondary).
		Foreground(currentTheme.Danger)
}

// Init triggers lazy theme resolution. Must be called before rendering
// the TUI. Safe to call multiple times — only the first call has effect.
func Init() { themeOnce.Do(resolveTheme) }

// CurrentTheme returns the resolved theme for direct color access.
func CurrentTheme() Theme {
	themeOnce.Do(resolveTheme)
	return currentTheme
}

// IsDark reports whether the terminal was detected as having a dark background.
// Must be called after Init or CurrentTheme.
func IsDark() bool {
	themeOnce.Do(resolveTheme)
	return isDark
}

// ColorToHex converts an image/color.Color to a hex string (e.g. "#57E389")
// suitable for use in glamour's ansi.StylePrimitive.Color fields.
func ColorToHex(c color.Color) string {
	r, g, b, _ := c.RGBA()
	return fmt.Sprintf("#%02X%02X%02X", r>>8, g>>8, b>>8)
}

// SupportsUTF8 reports whether the current terminal locale advertises UTF-8.
// It inspects LC_ALL, LC_CTYPE, and LANG in that order. When none are set we
// conservatively assume UTF-8, matching modern terminal defaults; callers that
// need a fallback glyph should gate on this helper.
func SupportsUTF8() bool {
	for _, key := range []string{"LC_ALL", "LC_CTYPE", "LANG"} {
		v := os.Getenv(key)
		if v == "" {
			continue
		}
		up := strings.ToUpper(v)
		return strings.Contains(up, "UTF-8") || strings.Contains(up, "UTF8")
	}
	return true
}

var (
	// Message roles.
	UserStyle        lipgloss.Style
	SystemStyle      lipgloss.Style
	CoordinatorStyle lipgloss.Style

	// Input area.
	SeparatorStyle lipgloss.Style

	// Pipeline stage states.
	StagePendingStyle   lipgloss.Style
	StageRunningStyle   lipgloss.Style
	StageCompletedStyle lipgloss.Style
	StageFailedStyle    lipgloss.Style
	StageAbortedStyle   lipgloss.Style
	StageGatedStyle     lipgloss.Style
	StageSelectedStyle  lipgloss.Style

	// Gate indicators.
	GateApprovedStyle      lipgloss.Style
	GateRejectedStyle      lipgloss.Style
	GateWaitingStyle       lipgloss.Style
	GateWaitingManualStyle lipgloss.Style

	// Log levels.
	LogDebugStyle lipgloss.Style
	LogWarnStyle  lipgloss.Style
	LogErrorStyle lipgloss.Style

	// Pipeline layout.
	PipelineSeparatorStyle lipgloss.Style

	// Panel borders — the trio (focused / normal / dim) plus the dedicated
	// overlay treatment. See the assignments in resolveTheme for the role
	// each style plays in the focus + overlay state machine.
	PanelBorderStyle        lipgloss.Style
	PanelFocusedBorderStyle lipgloss.Style
	PanelDimBorderStyle     lipgloss.Style
	OverlayBorderStyle      lipgloss.Style

	// Status bar.
	StatusBarStyle          lipgloss.Style
	HealthDotHealthyStyle   lipgloss.Style
	HealthDotUnhealthyStyle lipgloss.Style

	// Header bar.
	HeaderBarStyle      lipgloss.Style
	HeaderBrandingStyle lipgloss.Style

	// Toast notifications — severity-keyed borders/foregrounds. See the
	// assignments in resolveTheme for the role-to-color mapping; these
	// vars are declared here so callers can reference the styles without
	// reaching into the unexported theme.
	ToastStyle         lipgloss.Style
	ToastWarningStyle  lipgloss.Style
	ToastErrorStyle    lipgloss.Style
	ToastCriticalStyle lipgloss.Style

	// Spinner.
	SpinnerStyle     lipgloss.Style
	LoadingTextStyle lipgloss.Style
)
