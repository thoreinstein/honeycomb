// Package toast provides a transient notification overlay for the Honeycomb
// TUI. Toasts surface pipeline lifecycle events and non-blocking errors as
// time-limited overlays in the bottom-right of the workspace, keeping the
// chat history clean.
//
// The model is driven by a 1-second tick: each TickMsg prunes expired toasts
// and emits the next tick. Critical toasts opt out of auto-dismissal so
// operators must acknowledge them via a future dismiss affordance (not yet
// wired — the zero-expiry field is how the model identifies them).
package toast

import (
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"

	"github.com/theappiary/honeycomb/internal/tui/style"
)

// Severity classifies a toast for styling and TTL selection. The four levels
// map onto the existing style palette: Info uses the primary color, Warning
// uses the warning hue, Error/Critical share the danger hue (Critical is
// bolded and persistent).
type Severity int

const (
	SeverityInfo Severity = iota
	SeverityWarning
	SeverityError
	SeverityCritical
)

// Default TTLs by severity. Info/Warning dismiss quickly so stage transitions
// don't clutter the screen; Error lingers longer because operators may need
// to read it after context-switching; Critical is persistent (zero duration
// signals "do not auto-dismiss" — see Add).
const (
	ttlInfo     = 10 * time.Second
	ttlWarning  = 10 * time.Second
	ttlError    = 30 * time.Second
	ttlCritical = 0 // 0 = persistent
)

// tickInterval drives expiration checks. One second is coarse enough that the
// ticker stays near-invisible in profiles but fine enough that a 10s TTL is
// honored within a second of its expiry — well below the visual perception
// threshold for a "stale" notification.
const tickInterval = time.Second

// maxVisible caps the number of toasts rendered at once. Older toasts that
// exceed the cap are dropped from the visible stack (the internal slice is
// also trimmed so memory doesn't accumulate). Five is roughly the point at
// which the stack starts occluding the pipeline/chat panels on a typical
// 40-row terminal.
const maxVisible = 5

// Toast is a single notification. Message is the short human-readable line
// shown to the user; Severity controls color and TTL; ExpiresAt is the wall
// clock time at which the toast should be pruned (zero means persistent —
// used for Critical severity, which requires manual dismissal).
type Toast struct {
	Message   string
	Severity  Severity
	CreatedAt time.Time
	ExpiresAt time.Time
}

// Model holds the active toast stack. It is a value-type bubbletea sub-model
// following the same convention as the other internal/tui sub-models; the
// root tui.Model owns a Model and forwards ticks/adds through it.
type Model struct {
	toasts []Toast
	// now returns the current time. Overridable so tests can advance a
	// virtual clock rather than sleeping — the Update path consults this
	// instead of time.Now directly.
	now func() time.Time
}

// New constructs an empty Model using time.Now as the clock.
func New() Model {
	return Model{now: time.Now}
}

// NewWithClock constructs a Model with a custom clock function. Tests use
// this to drive expiration deterministically.
func NewWithClock(now func() time.Time) Model {
	return Model{now: now}
}

// Count returns the number of live toasts in the stack.
func (m Model) Count() int { return len(m.toasts) }

// Toasts returns a defensive copy of the current stack. Useful for tests.
func (m Model) Toasts() []Toast {
	out := make([]Toast, len(m.toasts))
	copy(out, m.toasts)
	return out
}

// Add appends a new toast with a severity-appropriate TTL and trims the
// stack to maxVisible entries. The oldest entries are dropped when the cap
// is exceeded so the newest notifications always remain visible.
func (m Model) Add(message string, severity Severity) Model {
	return m.AddWithTTL(message, severity, ttlForSeverity(severity))
}

// AddWithTTL is the explicit-TTL variant of Add. Callers whose toast lifetime
// is bound to an external window (e.g. a Ctrl+C exit timer) use it to align
// dismissal with that window instead of the severity default. A non-positive
// ttl is treated as persistent — same convention as Critical — so the caller
// can pass a zero/negative value to opt out of auto-dismissal without
// switching severities.
func (m Model) AddWithTTL(message string, severity Severity, ttl time.Duration) Model {
	if m.now == nil {
		m.now = time.Now
	}
	created := m.now()
	var expires time.Time
	if ttl > 0 {
		expires = created.Add(ttl)
	}
	m.toasts = append(m.toasts, Toast{
		Message:   message,
		Severity:  severity,
		CreatedAt: created,
		ExpiresAt: expires,
	})
	if len(m.toasts) > maxVisible {
		// Drop from the head: newer toasts are more relevant and we want
		// the buffer to stay bounded rather than growing unbounded.
		drop := len(m.toasts) - maxVisible
		m.toasts = append(m.toasts[:0], m.toasts[drop:]...)
	}
	return m
}

// ttlForSeverity returns the auto-dismiss duration for a given severity.
// Returns 0 for Critical so the caller can record a zero ExpiresAt, which
// the expiration pass interprets as "never auto-dismiss."
func ttlForSeverity(s Severity) time.Duration {
	switch s {
	case SeverityInfo:
		return ttlInfo
	case SeverityWarning:
		return ttlWarning
	case SeverityError:
		return ttlError
	case SeverityCritical:
		return ttlCritical
	default:
		return ttlInfo
	}
}

// TickMsg is the heartbeat that prunes expired toasts. The root tui.Model
// schedules the first tick in Init and re-arms on every TickMsg so the loop
// runs for the lifetime of the TUI.
type TickMsg struct {
	Time time.Time
}

// TickCmd returns a tea.Cmd that fires a TickMsg after tickInterval. Exposed
// so the root model can schedule the initial tick without importing the
// internal constant.
func TickCmd() tea.Cmd {
	return tea.Tick(tickInterval, func(t time.Time) tea.Msg {
		return TickMsg{Time: t}
	})
}

// Update handles TickMsg by pruning expired toasts using the tick's own
// timestamp as "now" — so the pruning cutoff matches the tick's wall clock
// even if Update processing is briefly delayed. It returns an updated model
// and a command that schedules the next tick. Other messages are ignored —
// the model is otherwise a pure value holder.
func (m Model) Update(msg tea.Msg) (Model, tea.Cmd) {
	switch msg := msg.(type) {
	case TickMsg:
		now := msg.Time
		if now.IsZero() {
			// Defensive: a tick without a timestamp falls back to the
			// model's clock so expiry still advances. tea.Tick always
			// populates Time, so this branch is for synthetic messages
			// (e.g. tests constructing TickMsg{} directly).
			clock := m.now
			if clock == nil {
				clock = time.Now
			}
			now = clock()
		}
		m = m.pruneExpired(now)
		return m, TickCmd()
	}
	return m, nil
}

// pruneExpired drops toasts whose ExpiresAt is at or before the supplied
// cutoff. Toasts with a zero ExpiresAt (persistent) are always kept. Returns
// a new Model so callers use the value-return idiom consistent with the rest
// of the TUI.
func (m Model) pruneExpired(now time.Time) Model {
	if len(m.toasts) == 0 {
		return m
	}
	kept := m.toasts[:0]
	for _, t := range m.toasts {
		if t.ExpiresAt.IsZero() || t.ExpiresAt.After(now) {
			kept = append(kept, t)
		}
	}
	m.toasts = kept
	return m
}

// View renders the toast stack as a vertically-joined block of styled
// lines. Returns an empty string when the stack is empty so callers can
// compose the result without an explicit len check.
func (m Model) View() string {
	if len(m.toasts) == 0 {
		return ""
	}
	lines := make([]string, 0, len(m.toasts))
	for _, t := range m.toasts {
		lines = append(lines, renderToast(t))
	}
	return lipgloss.JoinVertical(lipgloss.Right, lines...)
}

// renderToast styles a single toast with a glyph prefix so severity reads at
// a glance even on monochrome terminals. The glyph choice matches the status
// bar conventions (● for health, here used for severity) without depending
// on emoji fonts that may not be installed on server consoles.
func renderToast(t Toast) string {
	prefix := severityGlyph(t.Severity)
	body := prefix + " " + t.Message
	return styleForSeverity(t.Severity).Render(body)
}

// severityGlyph returns the leading character for a toast. On UTF-8 locales
// we use BMP shapes (●/▲/✖) that render on virtually every terminal font; on
// non-UTF-8 locales we fall back to ASCII ([i]/[!]/[x]) so the stack stays
// legible without depending on glyph support. Symmetric with chat.promptGlyph
// and the chat hint footer's middle-dot fallback.
func severityGlyph(s Severity) string {
	utf8 := style.SupportsUTF8()
	switch s {
	case SeverityInfo:
		if utf8 {
			return "●"
		}
		return "[i]"
	case SeverityWarning:
		if utf8 {
			return "▲"
		}
		return "[!]"
	case SeverityError, SeverityCritical:
		if utf8 {
			return "✖"
		}
		return "[x]"
	default:
		if utf8 {
			return "●"
		}
		return "[i]"
	}
}

// styleForSeverity picks the lipgloss style variant for a severity. Kept as
// a helper so View/renderToast can stay free of style-package imports noise.
func styleForSeverity(s Severity) lipgloss.Style {
	switch s {
	case SeverityInfo:
		return style.ToastStyle
	case SeverityWarning:
		return style.ToastWarningStyle
	case SeverityError:
		return style.ToastErrorStyle
	case SeverityCritical:
		return style.ToastCriticalStyle
	default:
		return style.ToastStyle
	}
}

// PlaceToasts composites a toast overlay onto a background, anchoring to the
// bottom-right of the (width × height) region. Returns the background
// unchanged when fg is empty so callers don't have to gate on Count().
//
// The implementation mirrors tui.placeOverlay's ANSI-aware splicing but
// anchors the overlay at the bottom-right rather than centering it — toasts
// are non-modal cues that should sit flush to the edge so they stay out of
// the way of primary content.
func PlaceToasts(bg, fg string, width, height int) string {
	if fg == "" || height <= 0 || width <= 0 {
		return bg
	}
	bgLines := strings.Split(bg, "\n")
	fgLines := strings.Split(fg, "\n")

	// Pad background to requested height so bottom-anchoring has rows to
	// land on even if the caller supplied a short bg.
	for len(bgLines) < height {
		bgLines = append(bgLines, "")
	}

	// Clip any foreground line that would exceed the available width so a
	// long toast message can't push past the right edge and trigger
	// terminal wrapping, which would corrupt the row count and blow out
	// the layout. Leaves rightMargin columns free on the right. The
	// truncation suffix tracks locale support so the fallback stays
	// legible on non-UTF-8 terminals — symmetric with severityGlyph.
	const rightMargin = 1
	maxLineWidth := width - rightMargin
	if maxLineWidth < 1 {
		maxLineWidth = 1
	}
	truncationSuffix := "..."
	if style.SupportsUTF8() {
		truncationSuffix = "…"
	}
	for i, l := range fgLines {
		if ansi.StringWidth(l) > maxLineWidth {
			fgLines[i] = ansi.Truncate(l, maxLineWidth, truncationSuffix)
		}
	}

	fgHeight := len(fgLines)
	fgWidth := 0
	for _, l := range fgLines {
		if w := ansi.StringWidth(l); w > fgWidth {
			fgWidth = w
		}
	}

	// Anchor bottom-right. The rightMargin inset above keeps toasts off
	// the extreme edge so their border doesn't visually merge with any
	// panel border to the right; the bottom stays flush so the stack
	// doesn't float above the status bar.
	startY := max(height-fgHeight, 0)
	startX := max(width-fgWidth-rightMargin, 0)

	for i, fgLine := range fgLines {
		y := startY + i
		if y >= len(bgLines) {
			break
		}
		bgLine := bgLines[y]
		bgW := ansi.StringWidth(bgLine)

		prefix := ansi.Truncate(bgLine, startX, "")
		if pw := ansi.StringWidth(prefix); pw < startX {
			prefix += strings.Repeat(" ", startX-pw)
		}

		// Compute where the overlay line ends in the background row so we
		// can preserve any bg content to its right.
		lineWidth := ansi.StringWidth(fgLine)
		suffixStart := startX + lineWidth
		suffix := ""
		if bgW > suffixStart {
			suffix = ansi.Cut(bgLine, suffixStart, bgW)
		}

		bgLines[y] = prefix + fgLine + suffix
	}

	return strings.Join(bgLines[:height], "\n")
}
