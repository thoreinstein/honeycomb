// Package headerbar provides a persistent, single-row header that sits at the
// top of the Honeycomb TUI. It anchors three pieces of orientation metadata so
// the operator never has to leave the current view to answer "what am I
// looking at?":
//
//   - Left: the branding label ("honeycomb") so the window always self-
//     identifies even when chat scrollback has pushed the welcome message
//     out of view.
//   - Center: the current operational mode (e.g. "Chat", "Pipeline: <id>",
//     "Logs") derived by the root model from focus/overlay state.
//   - Right: the session identity — repository name and active git branch —
//     so the operator can distinguish worktrees at a glance.
//
// The bar is a pure view model: callers push new state via the Set* helpers
// and re-render. No background work happens here — git and repo detection
// live upstream in the entry point so the header can be unit-tested against
// fixed states.
package headerbar

import (
	"strings"

	"github.com/charmbracelet/x/ansi"

	"github.com/theappiary/honeycomb/internal/tui/style"
)

// brandLabel is the fixed branding text rendered on the left. Kept as a
// package-level constant so the "always keep branding" truncation logic has a
// single source of truth — if the label ever changes, every width test and
// composeRow branch picks up the new length automatically.
const brandLabel = "honeycomb"

// Model holds the rendered state of the header bar. Fields are updated by the
// root TUI before each View call via the Set* helpers.
type Model struct {
	width int

	// Center section.
	mode string

	// Right section.
	repo   string
	branch string

	// narrow forces the centre "Mode" section to drop even when the row
	// would otherwise have room for it. The standard composeRow already
	// drops the centre on widths it can't fit; narrow makes that decision
	// width-independent for the LayoutNarrow tier where we want to
	// prioritise branding + session over the mode label.
	narrow bool
}

// New returns an empty header bar. The caller is expected to call SetWidth
// and the various Set* helpers before the first View render.
func New() Model {
	return Model{}
}

// SetWidth updates the bar's target width. View pads or truncates its output
// to exactly this many columns so the bar always occupies a single full row.
func (m Model) SetWidth(w int) Model {
	m.width = w
	return m
}

// SetMode updates the centre-section label. Pass an empty string to clear it
// so the section collapses when the TUI has no distinguishing mode to show
// (e.g. during the initial "loading..." frame).
func (m Model) SetMode(mode string) Model {
	m.mode = mode
	return m
}

// SetSession updates the right-section session info. Both fields are
// optional: an empty repo suppresses the whole section, and an empty branch
// renders just the repo name without a "@ branch" suffix. This keeps the
// header graceful in non-git environments where the branch is unknown.
func (m Model) SetSession(repo, branch string) Model {
	m.repo = repo
	m.branch = branch
	return m
}

// SetNarrow toggles narrow-mode rendering. When true, the centre "Mode"
// section is suppressed unconditionally so the LayoutNarrow tier favours
// branding + session over the operational mode label. The right-side
// session info still drops via the existing width-based fallback when
// the row genuinely can't fit it.
func (m Model) SetNarrow(narrow bool) Model {
	m.narrow = narrow
	return m
}

// View renders the bar as a single row exactly m.width columns wide. Sections
// are laid out left / centre / right; when the terminal is too narrow the
// mode section is dropped first, then the session info, leaving the branding
// visible for as long as possible. All visible text inherits
// style.HeaderBarStyle so the secondary background paints the full row,
// and the branding is overlaid with HeaderBrandingStyle for emphasis.
func (m Model) View() string {
	if m.width <= 0 {
		return ""
	}

	// The branding is rendered with the Primary foreground while the rest of
	// the row stays muted — composeRow applies the branding style to the
	// literal label at render time.
	brand := " " + brandLabel
	// Narrow mode forces the centre section off regardless of width. We
	// drop it before composeRow so the layout solver sees a two-section
	// row rather than first trying (and failing) the three-section path.
	center := m.mode
	if m.narrow {
		center = ""
	}
	right := m.renderSession()

	return composeRow(brand, center, right, m.width)
}

// renderSession returns the right-section content: repo and optional branch
// joined by " @ ". Returns an empty string when no repo is configured so the
// bar collapses that section entirely rather than emitting a dangling "@".
func (m Model) renderSession() string {
	if m.repo == "" {
		return ""
	}
	var b strings.Builder
	b.WriteString(m.repo)
	if m.branch != "" {
		b.WriteString(" @ ")
		b.WriteString(m.branch)
	}
	// Trailing space mirrors the leading space on the branding so both
	// edges of the bar have equal breathing room from the terminal edges.
	b.WriteByte(' ')
	return b.String()
}

// composeRow places left / centre / right within a fixed-width row. Sections
// are sacrificed in priority order when the row can't fit them all: centre
// first, then right. Branding is always kept — it's the last element to be
// truncated, matching the "anchor the window" purpose of the bar. All
// intermediate spacing is rendered with the bar style so the secondary
// background stays continuous across the row, and the branding literal is
// highlighted with HeaderBrandingStyle so it reads as a distinct token.
func composeRow(left, center, right string, width int) string {
	leftW := ansi.StringWidth(left)
	centerW := ansi.StringWidth(center)
	rightW := ansi.StringWidth(right)

	// Degenerate case: the branding alone doesn't fit. Truncate it and emit
	// only whatever survives — further sections would just clip at render
	// time. Keep the surviving branding highlighted so the "branding is
	// always highlighted" invariant still holds even in very narrow widths.
	// The bar still occupies exactly `width` columns so the caller's layout
	// math (recalcSizes subtracts one row) stays consistent.
	if leftW > width {
		truncated := ansi.Truncate(left, width, "")
		return style.HeaderBrandingStyle.Render(truncated)
	}

	// Try full layout: left  center (centered)  right.
	if leftW+centerW+rightW+2 <= width { // +2 reserves at least one space on each side of centre
		// Clamp the centre's starting column so it can never butt up
		// against the branding on the left or the session info on the
		// right. The outer guard guarantees there is room for at least
		// a 1-column gap on each side of centre; this clamp is what
		// actually enforces it on narrow terminals where the naïve
		// midpoint would otherwise fall inside the branding.
		minCenterStart := leftW + 1
		maxCenterStart := width - rightW - 1 - centerW
		centerStart := (width - centerW) / 2
		centerStart = max(centerStart, minCenterStart)
		centerStart = min(centerStart, maxCenterStart)
		pad1 := centerStart - leftW
		pad2 := width - rightW - (centerStart + centerW)
		return renderSections(left, center, right, pad1, pad2)
	}

	// Drop centre: left ............ right.
	if leftW+rightW+1 <= width {
		pad := width - leftW - rightW
		return renderSections(left, "", right, pad, 0)
	}

	// Drop right too: left padded to width.
	pad := max(width-leftW, 0)
	return renderSections(left, "", "", pad, 0)
}

// renderSections assembles the three segments with the two pad widths between
// them. The branding literal inside `left` is re-styled with the highlight
// treatment so it pops against the muted surround; the rest of the row
// inherits HeaderBarStyle so the secondary background stays continuous.
//
// Extracted so each composeRow branch calls one helper instead of
// re-assembling its own Render invocation — consolidating the styling keeps
// the "branding is always highlighted" invariant in a single place.
func renderSections(left, center, right string, pad1, pad2 int) string {
	// Split `left` into the leading pad space (if any) and the label. Only
	// the label picks up the highlight foreground; the leading space stays
	// on the muted surface so the highlight doesn't bleed to the edge.
	leading, label := "", left
	if strings.HasPrefix(left, " ") {
		leading = " "
		label = strings.TrimPrefix(left, " ")
	}

	surround := leading +
		strings.Repeat(" ", pad1) +
		center +
		strings.Repeat(" ", pad2) +
		right

	// Emit the bar background for the surround (leading space + gaps +
	// centre + right) and the branded treatment for the label itself,
	// splicing them back together in the correct order. Both styles share
	// BackgroundSecondary so there's no visible seam where they meet.
	return style.HeaderBarStyle.Render(leading) +
		style.HeaderBrandingStyle.Render(label) +
		style.HeaderBarStyle.Render(surround[len(leading):])
}

// Height reports the number of terminal rows the header bar consumes. This
// is always 1 today, but callers use the helper so the root TUI can treat
// the bar as an opaque layout unit — symmetric with statusbar.Model.Height().
func (m Model) Height() int { return 1 }

// Width returns the currently configured width.
func (m Model) Width() int { return m.width }
