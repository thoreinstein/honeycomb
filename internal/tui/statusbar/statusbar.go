// Package statusbar provides a persistent, single-row status bar that sits at
// the bottom of the Honeycomb TUI. It surfaces three pieces of context so the
// user can read pipeline and substrate health without opening an overlay:
//
//   - Left: a short list of keybinding hints derived from the caller's current
//     focus/overlay state.
//   - Center: pipeline metadata — typically the active ticket ID plus the
//     current stage progress (e.g. "ticket-42  Refine (1/5)").
//   - Right: the coordinator model name and one coloured dot per substrate
//     service, green for healthy and red for unhealthy.
//
// The bar is a pure view model: callers push new state (hints, pipeline info,
// service statuses) via the Set* methods and re-render. There is no
// background work here — health fetches belong upstream in the root TUI so
// the status bar can be unit-tested against fixed states.
package statusbar

import (
	"strconv"
	"strings"

	"github.com/charmbracelet/x/ansi"

	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// Model holds the rendered state of the status bar. Fields are updated by the
// root TUI before each View call via the Set* helpers.
type Model struct {
	width int

	// Left section.
	hints []string

	// Center section.
	ticketID    string
	stageLabel  string // current stage name, empty when idle
	stageIndex  int    // 1-based index of the current stage
	totalStages int

	// PR pseudo-stage state. When prSubstate is non-empty the centre
	// section switches into "<ticket>  pr/<substate> [#N]" mode instead
	// of the standard "<ticket>  Refine (1/5)" stage progress. This
	// keeps post-pipeline activity (PR open, triage, apply, merge)
	// visible in the persistent status row even after every configured
	// stage has completed. The status bar trusts the caller — the root
	// TUI — to clear the field when the PR phase ends if it wants to
	// fall back to a plain ticket id.
	prSubstate string
	prNumber   int

	// Right section.
	coordinatorModel string
	services         []substrate.ServiceStatus

	// narrow toggles abbreviated rendering for the LayoutNarrow tier.
	// When true the centre section drops the ticket id (keeping just the
	// stage progress) and the coordinator model is omitted from the right
	// section so the row stays legible without truncation. Hints are
	// abbreviated upstream by the root TUI so the bar itself stays a pure
	// renderer of whatever hint strings it receives.
	narrow bool
}

// New returns an empty status bar. The caller is expected to call SetWidth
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

// SetHints replaces the key-binding hint list. Hints are rendered in order,
// joined by two spaces. An empty slice renders an empty left section.
func (m Model) SetHints(hints []string) Model {
	m.hints = hints
	return m
}

// SetPipeline updates the centre section. Pass an empty ticketID and
// totalStages <= 0 to clear the section. stageLabel and stageIndex are
// optional — when stageLabel is empty the progress counter is omitted.
func (m Model) SetPipeline(ticketID, stageLabel string, stageIndex, totalStages int) Model {
	m.ticketID = ticketID
	m.stageLabel = stageLabel
	m.stageIndex = stageIndex
	m.totalStages = totalStages
	return m
}

// SetPR updates the PR pseudo-stage state. A non-empty substate
// switches the centre section into "<ticket>  pr/<substate> [#N]" mode
// (replacing the stage progress counter). Passing the empty string
// clears the override and the centre falls back to the standard stage
// progress render. number is rendered as "#N" only when greater than
// zero — the post-push, pre-open window has no PR number to show yet
// so the bar reads as "<ticket>  pr/pushed".
func (m Model) SetPR(substate string, number int) Model {
	m.prSubstate = substate
	m.prNumber = number
	return m
}

// SetCoordinatorModel updates the model name rendered on the right. An empty
// string suppresses the label entirely so the bar doesn't show a dangling
// separator when chat is disabled.
func (m Model) SetCoordinatorModel(name string) Model {
	m.coordinatorModel = name
	return m
}

// SetServices updates the health dot list. Dots render in the order provided,
// matching substrate.Manager.Status() which yields dolt, nntp.
func (m Model) SetServices(s []substrate.ServiceStatus) Model {
	m.services = s
	return m
}

// SetNarrow toggles narrow-mode rendering. When true the centre section
// drops the ticket id (keeping just the stage progress) and the right
// section drops the coordinator model name so the row stays legible
// without forcing composeRow into its drop-centre fallback. Hints are
// abbreviated upstream by the caller.
func (m Model) SetNarrow(narrow bool) Model {
	m.narrow = narrow
	return m
}

// View renders the bar as a single row exactly m.width columns wide. Sections
// are laid out left / centre / right; when the terminal is too narrow the
// centre section is dropped first, then the right, leaving hints and health
// visible for as long as possible. All visible text inherits
// style.StatusBarStyle so the secondary background paints the full row.
func (m Model) View() string {
	if m.width <= 0 {
		return ""
	}

	left := m.renderHints()
	center := m.renderPipeline()
	right := m.renderRight()

	return composeRow(left, center, right, m.width)
}

// renderHints returns the left-section content with a single leading space so
// text doesn't butt against the terminal edge. Returns empty (including no
// padding) when there are no hints to show.
func (m Model) renderHints() string {
	if len(m.hints) == 0 {
		return ""
	}
	return " " + strings.Join(m.hints, "  ")
}

// renderPipeline returns the centre-section content. Shape depends on which
// fields are populated: "ticket-42  Refine (1/5)" when running, just the
// ticket id when no stage is active, and empty when nothing is running.
// When prSubstate is set, the stage progress is replaced with
// "pr/<substate> [#N]" — that's the post-pipeline phase the pseudo-row
// in the Pipeline panel is tracking, and the operator wants the same
// signal in the persistent status row.
//
// Narrow mode drops the ticket id so a long id can't push the centre
// section past the row width — the stage progress is the more time-
// sensitive piece in narrow layouts, where the operator typically opens
// /history if they need to recover the ticket id.
func (m Model) renderPipeline() string {
	if m.ticketID == "" && m.totalStages == 0 && m.prSubstate == "" {
		return ""
	}
	var b strings.Builder
	if m.ticketID != "" && !m.narrow {
		b.WriteString(m.ticketID)
	}
	// PR pseudo-stage takes precedence over stage progress: once the
	// pipeline has finished and the PR phase is active, the stage
	// progress would just read "(N/N)" forever, which is uninformative.
	// Showing the substate (and PR number when known) is the more
	// time-sensitive signal.
	switch {
	case m.prSubstate != "":
		if b.Len() > 0 {
			b.WriteString("  ")
		}
		b.WriteString("pr/")
		b.WriteString(m.prSubstate)
		if m.prNumber > 0 {
			b.WriteString(" #")
			b.WriteString(strconv.Itoa(m.prNumber))
		}
	case m.stageLabel != "" && m.totalStages > 0:
		if b.Len() > 0 {
			b.WriteString("  ")
		}
		// Clamp the index into [1, totalStages] so a stale update doesn't
		// render nonsense like "(0/5)" or "(9/5)".
		idx := m.stageIndex
		if idx < 1 {
			idx = 1
		}
		if idx > m.totalStages {
			idx = m.totalStages
		}
		b.WriteString(m.stageLabel)
		b.WriteString(" (")
		b.WriteString(strconv.Itoa(idx))
		b.WriteByte('/')
		b.WriteString(strconv.Itoa(m.totalStages))
		b.WriteByte(')')
	}
	return b.String()
}

// renderRight returns the right-section content: coordinator model followed
// by health dots. Each dot is styled individually (green/red) but shares the
// bar background so the row reads as a single surface.
//
// Narrow mode drops the coordinator model name to keep the row short —
// the substrate health dots stay because they're the most time-sensitive
// piece on the right (a degraded dot is the operator's signal to act).
func (m Model) renderRight() string {
	var parts []string
	if m.coordinatorModel != "" && !m.narrow {
		parts = append(parts, m.coordinatorModel)
	}
	if dots := m.renderHealthDots(); dots != "" {
		parts = append(parts, dots)
	}
	if len(parts) == 0 {
		return ""
	}
	// Trailing space mirrors the leading space on the left section so both
	// edges of the bar have equal breathing room from the terminal edges.
	return strings.Join(parts, "  ") + " "
}

// renderHealthDots renders one coloured dot per service. The ASCII fallback
// ("o" / "x") keeps the glyphs readable in locales where the terminal can't
// render the bullet/cross characters.
func (m Model) renderHealthDots() string {
	if len(m.services) == 0 {
		return ""
	}
	healthyGlyph, unhealthyGlyph := "●", "●"
	if !style.SupportsUTF8() {
		healthyGlyph, unhealthyGlyph = "o", "x"
	}
	parts := make([]string, 0, len(m.services)*2)
	for i, svc := range m.services {
		if i > 0 {
			// Separator must share the bar background so there is no visible
			// gap between colour states.
			parts = append(parts, style.StatusBarStyle.Render(" "))
		}
		if svc.Healthy {
			parts = append(parts, style.HealthDotHealthyStyle.Render(healthyGlyph))
		} else {
			parts = append(parts, style.HealthDotUnhealthyStyle.Render(unhealthyGlyph))
		}
	}
	return strings.Join(parts, "")
}

// composeRow places left / centre / right within a fixed-width row. Sections
// are sacrificed in priority order when the row can't fit them all: centre
// first, then right. All intermediate spacing is rendered with the bar style
// so the secondary background stays continuous across the row.
func composeRow(left, center, right string, width int) string {
	leftW := ansi.StringWidth(left)
	centerW := ansi.StringWidth(center)
	rightW := ansi.StringWidth(right)

	// Left always renders — it carries the keybinding hints which are the
	// most context-sensitive piece and the one the user most often needs.
	if leftW > width {
		left = ansi.Truncate(left, width, "")
		return style.StatusBarStyle.Render(left)
	}

	// Try full layout: left  center (centered)  right.
	if leftW+centerW+rightW+2 <= width { // +2 reserves at least one space on each side of centre
		// Compute the number of spaces between left/centre and centre/right
		// so the centre section sits on the row's midpoint.
		centerStart := (width - centerW) / 2
		if centerStart < leftW {
			centerStart = leftW
		}
		rightStart := width - rightW
		if rightStart < centerStart+centerW {
			rightStart = centerStart + centerW
		}
		pad1 := centerStart - leftW
		pad2 := rightStart - (centerStart + centerW)
		return style.StatusBarStyle.Render(
			left + strings.Repeat(" ", pad1) + center + strings.Repeat(" ", pad2) + right,
		)
	}

	// Drop centre: left ............ right.
	if leftW+rightW+1 <= width {
		pad := width - leftW - rightW
		return style.StatusBarStyle.Render(left + strings.Repeat(" ", pad) + right)
	}

	// Drop right too: left padded to width.
	pad := width - leftW
	if pad < 0 {
		pad = 0
	}
	return style.StatusBarStyle.Render(left + strings.Repeat(" ", pad))
}

// Height reports the number of terminal rows the status bar consumes. This
// is always 1 today, but callers use the helper so the root TUI can treat
// the bar as an opaque layout unit.
func (m Model) Height() int { return 1 }

// Width returns the currently configured width.
func (m Model) Width() int { return m.width }
