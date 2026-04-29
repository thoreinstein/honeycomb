package pipeline

import (
	"fmt"
	"strings"
	"time"

	"charm.land/lipgloss/v2"

	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// brailleFrames contains the animation frames for the running-stage spinner.
var brailleFrames = []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}

// stageIcon returns the display icon for a given stage state.
// When the stage is running, spinner provides the Braille animation frame.
func stageIcon(state StageState, spinner string) string {
	switch state {
	case StateRunning:
		if spinner != "" {
			return style.StageRunningStyle.Render(spinner)
		}
		return style.StageRunningStyle.Render("\u25b6")
	case StateCompleted:
		return style.StageCompletedStyle.Render("\u25cf")
	case StateFailed:
		return style.StageFailedStyle.Render("\u2717")
	case StateAborted:
		return style.StageAbortedStyle.Render("\u2298") // circled slash or similar
	case StateGated:
		return style.StageGatedStyle.Render("\u23f8")
	default:
		return style.StagePendingStyle.Render("\u25cb")
	}
}

// stageStatus returns the right-side status indicator for a stage.
func stageStatus(state StageState) string {
	switch state {
	case StateCompleted:
		return style.StageCompletedStyle.Render("\u2713")
	case StateFailed:
		return style.StageFailedStyle.Render("\u2717")
	case StateAborted:
		return style.StageAbortedStyle.Render("\u2298")
	case StateRunning:
		return style.StageRunningStyle.Render("\u23f1")
	default:
		return " "
	}
}

// prIcon returns the leading status glyph for the synthetic PR
// pseudo-stage row. The substate determines both colour and shape so an
// operator can distinguish in-flight (warning) from terminal (accent /
// danger) at a glance without reading the label. The spinner argument
// provides the same Braille animation frame stage rows use, so an
// "applying" or "triaging" PR row pulses identically to a Running stage
// — running things look running.
func prIcon(state PRSubstate, spinner string) string {
	switch state {
	case PRStateMerged:
		return style.StageCompletedStyle.Render("●")
	case PRStateClosed:
		return style.StageAbortedStyle.Render("⊘")
	case PRStateOpenFailed:
		return style.StageFailedStyle.Render("✗")
	case PRStateApplying, PRStateReplying, PRStateTriaging:
		if spinner != "" {
			return style.StageRunningStyle.Render(spinner)
		}
		return style.StageRunningStyle.Render("▶")
	case PRStatePushed, PRStateOpened:
		return style.StageGatedStyle.Render("↗") // "north-east arrow" — work has left the local pipeline
	}
	return style.StagePendingStyle.Render("○")
}

// prStatus returns the right-side status indicator for the PR pseudo-
// stage. Mirrors stageStatus in shape so the column alignment with
// configured stage rows stays clean.
func prStatus(state PRSubstate) string {
	switch state {
	case PRStateMerged:
		return style.StageCompletedStyle.Render("✓")
	case PRStateClosed:
		return style.StageAbortedStyle.Render("⊘")
	case PRStateOpenFailed:
		return style.StageFailedStyle.Render("✗")
	case PRStateApplying, PRStateReplying, PRStateTriaging, PRStatePushed, PRStateOpened:
		return style.StageRunningStyle.Render("⏱")
	}
	return " "
}

// prRowLabel returns the printable label for the PR pseudo-stage row,
// e.g. "pr: applying (3/5) #123" or "pr: open-failed: gh exit 1". The
// label is computed in this single helper so RecommendedWidth and
// renderOverview agree on the natural width — a drift between the two
// would silently mis-size the panel under Alt+r auto-sizing.
//
// spinner is unused today but accepted so a future revision can roll a
// frame indicator into the label without changing the call sites.
func prRowLabel(pr *PRPanelState, _ string) string {
	if pr == nil {
		return "pr"
	}
	var b strings.Builder
	b.WriteString("pr: ")
	b.WriteString(string(pr.Substate))
	if pr.Substate == PRStateApplying && pr.BatchTotal > 0 {
		fmt.Fprintf(&b, " (%d/%d)", pr.BatchCount, pr.BatchTotal)
	}
	if pr.PRNumber > 0 {
		fmt.Fprintf(&b, " #%d", pr.PRNumber)
	} else if pr.Branch != "" {
		// No PR number yet (post-push, pre-open) — show the branch so the
		// row identifies which run's PR it tracks.
		fmt.Fprintf(&b, " %s", pr.Branch)
	}
	if pr.Substate == PRStateOpenFailed && pr.FailureReason != "" {
		fmt.Fprintf(&b, ": %s", pr.FailureReason)
	}
	return b.String()
}

// prRowRight returns the right-aligned status block for the PR row —
// status glyph + elapsed, mirroring stage rows. Empty when neither
// piece is meaningful (the row falls through to label-only render).
func prRowRight(pr *PRPanelState) string {
	if pr == nil {
		return ""
	}
	status := prStatus(pr.Substate)
	elapsed := formatDuration(pr.Elapsed)
	if elapsed != "" {
		return status + "  " + elapsed
	}
	if status != " " {
		return status
	}
	return ""
}

// gateIcon returns the display icon for a gate state.
func gateIcon(state GateState, mode string) string {
	switch state {
	case GateApproved:
		return style.GateApprovedStyle.Render("\u2713")
	case GateRejected:
		return style.GateRejectedStyle.Render("\u2717")
	default:
		if mode == "manual" {
			return style.GateWaitingManualStyle.Render("\u23f8") // pause icon
		}
		return style.GateWaitingStyle.Render("\u2026")
	}
}

// formatDuration formats a duration as a compact elapsed string.
// Zero returns "". Under 1m: "0:05". Minutes: "2:34". Over 1h: "1:02:34".
func formatDuration(d time.Duration) string {
	if d <= 0 {
		return ""
	}

	totalSec := int(d.Seconds())
	hours := totalSec / 3600
	minutes := (totalSec % 3600) / 60
	seconds := totalSec % 60

	if hours > 0 {
		return fmt.Sprintf("%d:%02d:%02d", hours, minutes, seconds)
	}
	return fmt.Sprintf("%d:%02d", minutes, seconds)
}

// completionRatio returns a formatted "[N/M stages done]" string.
// A stage name is counted as "done" only when no iteration of it is
// currently active — i.e., not Running and not Gated+Waiting. A stage
// with a completed iteration 1 but a running iteration 2 is NOT done;
// the header would otherwise over-count the moment a retry lands
// against a stage that already completed once.
//
// The terminal-iteration predicate is symmetric with Finished(): the
// explicit end states (Completed / Failed / Aborted) all count, and a
// resolved gate (Approved or Rejected) also counts — a rejected gate
// with retries exhausted is terminal for its iteration, and without
// this the header would under-count progress even as Finished()
// returns true.
func (m Model) completionRatio() string {
	active := make(map[protocol.Stage]bool)
	for _, s := range m.stages {
		// GateWaiting is the "pending a decision" shape used by
		// Finished() and ManualGateActive — reuse it here so all three
		// "is something still in flight" call sites agree on the
		// predicate.
		if s.State == StateRunning || (s.State == StateGated && s.GateState == GateWaiting) {
			active[s.Name] = true
		}
	}
	done := make(map[protocol.Stage]bool)
	for _, s := range m.stages {
		if active[s.Name] {
			continue
		}
		switch s.State {
		case StateCompleted, StateFailed, StateAborted:
			done[s.Name] = true
		case StateGated:
			// A resolved gate (Approved or Rejected) is terminal for
			// its iteration. Only GateWaiting would have landed in
			// active[] above, so reaching this branch means the gate
			// has resolved.
			if s.GateState != GateWaiting {
				done[s.Name] = true
			}
		}
	}
	return fmt.Sprintf("[%d/%d stages done]", len(done), len(m.config.Order))
}

// iterationCounts returns a map from stage name to the total number of
// iterations currently tracked in m.stages. Callers precompute this
// once per render and then do O(1) lookups per row; the previous
// per-row stageCount scan made renderOverview O(n²) in loop-heavy
// runs where m.stages grows with every retry.
func (m Model) iterationCounts() map[protocol.Stage]int {
	counts := make(map[protocol.Stage]int, len(m.stages))
	for _, s := range m.stages {
		counts[s.Name]++
	}
	return counts
}

// pipelineSeparator returns a horizontal rule for between stage cards.
func pipelineSeparator(width int) string {
	if width < 1 {
		width = 1
	}
	return style.PipelineSeparatorStyle.Render(strings.Repeat("─", width))
}

// prSeparator returns a heavier double-rule separator that visually
// marks the boundary between configured pipeline stages and the
// synthetic PR pseudo-stage. The double-rule glyph reads as "this is
// not just another stage" without a noisy header line — the row's
// "pr:" prefix supplies the label, the rule supplies the cohort break.
func prSeparator(width int) string {
	if width < 1 {
		width = 1
	}
	return style.PipelineSeparatorStyle.Render(strings.Repeat("═", width))
}

// renderPRRow renders the synthetic PR pseudo-stage row. Layout mirrors
// stage rows so column alignment stays clean: cursor + icon + label,
// padded with dot leaders, status + elapsed on the right. The row is
// selectable (j/k cursor lands on it) but Enter is a no-op there — the
// PR doesn't have an NNTP article to drill into. Returns the empty
// string when m.pr is nil so the caller can safely call this without a
// guard; the row index won't be in m.rows in that case anyway.
func (m Model) renderPRRow(ri, innerWidth int, spinnerChar string) string {
	if m.pr == nil {
		return ""
	}
	cursor := "  "
	if ri == m.cursor {
		cursor = "> "
	}
	icon := prIcon(m.pr.Substate, spinnerChar)
	label := prRowLabel(m.pr, spinnerChar)
	right := prRowRight(m.pr)

	prefix := cursor + icon + " "
	prefixWidth := lipgloss.Width(prefix) + lipgloss.Width(label) + 1
	rightWidth := lipgloss.Width(right)

	dotsLen := innerWidth - prefixWidth - rightWidth - 1
	if dotsLen < 1 {
		dotsLen = 1
	}
	dots := style.StagePendingStyle.Render(strings.Repeat("·", dotsLen))

	var line string
	if right != "" {
		line = prefix + label + " " + dots + " " + right
	} else {
		line = prefix + label
	}
	if ri == m.cursor {
		line = padSelectionLine(line, innerWidth)
	}
	return line
}

// overviewHeader returns the fixed two-line header rendered above the
// scrollable stage list — the title row and the separator beneath it.
// Narrow mode drops the "Pipeline: <ticketID>" prefix because the limited
// inner width should be dominated by the stage list, not metadata; the
// completion ratio is kept in both modes because it answers "are we done?"
// at a glance. innerWidth is the panel's inner content width (m.width
// minus the two border columns); pipelineSeparator(innerWidth) is what
// the stage-list rendering inside the viewport pairs with on the visual
// boundary.
func (m Model) overviewHeader(innerWidth int) string {
	var headerLine string
	if m.narrow {
		headerLine = " " + style.StagePendingStyle.Render(m.completionRatio())
	} else {
		headerLine = fmt.Sprintf(" Pipeline: %s  %s", m.ticketID, style.StagePendingStyle.Render(m.completionRatio()))
	}
	return headerLine + "\n" + pipelineSeparator(innerWidth)
}

// overviewBodyLines returns the stage-list lines that go into the
// scrollable overview viewport. Each m.rows entry contributes one or two
// lines (RowPR contributes its double-rule separator plus the PR row);
// inter-card separators are inserted between adjacent rows where the
// next row is a RowStage, mirroring the pre-viewport rendering.
//
// The companion bodyRowLineOffsets returns the line offset for each
// m.rows entry so cursor-sync can EnsureVisible on the right line when
// j/k movement crosses the viewport boundary. Computed in lockstep so
// the offset table never drifts out of sync with the rendered lines.
func (m Model) overviewBodyLines(innerWidth int) []string {
	// Current spinner frame for running stages.
	spinnerChar := ""
	if m.spinner < len(brailleFrames) {
		spinnerChar = brailleFrames[m.spinner]
	}

	// Precompute iteration counts so the per-row label lookup is O(1).
	// Without this, every row scanned m.stages to count its siblings,
	// making overview rendering O(n²) in loop-heavy runs where m.stages
	// grows with each retry.
	iterCounts := m.iterationCounts()

	var lines []string
	for ri, row := range m.rows {
		switch row.Kind {
		case RowStage:
			si := m.stages[row.StageIndex]
			name := string(si.Name)
			// Append iteration number if this stage has run more than once.
			if iterCounts[si.Name] > 1 && si.Iteration > 0 {
				name = fmt.Sprintf("%s (%d)", name, si.Iteration)
			}
			icon := stageIcon(si.State, spinnerChar)
			status := stageStatus(si.State)
			elapsed := formatDuration(si.Elapsed)

			// Build the right side: status + space + elapsed (or just status).
			var right string
			if elapsed != "" {
				right = status + "  " + elapsed
			} else if si.State != StatePending {
				right = status
			}

			// Calculate dot leader length.
			cursor := "  "
			if ri == m.cursor {
				cursor = "> "
			}
			prefix := cursor + icon + " "
			prefixWidth := lipgloss.Width(prefix) + len(name) + 1
			rightWidth := lipgloss.Width(right)

			dotsLen := innerWidth - prefixWidth - rightWidth - 1
			if dotsLen < 1 {
				dotsLen = 1
			}

			dots := style.StagePendingStyle.Render(strings.Repeat("·", dotsLen))

			var line string
			if right != "" {
				line = prefix + name + " " + dots + " " + right
			} else {
				line = prefix + name
			}

			if ri == m.cursor {
				line = padSelectionLine(line, innerWidth)
			}

			lines = append(lines, line)
		case RowGate:
			si := m.stages[row.StageIndex]
			cursor := "  "
			if ri == m.cursor {
				cursor = "> "
			}
			gateText := fmt.Sprintf("%s  ├─ gate: %s %s", cursor, si.GateState, gateIcon(si.GateState, si.GateMode))
			if ri == m.cursor {
				gateText = padSelectionLine(gateText, innerWidth)
			}
			lines = append(lines, gateText)
		case RowPR:
			// Synthetic post-pipeline row. A double-rule separator
			// before the row signals "this isn't a configured pipeline
			// stage — it's the post-merge envelope" so the operator
			// reads the visual break instead of mistaking the PR row
			// for an extra stage in the config.
			lines = append(lines, prSeparator(innerWidth))
			lines = append(lines, m.renderPRRow(ri, innerWidth, spinnerChar))
		}

		// Insert separator between stage cards (after stage row, or after
		// gate row if the stage has one). The PR row carries its own
		// double-rule separator above, so we don't add the standard
		// single-rule before it — that would render as a noisy
		// "─── ═══" stack.
		isLastRow := ri == len(m.rows)-1
		if !isLastRow {
			nextRow := m.rows[ri+1]
			if nextRow.Kind == RowStage {
				lines = append(lines, pipelineSeparator(innerWidth))
			}
		}
	}
	return lines
}

// syncOverview rebuilds the overview viewport's content from the current
// stage list and pushes it into m.overview. Idempotent — Update call
// sites use it before invoking scroll methods (GotoBottom /
// EnsureVisible) so those operate on the current line count rather than
// stale content from a prior message. renderOverview also calls it as
// a defensive measure for direct-field pokes that bypass Update (legacy
// tests, hot SetNarrow flips, etc.). Returns the updated Model so call
// sites can chain. No-op when the viewport hasn't been sized yet —
// EnsureVisible / GotoBottom on a zero-height viewport silently misbehave
// without any visible effect, so skipping the sync there is harmless.
func (m Model) syncOverview() Model {
	if m.overview.Width() <= 0 || m.overview.Height() <= 0 {
		return m
	}
	const borderH = 2
	innerWidth := m.width - borderH
	if innerWidth < 1 {
		innerWidth = 1
	}
	bodyLines := m.overviewBodyLines(innerWidth)
	m.overview.SetContent(strings.Join(bodyLines, "\n"))
	return m
}

// scrollCursorIntoView refreshes the overview viewport's content and
// scrolls so the body line corresponding to m.cursor is visible. Called
// from j/k navigation in Update so the highlight bar stays inside the
// scrolling window — without this, moving the cursor past the bottom
// edge would silently park it off-screen until the operator hit
// pgdown/G to chase it. Returns the updated Model so call sites can
// chain. No-op when the viewport hasn't been sized yet (legacy tests
// poke fields directly without calling SetSize) or when m.rows is
// empty.
func (m Model) scrollCursorIntoView() Model {
	if m.overview.Width() <= 0 || m.overview.Height() <= 0 {
		return m
	}
	if len(m.rows) == 0 {
		return m
	}
	m = m.syncOverview()
	offsets := m.bodyRowLineOffsets()
	if m.cursor < 0 || m.cursor >= len(offsets) {
		return m
	}
	m.overview.EnsureVisible(offsets[m.cursor], 0, 0)
	return m
}

// bodyRowLineOffsets returns the body line index that corresponds to
// each m.rows entry. The mapping accounts for the two-line shape of
// RowPR (separator + content; the offset points at the content row so
// EnsureVisible scrolls the selectable line into view rather than the
// separator above it) and for the inter-card separators inserted
// between adjacent rows when the next row is a RowStage. Walks the row
// list in the same order as overviewBodyLines so the two stay in sync.
func (m Model) bodyRowLineOffsets() []int {
	offsets := make([]int, len(m.rows))
	line := 0
	for i, row := range m.rows {
		switch row.Kind {
		case RowPR:
			// PR row prepends a separator; offset points at the content.
			offsets[i] = line + 1
			line += 2
		default:
			offsets[i] = line
			line++
		}
		// Inter-card separator after this row when the next row is a stage.
		if i < len(m.rows)-1 && m.rows[i+1].Kind == RowStage {
			line++
		}
	}
	return offsets
}

// renderOverview renders the pipeline overview with all stages listed.
//
// The header (title + separator) is rendered outside the scrolling
// viewport so it stays anchored even when the stage list overflows the
// panel. The stage list itself is piped through m.overview, which is
// sized in SetSize to fit the residual inner height — this keeps the
// final panel exactly m.height tall regardless of how many stages and
// retry iterations have accumulated.
func (m Model) renderOverview() string {
	// Border consumes 2 chars on each side.
	const borderH = 2
	innerWidth := m.width - borderH
	if innerWidth < 1 {
		innerWidth = 1
	}

	// Pipe the stage-list lines through the overview viewport so
	// overflow scrolls instead of pushing the panel past m.height.
	// The viewport's width was set in SetSize; if SetSize was never
	// called (most legacy tests poke m.width / m.height directly) the
	// viewport's width is 0 and View() short-circuits to "" — fall
	// back to inline rendering so those tests still see content.
	body := m.overviewHeader(innerWidth)
	bodyLines := m.overviewBodyLines(innerWidth)
	if m.overview.Width() > 0 && m.overview.Height() > 0 {
		m.overview.SetContent(strings.Join(bodyLines, "\n"))
		body += "\n" + m.overview.View()
	} else {
		// Fallback: no SetSize call yet. Concatenate the body lines
		// directly so legacy tests (which poke m.width/m.height)
		// continue to render the full stage list.
		if len(bodyLines) > 0 {
			body += "\n" + strings.Join(bodyLines, "\n")
		}
	}

	// lipgloss Width/Height include borders, so use full dimensions.
	panelWidth := m.width
	if panelWidth < 1 {
		panelWidth = 1
	}
	panelHeight := m.height
	if panelHeight < 1 {
		panelHeight = 1
	}

	panel := m.borderStyle().
		Width(panelWidth).
		Height(panelHeight).
		BorderTop(true).
		BorderBottom(true).
		BorderLeft(true).
		BorderRight(true).
		Render(body)

	return panel
}

// padSelectionLine extends the supplied row to the panel's inner width
// and renders it with StageSelectedStyle so the highlight bar spans the
// full row instead of terminating at the end of the text — no more
// ragged right edge on the cursor line. lipgloss.Width is used (not
// len) so ANSI escape codes embedded in the inner styles (dot leader,
// right-side status glyph, etc.) aren't counted against the visible
// width budget, avoiding the over-padding trap called out in the
// plan's risk list.
//
// When the row already exceeds innerWidth (over-wide status + elapsed
// on a very narrow panel) the function falls through without adding
// padding — StageSelectedStyle is still applied so the selection
// remains visually distinct even when the bar can't quite reach the
// right margin.
func padSelectionLine(line string, innerWidth int) string {
	pad := innerWidth - lipgloss.Width(line)
	if pad > 0 {
		line += strings.Repeat(" ", pad)
	}
	return style.StageSelectedStyle.Render(line)
}

// borderStyle returns the correct border for the panel's current focus /
// dim state, following the workspace trio: focused → Primary anchor,
// dimmed (overlay masking) → Subtle, otherwise → Muted. Focus trumps dim
// so an active input target never reads as inactive chrome even with an
// overlay open on top. Centralised so overview and detail stay in sync
// as the state flips.
func (m Model) borderStyle() lipgloss.Style {
	switch {
	case m.focused:
		return style.PanelFocusedBorderStyle
	case m.dimmed:
		return style.PanelDimBorderStyle
	}
	return style.PanelBorderStyle
}

// renderDetail renders the drill-in detail view for a single stage.
func (m Model) renderDetail() string {
	// Defensive bounds check: findOrInsertStage is responsible for repairing
	// detailStageIndex whenever it rewrites m.stages, but if a render fires
	// against an unexpectedly-stale index (e.g., a future mutation path that
	// forgets to repair), fall back to the overview rather than panicking on
	// a slice out-of-range dereference inside the render pipeline.
	if m.detailStageIndex < 0 || m.detailStageIndex >= len(m.stages) {
		return m.renderOverview()
	}
	si := m.stages[m.detailStageIndex]
	name := string(si.Name)
	if counts := m.iterationCounts(); counts[si.Name] > 1 && si.Iteration > 0 {
		name = fmt.Sprintf("%s (%d)", name, si.Iteration)
	}
	header := fmt.Sprintf(" %s ", name)

	// For gated stages, show tab-like focus indicators.
	hint := style.StagePendingStyle.Render("Esc to return")
	if si.HasGate {
		var stageTab, gateTab string
		if m.detailFocus == FocusStage {
			stageTab = style.StageSelectedStyle.Render("[Stage]")
			gateTab = style.StagePendingStyle.Render(" Gate ")
		} else {
			stageTab = style.StagePendingStyle.Render(" Stage ")
			gateTab = style.StageSelectedStyle.Render("[Gate]")
		}
		hint = stageTab + "  " + gateTab + "  " + style.StagePendingStyle.Render("\u2190/\u2192 switch \u00b7 Esc to return")
	}

	body := header + "\n" + hint + "\n\n" + m.detail.View()

	// lipgloss Width/Height include borders, so use full dimensions.
	panelWidth := m.width
	if panelWidth < 1 {
		panelWidth = 1
	}
	panelHeight := m.height
	if panelHeight < 1 {
		panelHeight = 1
	}

	panel := m.borderStyle().
		Width(panelWidth).
		Height(panelHeight).
		BorderTop(true).
		BorderBottom(true).
		BorderLeft(true).
		BorderRight(true).
		Render(body)

	return panel
}
