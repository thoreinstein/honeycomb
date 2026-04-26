package statusbar

import (
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"

	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// visible renders a status bar and strips ANSI escapes so assertions can
// match on the literal characters the user would see.
func visible(m Model) string {
	// The style package normally initializes on first render inside the TUI.
	// Tests invoke Init directly so foreground/background styles are set
	// before the status bar composes its row.
	style.Init()
	return ansi.Strip(m.View())
}

func TestView_IdleStateReturnsPaddedRow(t *testing.T) {
	m := New().SetWidth(40)

	got := visible(m)

	// Even with nothing to show the bar must still produce a full-width row
	// so the terminal doesn't leave junk from a previous frame behind it.
	assert.Equal(t, 40, ansi.StringWidth(m.View()),
		"idle bar must occupy the configured width")
	assert.Equal(t, 40, len(got),
		"stripped idle bar should consist entirely of padding spaces")
}

func TestView_ZeroWidthRendersEmpty(t *testing.T) {
	m := New().SetWidth(0)
	assert.Equal(t, "", m.View(),
		"zero width should short-circuit to empty string so View is safe to call before WindowSizeMsg arrives")
}

func TestView_ShowsHintsOnLeft(t *testing.T) {
	m := New().
		SetWidth(80).
		SetHints([]string{"Tab: switch", "Ctrl+L: logs"})

	got := visible(m)

	assert.Contains(t, got, "Tab: switch", "hints must render on the left")
	assert.Contains(t, got, "Ctrl+L: logs")
	// Hints come first so a user scanning the bar sees the interactive
	// affordances before metadata.
	assert.Less(t, indexOf(got, "Tab: switch"), indexOf(got, "Ctrl+L: logs"),
		"hints should render in the order they were supplied")
}

func TestView_ShowsPipelineMetadataInCenter(t *testing.T) {
	m := New().
		SetWidth(100).
		SetPipeline("ticket-42", "Refine", 1, 5)

	got := visible(m)

	assert.Contains(t, got, "ticket-42", "pipeline section must show ticket id")
	assert.Contains(t, got, "Refine (1/5)", "pipeline section must show stage progress")
}

func TestView_ClampsOutOfRangeStageIndex(t *testing.T) {
	tests := []struct {
		name       string
		index      int
		totalStage int
		want       string
	}{
		{"below one clamps to one", 0, 5, "Refine (1/5)"},
		{"above total clamps to total", 99, 5, "Refine (5/5)"},
		{"in range preserved", 3, 5, "Refine (3/5)"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := New().
				SetWidth(100).
				SetPipeline("t", "Refine", tc.index, tc.totalStage)
			assert.Contains(t, visible(m), tc.want,
				"stage index should clamp before being rendered to avoid misleading counters")
		})
	}
}

func TestView_CoordinatorAndHealthOnRight(t *testing.T) {
	// Pin locale so style.SupportsUTF8 returns true and the renderer emits
	// the bullet glyph countDots asserts on. Without this the test becomes
	// environment-dependent (LANG=C would flip it to the ASCII fallback).
	t.Setenv("LC_ALL", "en_US.UTF-8")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	m := New().
		SetWidth(100).
		SetCoordinatorModel("gpt-4o-mini").
		SetServices([]substrate.ServiceStatus{
			{Name: "dolt", Healthy: false, Error: "connection refused"},
			{Name: "nntp", Healthy: true},
		})

	raw := m.View()
	got := ansi.Strip(raw)

	assert.Contains(t, got, "gpt-4o-mini", "coordinator model must render on the right")
	// The renderer is responsible for the dots — we assert the row has
	// exactly two visible dot glyphs so missing/duplicated services
	// become a test failure instead of a silent regression.
	assert.Equal(t, 2, countDots(got),
		"health dots must match the number of services supplied")
}

func TestView_DropsCenterOnNarrowTerminal(t *testing.T) {
	hints := []string{"Tab: switch"}
	services := []substrate.ServiceStatus{{Name: "dolt", Healthy: true}}
	model := New().
		SetWidth(20).
		SetHints(hints).
		SetPipeline("ticket-with-very-long-id", "Refine", 1, 5).
		SetCoordinatorModel("gpt-4o-mini").
		SetServices(services)

	got := visible(model)

	// Centre is sacrificed first when the three sections can't fit.
	assert.NotContains(t, got, "ticket-with-very-long-id",
		"centre section must drop when left+centre+right don't fit the row")
	assert.Contains(t, got, "Tab: switch", "hints stay visible on narrow rows")
}

func TestView_AlwaysFillsConfiguredWidth(t *testing.T) {
	tests := []int{5, 20, 40, 80, 120, 200}
	for _, w := range tests {
		m := New().
			SetWidth(w).
			SetHints([]string{"Tab"}).
			SetPipeline("t-1", "Refine", 1, 5).
			SetCoordinatorModel("m").
			SetServices([]substrate.ServiceStatus{{Name: "dolt", Healthy: true}})

		assert.Equal(t, w, ansi.StringWidth(m.View()),
			"rendered bar must always occupy exactly SetWidth columns (width=%d)", w)
	}
}

func TestHeight_IsOne(t *testing.T) {
	// The root TUI reserves rows from the main content based on this value;
	// pinning it prevents a future multi-row bar from silently breaking
	// layout math.
	assert.Equal(t, 1, New().Height())
}

// indexOf returns the byte offset of needle within haystack, or len(haystack)
// when absent. Sort helper for the hint-order assertion above.
func indexOf(haystack, needle string) int {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return i
		}
	}
	return len(haystack)
}

// countDots counts the bullet glyph used for service health dots. We only
// count the Unicode bullet — counting the ASCII fallback ("o"/"x") would
// collide with letters in strings like "gpt-4o-mini" — and the tests always
// run in a UTF-8 locale (Go sets LANG via the test harness by default).
func countDots(s string) int {
	n := 0
	for _, r := range s {
		if r == '●' {
			n++
		}
	}
	return n
}

// TestSetNarrow_DropsTicketIDFromCentre pins the LayoutNarrow rendering
// behaviour: with SetNarrow(true), the centre section drops the ticket id
// (which can be long and dominate the row) but keeps the stage progress
// counter — the more time-sensitive piece in narrow layouts.
func TestSetNarrow_DropsTicketIDFromCentre(t *testing.T) {
	m := New().
		SetWidth(80).
		SetPipeline("ticket-with-very-long-id", "Refine", 1, 5).
		SetNarrow(true)

	got := visible(m)
	assert.NotContains(t, got, "ticket-with-very-long-id",
		"narrow mode must drop the ticket id from the centre section so it doesn't crowd the stage progress")
	assert.Contains(t, got, "Refine (1/5)",
		"narrow mode must keep the stage progress counter — that's the actionable piece")
}

// TestSetNarrow_DropsCoordinatorModelFromRight pins the right-section
// abbreviation: the coordinator model name is suppressed in narrow mode
// so the substrate health dots stay visible without forcing composeRow
// into its drop-centre fallback.
func TestSetNarrow_DropsCoordinatorModelFromRight(t *testing.T) {
	t.Setenv("LC_ALL", "en_US.UTF-8")
	t.Setenv("LC_CTYPE", "")
	t.Setenv("LANG", "")

	m := New().
		SetWidth(80).
		SetCoordinatorModel("gpt-4o-mini").
		SetServices([]substrate.ServiceStatus{
			{Name: "dolt", Healthy: true},
			{Name: "nntp", Healthy: true},
		}).
		SetNarrow(true)

	got := visible(m)
	assert.NotContains(t, got, "gpt-4o-mini",
		"narrow mode must drop the coordinator model name from the right section")
	assert.Equal(t, 2, countDots(got),
		"narrow mode must keep the substrate health dots — they're the time-sensitive piece on the right")
}

// TestSetNarrow_FalseRestoresFullRendering covers the toggle's symmetry —
// flipping back to normal mode must restore both the ticket id in the
// centre and the coordinator model on the right so a resize back to
// LayoutFull doesn't leave the bar stuck in the abbreviated rendering.
func TestSetNarrow_FalseRestoresFullRendering(t *testing.T) {
	m := New().
		SetWidth(120).
		SetPipeline("ticket-42", "Refine", 1, 5).
		SetCoordinatorModel("gpt-4o-mini").
		SetNarrow(true).
		SetNarrow(false)

	got := visible(m)
	assert.Contains(t, got, "ticket-42",
		"flipping SetNarrow back to false must restore the ticket id in the centre section")
	assert.Contains(t, got, "gpt-4o-mini",
		"flipping SetNarrow back to false must restore the coordinator model on the right")
}

// TestSetPR_ShowsSubstateAndNumber covers the post-pipeline rendering:
// once the pipeline finishes and the PR phase begins, the centre
// section switches to "<ticket>  pr/<substate> #<n>" so the operator
// keeps a continuous progress signal in the status row.
func TestSetPR_ShowsSubstateAndNumber(t *testing.T) {
	m := New().
		SetWidth(120).
		SetPipeline("ticket-42", "compound", 5, 5).
		SetPR("triaging", 99)

	got := visible(m)
	assert.Contains(t, got, "ticket-42",
		"ticket id must remain visible while the PR phase is active")
	assert.Contains(t, got, "pr/triaging",
		"PR substate must replace the stage progress in the centre section")
	assert.Contains(t, got, "#99",
		"PR number must surface alongside the substate when known")
	assert.NotContains(t, got, "compound (5/5)",
		"stage progress must be suppressed once the PR phase is active")
}

// TestSetPR_NoNumberOmitsHash exercises the post-push, pre-open window
// where the branch is on origin but `gh pr create` hasn't completed
// yet. The bar should still surface "pr/pushed" without a "#0" that
// would imply a real PR exists.
func TestSetPR_NoNumberOmitsHash(t *testing.T) {
	m := New().
		SetWidth(120).
		SetPipeline("ticket-42", "compound", 5, 5).
		SetPR("pushed", 0)

	got := visible(m)
	assert.Contains(t, got, "pr/pushed",
		"PR substate must surface even when the PR number is unknown")
	assert.NotContains(t, got, "#0",
		"a zero PR number must NOT render as #0 — that would imply a real PR exists")
}

// TestSetPR_EmptySubstateRestoresStageProgress: clearing SetPR with the
// empty substate must restore the standard stage progress render. This
// is the path taken when the panel adopts a fresh run and the prior
// PR-phase state needs to be wiped.
func TestSetPR_EmptySubstateRestoresStageProgress(t *testing.T) {
	m := New().
		SetWidth(120).
		SetPipeline("ticket-42", "Refine", 1, 5).
		SetPR("triaging", 99).
		SetPR("", 0)

	got := visible(m)
	assert.Contains(t, got, "Refine (1/5)",
		"clearing PR substate must fall back to the standard stage progress render")
	assert.NotContains(t, got, "pr/",
		"clearing PR substate must remove every pr/ marker from the bar")
}

// TestSetPR_NarrowDropsTicketKeepsSubstate: in narrow mode the ticket
// id drops as before, but the PR substate must remain — that's the
// time-sensitive signal in a constrained layout, just like stage
// progress is in the standard render.
func TestSetPR_NarrowDropsTicketKeepsSubstate(t *testing.T) {
	m := New().
		SetWidth(60).
		SetPipeline("ticket-with-very-long-id", "compound", 5, 5).
		SetPR("merged", 7).
		SetNarrow(true)

	got := visible(m)
	assert.NotContains(t, got, "ticket-with-very-long-id",
		"narrow mode must drop the ticket id even when a PR substate is active")
	assert.Contains(t, got, "pr/merged",
		"narrow mode must keep the PR substate — that's the actionable piece")
}
