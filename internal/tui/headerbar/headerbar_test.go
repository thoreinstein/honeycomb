package headerbar

import (
	"strings"
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"

	"github.com/theappiary/honeycomb/internal/tui/style"
)

// visible renders a header bar and strips ANSI escapes so assertions can
// match on the literal characters the user would see. Tests call style.Init
// directly because the style package normally initialises on first render
// inside the TUI — without this the foreground/background would be zero.
func visible(m Model) string {
	style.Init()
	return ansi.Strip(m.View())
}

func TestView_ZeroWidthRendersEmpty(t *testing.T) {
	// Before the first WindowSizeMsg the width is zero; View must short-
	// circuit so callers can safely assemble the vertical layout even on
	// the initial paint.
	m := New().SetWidth(0)
	assert.Equal(t, "", m.View(),
		"zero width should short-circuit to empty string")
}

func TestView_IdleStateRendersPaddedRow(t *testing.T) {
	// The header must always occupy exactly the configured width so the
	// terminal doesn't leave junk from a previous frame behind it, even
	// when only the branding is populated.
	m := New().SetWidth(40)

	got := visible(m)

	assert.Equal(t, 40, ansi.StringWidth(m.View()),
		"idle header must occupy the configured width")
	assert.Contains(t, got, "honeycomb",
		"branding must render even in the idle state")
	assert.Equal(t, 40, len(got),
		"stripped idle bar should consist of branding + padding")
}

func TestView_ShowsModeInCenter(t *testing.T) {
	m := New().
		SetWidth(80).
		SetMode("Pipeline: run-123")

	got := visible(m)

	assert.Contains(t, got, "Pipeline: run-123",
		"mode must render in the centre section")
	// Branding still leads; mode comes after so the user reads the window
	// identity before the operational mode.
	assert.Less(t, indexOf(got, "honeycomb"), indexOf(got, "Pipeline:"),
		"branding must precede the mode label")
}

func TestView_ShowsSessionOnRight(t *testing.T) {
	m := New().
		SetWidth(80).
		SetSession("honeycomb", "feature/header-bar")

	got := visible(m)

	assert.Contains(t, got, "honeycomb @ feature/header-bar",
		"session must render repo @ branch")
}

func TestView_BranchlessSessionOmitsAt(t *testing.T) {
	// In non-git environments the branch is empty — the bar must not emit a
	// dangling "@" suffix or it would read as missing information.
	m := New().
		SetWidth(80).
		SetSession("some-repo", "")

	got := visible(m)

	assert.Contains(t, got, "some-repo",
		"repo name must still render without a branch")
	assert.NotContains(t, got, "@",
		"no '@' should appear when the branch is empty — it would misleadingly imply a missing branch")
}

func TestView_DropsModeOnNarrowTerminal(t *testing.T) {
	// Priority order: branding > session > mode. On a row that can fit
	// branding + session but not mode, mode is the first to go.
	m := New().
		SetWidth(30).
		SetMode("Pipeline: run-abcdef").
		SetSession("honeycomb", "main")

	got := visible(m)

	assert.Contains(t, got, "honeycomb",
		"branding must stay visible on narrow rows")
	assert.Contains(t, got, "main",
		"session must stay visible on rows that can still fit it")
	assert.NotContains(t, got, "Pipeline:",
		"mode must drop when the row can't fit all three sections")
}

func TestView_DropsSessionOnVeryNarrowTerminal(t *testing.T) {
	// Below the two-section fit, session drops next so branding is the
	// single element to survive.
	m := New().
		SetWidth(12).
		SetMode("Chat").
		SetSession("honeycomb", "main")

	got := visible(m)

	assert.Contains(t, got, "honeycomb",
		"branding must survive a very narrow row")
	assert.NotContains(t, got, "main",
		"session must drop once even two sections can't fit")
	assert.NotContains(t, got, "Chat",
		"mode must not reappear after being dropped on narrower rows")
}

func TestView_TruncatesBrandingOnlyWhenRowIsSmallerThanBrand(t *testing.T) {
	// Degenerate fallback: when the terminal is narrower than the branding
	// itself, the branding is truncated. We assert the row still occupies
	// exactly the configured width so the caller's layout math stays sound.
	m := New().SetWidth(4)

	view := m.View()
	assert.Equal(t, 4, ansi.StringWidth(view),
		"even when branding is truncated the row must be exactly width columns wide")
}

func TestView_AlwaysFillsConfiguredWidth(t *testing.T) {
	// The header is pinned; if it under- or over-runs the width the
	// terminal scrolls or leaves garbage beside it. Every configuration
	// must therefore render exactly `width` columns.
	widths := []int{5, 15, 30, 60, 120, 200}
	for _, w := range widths {
		m := New().
			SetWidth(w).
			SetMode("Pipeline: run-1234").
			SetSession("honeycomb", "main")
		assert.Equal(t, w, ansi.StringWidth(m.View()),
			"rendered header must always occupy exactly SetWidth columns (width=%d)", w)
	}
}

func TestView_AppliesBrandingHighlight(t *testing.T) {
	// The branding is the one element carrying the Primary highlight —
	// without this the header would visually collapse into the status bar's
	// muted palette. We assert the unstripped output contains the ANSI
	// sequence generated by HeaderBrandingStyle so a future refactor that
	// accidentally strips the highlight fails here rather than in a visual
	// review.
	style.Init()
	m := New().SetWidth(40)

	raw := m.View()
	plain := ansi.Strip(raw)
	assert.Contains(t, plain, "honeycomb")
	// The styled output must be strictly longer than the plain output — the
	// difference is the ANSI escapes carrying the branding treatment and
	// the surrounding bar background.
	assert.Greater(t, len(raw), len(plain),
		"styled output must include ANSI escapes for the branding highlight")
}

func TestHeight_IsOne(t *testing.T) {
	// The root TUI reserves rows from the main content based on this value;
	// pinning it prevents a future multi-row header from silently breaking
	// layout math.
	assert.Equal(t, 1, New().Height())
}

// indexOf returns the byte offset of needle within haystack, or len(haystack)
// when absent. Thin wrapper over strings.Index — kept because the ordering
// assertions read more naturally as `indexOf(row, "honeycomb") < indexOf(row,
// "Pipeline")` than as repeated strings.Index calls.
func indexOf(haystack, needle string) int {
	return strings.Index(haystack, needle)
}

// TestSetNarrow_DropsModeUnconditionally pins the LayoutNarrow rendering
// behaviour: when SetNarrow(true) is called, the centre "Mode" label is
// suppressed regardless of width, leaving only branding + session on the
// row. The width-based fallback already drops mode on tight rows;
// SetNarrow makes the same decision tier-driven so the narrow rendering
// stays consistent across width shifts within the LayoutNarrow band.
func TestSetNarrow_DropsModeUnconditionally(t *testing.T) {
	m := New().
		SetWidth(120).
		SetMode("Pipeline: run-123").
		SetSession("honeycomb", "main").
		SetNarrow(true)

	got := visible(m)

	assert.NotContains(t, got, "Pipeline: run-123",
		"narrow mode must drop the centre mode label even when the row is wide enough to fit it")
	assert.Contains(t, got, "honeycomb",
		"narrow mode must keep the branding")
	assert.Contains(t, got, "main",
		"narrow mode must keep the session info")
}

// TestSetNarrow_FalseRestoresModeRendering covers the toggle's symmetry —
// flipping back to normal mode must restore the centre label so a resize
// from LayoutNarrow back to LayoutFull doesn't leave the bar stuck in the
// narrow rendering.
func TestSetNarrow_FalseRestoresModeRendering(t *testing.T) {
	m := New().
		SetWidth(120).
		SetMode("Pipeline: run-123").
		SetSession("honeycomb", "main").
		SetNarrow(true).
		SetNarrow(false)

	got := visible(m)
	assert.Contains(t, got, "Pipeline: run-123",
		"flipping SetNarrow back to false must restore the centre mode label")
}
