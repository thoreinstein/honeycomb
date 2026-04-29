package toast

import (
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/tui/style"
)

// virtualClock is a monotonically-advanceable time source. Tests swap it
// into Model via NewWithClock so expiration behavior is deterministic
// regardless of wall-clock drift during CI runs.
type virtualClock struct{ t time.Time }

func (c *virtualClock) now() time.Time { return c.t }
func (c *virtualClock) advance(d time.Duration) {
	c.t = c.t.Add(d)
}

func newClock() *virtualClock {
	return &virtualClock{t: time.Date(2026, 4, 18, 12, 0, 0, 0, time.UTC)}
}

func TestAdd_SetsExpiryBySeverity(t *testing.T) {
	cases := []struct {
		name     string
		severity Severity
		ttl      time.Duration
		persist  bool
	}{
		{name: "info uses 10s TTL", severity: SeverityInfo, ttl: 10 * time.Second},
		{name: "warning uses 10s TTL", severity: SeverityWarning, ttl: 10 * time.Second},
		{name: "error uses 30s TTL", severity: SeverityError, ttl: 30 * time.Second},
		{name: "critical is persistent (zero expiry)", severity: SeverityCritical, persist: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newClock()
			m := NewWithClock(clk.now).Add("hello", tc.severity)
			require.Equal(t, 1, m.Count())

			got := m.Toasts()[0]
			assert.Equal(t, tc.severity, got.Severity)
			assert.Equal(t, "hello", got.Message)
			assert.Equal(t, clk.now(), got.CreatedAt)
			if tc.persist {
				assert.True(t, got.ExpiresAt.IsZero(),
					"Critical toasts must have zero ExpiresAt so they don't auto-dismiss")
			} else {
				assert.Equal(t, clk.now().Add(tc.ttl), got.ExpiresAt,
					"expiry should be CreatedAt + severity TTL")
			}
		})
	}
}

func TestAddWithTTL_HonorsExplicitDuration(t *testing.T) {
	// AddWithTTL is the escape hatch for callers whose toast lifetime is
	// bound to an external timer (e.g. the Ctrl+C exit window). It must
	// override the severity default so a short-lived hint can't outlive
	// the state it describes.
	clk := newClock()
	const customTTL = 1500 * time.Millisecond
	m := NewWithClock(clk.now).AddWithTTL("hint", SeverityInfo, customTTL)
	require.Equal(t, 1, m.Count())

	got := m.Toasts()[0]
	assert.Equal(t, clk.now().Add(customTTL), got.ExpiresAt,
		"AddWithTTL must use the supplied duration, not the severity default")

	// A non-positive TTL falls through to "persistent" so callers can opt
	// out of auto-dismissal without flipping severity.
	persistent := NewWithClock(clk.now).AddWithTTL("sticky", SeverityInfo, 0)
	assert.True(t, persistent.Toasts()[0].ExpiresAt.IsZero(),
		"AddWithTTL(_, _, 0) must produce a persistent toast")
}

func TestAdd_CapsVisibleStack(t *testing.T) {
	// Add more than maxVisible entries and confirm only the latest survive.
	// This guards against unbounded memory growth when a noisy pipeline
	// floods the stack faster than the tick can prune it.
	clk := newClock()
	m := NewWithClock(clk.now)
	for range maxVisible + 3 {
		m = m.Add("msg", SeverityInfo)
	}
	assert.Equal(t, maxVisible, m.Count(),
		"stack must be trimmed to maxVisible when the cap is exceeded")
}

func TestUpdate_PrunesExpiredToasts(t *testing.T) {
	// Wall-clock invariant: a Toast with ExpiresAt in the past should be
	// dropped on the next TickMsg. Persistent toasts (Critical) must be
	// retained regardless of elapsed time.
	clk := newClock()
	m := NewWithClock(clk.now).
		Add("info", SeverityInfo).        // 10s TTL
		Add("error", SeverityError).      // 30s TTL
		Add("critical", SeverityCritical) // persistent
	require.Equal(t, 3, m.Count())

	// Advance past the Info TTL but before the Error TTL. Only Info should drop.
	clk.advance(15 * time.Second)
	m, _ = m.Update(TickMsg{Time: clk.now()})
	require.Equal(t, 2, m.Count(), "info should expire after 15s; error+critical remain")
	messages := []string{m.Toasts()[0].Message, m.Toasts()[1].Message}
	assert.ElementsMatch(t, []string{"error", "critical"}, messages)

	// Advance past the Error TTL. Only Critical should remain.
	clk.advance(20 * time.Second)
	m, _ = m.Update(TickMsg{Time: clk.now()})
	require.Equal(t, 1, m.Count(), "only the persistent critical toast should survive")
	assert.Equal(t, "critical", m.Toasts()[0].Message)
}

func TestUpdate_TickReschedules(t *testing.T) {
	// The Update handler must emit a follow-up TickCmd so the expiration
	// loop keeps running for the TUI lifetime. Without this, a single
	// WindowSizeMsg could stall the tick and toasts would never dismiss.
	m := New()
	_, cmd := m.Update(TickMsg{Time: time.Now()})
	assert.NotNil(t, cmd, "Update(TickMsg) must return a command to re-arm the tick")
}

func TestView_EmptyWhenNoToasts(t *testing.T) {
	m := New()
	assert.Equal(t, "", m.View(),
		"View must return an empty string when the stack is empty so callers can compose unconditionally")
}

func TestView_RendersAllActiveToasts(t *testing.T) {
	// Render must include every live toast's message. We strip ANSI so
	// color codes don't obscure the visible text — the styling itself is
	// validated by the severity-style mapping test below.
	style.Init()
	clk := newClock()
	m := NewWithClock(clk.now).
		Add("stage started", SeverityInfo).
		Add("low disk", SeverityWarning).
		Add("stage failed", SeverityError)

	view := ansi.Strip(m.View())
	assert.Contains(t, view, "stage started")
	assert.Contains(t, view, "low disk")
	assert.Contains(t, view, "stage failed")
}

func TestPlaceToasts_AnchorsBottomRight(t *testing.T) {
	// The overlay must land at the bottom-right with a 1-column margin.
	// This pins the anchoring contract so a future refactor can't silently
	// flip to a different corner.
	bg := strings.Join([]string{
		"aaaaaaaaaaaaaaaa",
		"aaaaaaaaaaaaaaaa",
		"aaaaaaaaaaaaaaaa",
		"aaaaaaaaaaaaaaaa",
	}, "\n")
	fg := "TOAST"

	out := PlaceToasts(bg, fg, 16, 4)
	lines := strings.Split(out, "\n")
	require.Len(t, lines, 4)

	// The bottom row should contain the toast; earlier rows should be
	// unchanged. We don't assert the exact column so minor changes to the
	// margin don't churn this test — just that the toast appears on the
	// last row and not on earlier rows.
	assert.NotContains(t, lines[0], "TOAST", "top row should be background-only")
	assert.NotContains(t, lines[1], "TOAST")
	assert.NotContains(t, lines[2], "TOAST")
	assert.Contains(t, lines[3], "TOAST", "toast must land on the bottom row")

	// Right-anchored: the toast should sit closer to the right edge than
	// the left. Find the toast's start column and require it to be past
	// the horizontal midpoint.
	row := ansi.Strip(lines[3])
	idx := strings.Index(row, "TOAST")
	require.GreaterOrEqual(t, idx, 0)
	assert.Greater(t, idx, len(row)/2,
		"toast should be right-anchored — start index must be past the midpoint")
}

func TestPlaceToasts_EmptyForegroundLeavesBackground(t *testing.T) {
	// An empty toast string must leave the background untouched. This is
	// the common case (no active toasts) and pinning it keeps callers
	// from guarding on Count() at every render site.
	bg := "line one\nline two"
	out := PlaceToasts(bg, "", 10, 2)
	assert.Equal(t, bg, out)
}
