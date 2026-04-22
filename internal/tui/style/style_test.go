package style

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSupportsUTF8(t *testing.T) {
	// setEnv isolates the UTF-8 detection from the caller's environment.
	// t.Setenv both sets the value and restores it at test end. We clear all
	// three variables between cases so each table entry starts from a known
	// baseline.
	tests := []struct {
		name   string
		lcAll  string
		lcType string
		lang   string
		want   bool
	}{
		{
			name: "all empty defaults to UTF-8",
			want: true,
		},
		{
			name:  "LC_ALL advertises UTF-8",
			lcAll: "en_US.UTF-8",
			want:  true,
		},
		{
			name:  "LC_ALL advertises UTF8 without hyphen",
			lcAll: "en_US.utf8",
			want:  true,
		},
		{
			name:  "LC_ALL ascii-only returns false (fallback glyph path)",
			lcAll: "C",
			want:  false,
		},
		{
			name:  "LC_ALL POSIX ascii returns false",
			lcAll: "POSIX",
			want:  false,
		},
		{
			name:   "LC_CTYPE used when LC_ALL empty",
			lcType: "en_US.UTF-8",
			want:   true,
		},
		{
			name:   "LC_CTYPE ascii returns false",
			lcType: "C",
			want:   false,
		},
		{
			name: "LANG used when LC_ALL and LC_CTYPE empty",
			lang: "en_US.UTF-8",
			want: true,
		},
		{
			name: "LANG ascii returns false",
			lang: "C",
			want: false,
		},
		{
			name:  "LC_ALL takes precedence over LC_CTYPE",
			lcAll: "C",
			// LC_CTYPE would say yes but LC_ALL wins.
			lcType: "en_US.UTF-8",
			want:   false,
		},
		{
			name:   "LC_CTYPE takes precedence over LANG",
			lcType: "C",
			lang:   "en_US.UTF-8",
			want:   false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Clear all three; t.Setenv will restore originals at test end.
			t.Setenv("LC_ALL", tc.lcAll)
			t.Setenv("LC_CTYPE", tc.lcType)
			t.Setenv("LANG", tc.lang)

			assert.Equal(t, tc.want, SupportsUTF8())
		})
	}
}

func TestColorToHex(t *testing.T) {
	// Verifies the RGBA→#RRGGBB conversion used by glamour styling. Alpha
	// is discarded by design, so only the color channels are asserted.
	tests := []struct {
		name string
		r    uint8
		g    uint8
		b    uint8
		want string
	}{
		{name: "black", r: 0x00, g: 0x00, b: 0x00, want: "#000000"},
		{name: "white", r: 0xFF, g: 0xFF, b: 0xFF, want: "#FFFFFF"},
		{name: "nord polar-night", r: 0x2E, g: 0x34, b: 0x40, want: "#2E3440"},
		{name: "nord snow-storm", r: 0xEC, g: 0xEF, b: 0xF4, want: "#ECEFF4"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := rgb{r: tc.r, g: tc.g, b: tc.b}
			assert.Equal(t, tc.want, ColorToHex(c))
		})
	}
}

// TestPanelBorderTrioAndOverlay verifies the trio of workspace panel
// borders (focused / normal / dim) and the dedicated overlay border each
// resolve to the theme color they're documented to use. The assertion is
// a render-time behaviour: lipgloss does not expose a typed
// GetBorderForeground on v2 style values, so the test reads the color
// off the theme and compares the hex encodings — matching what callers
// actually see on the wire.
func TestPanelBorderTrioAndOverlay(t *testing.T) {
	Init()
	theme := CurrentTheme()

	// Asserting the styles are non-zero confirms resolveTheme ran and the
	// package-level vars are wired up. The hex comparison against the
	// theme ensures each role maps to the intended semantic color (no
	// accidental cross-wiring between Muted / Subtle / Primary / Highlight).
	assert.Equal(t, ColorToHex(theme.Primary), ColorToHex(PanelFocusedBorderStyle.GetBorderTopForeground()))
	assert.Equal(t, ColorToHex(theme.Muted), ColorToHex(PanelBorderStyle.GetBorderTopForeground()))
	assert.Equal(t, ColorToHex(theme.Subtle), ColorToHex(PanelDimBorderStyle.GetBorderTopForeground()))
	assert.Equal(t, ColorToHex(theme.Highlight), ColorToHex(OverlayBorderStyle.GetBorderTopForeground()))
}

// rgb is a minimal color.Color for testing ColorToHex without pulling in a
// lipgloss color constructor (which depends on terminal detection).
type rgb struct {
	r, g, b uint8
}

func (c rgb) RGBA() (r, g, b, a uint32) {
	// image/color.Color.RGBA returns pre-multiplied alpha values in [0, 0xFFFF].
	// Encode 8-bit components as 16-bit by replicating (e.g. 0x2E → 0x2E2E).
	r = uint32(c.r)<<8 | uint32(c.r)
	g = uint32(c.g)<<8 | uint32(c.g)
	b = uint32(c.b)<<8 | uint32(c.b)
	a = 0xFFFF
	return
}
