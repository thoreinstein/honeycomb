package tui

import (
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/config"
	"github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui/overlay"
)

// ctrlLKey returns a tea.KeyPressMsg shaped like what bubbletea v2 actually
// emits for Ctrl+L on a typical terminal — Mod carries ModCtrl and Code
// carries the lowercase letter. The defensive matcher in Update branches on
// Mod/Code as well as String(), so this is the realistic production shape
// rather than the synthetic Text-populated form the earlier tests used.
func ctrlLKey() tea.KeyPressMsg { return tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'l'} }

// ctrlSKey mirrors ctrlLKey for Ctrl+S — realistic Mod+Code production shape.
func ctrlSKey() tea.KeyPressMsg { return tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 's'} }

// ctrlLRawKey returns a tea.KeyPressMsg shaped like what some transport paths
// emit — the raw ASCII control byte (0x0c for Ctrl+L) in Code with neither
// Mod nor Text set. The matcher's raw-byte branch catches this shape; the
// String() and Mod+Code branches both miss it.
func ctrlLRawKey() tea.KeyPressMsg { return tea.KeyPressMsg{Code: 0x0c} }

// ctrlSRawKey returns the raw-byte shape for Ctrl+S (0x13). Same rationale
// as ctrlLRawKey.
func ctrlSRawKey() tea.KeyPressMsg { return tea.KeyPressMsg{Code: 0x13} }

// ctrlLStringKey returns a tea.KeyPressMsg whose Text field is populated with
// the literal "ctrl+l" — a synthetic shape that only the matcher's String()
// branch recognizes, since Mod and Code are both zero.
func ctrlLStringKey() tea.KeyPressMsg { return tea.KeyPressMsg{Text: "ctrl+l"} }

// ctrlSStringKey mirrors ctrlLStringKey for Ctrl+S.
func ctrlSStringKey() tea.KeyPressMsg { return tea.KeyPressMsg{Text: "ctrl+s"} }

// ctrlYKey returns the realistic production shape for Ctrl+Y — the history
// overlay's root-level keybinding. Parallel to ctrlLKey / ctrlSKey; covers
// the Mod+Code branch of isCtrlKey.
func ctrlYKey() tea.KeyPressMsg { return tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'y'} }

// ctrlYRawKey returns the raw-byte shape for Ctrl+Y. 0x19 is ASCII EM (End
// of Medium). Unlike 0x08 (BS, which doubles as backspace on some
// terminals), 0x19 is not emitted by any ordinary key — binding this raw
// byte is safe because no non-Ctrl+Y keystroke produces it.
func ctrlYRawKey() tea.KeyPressMsg { return tea.KeyPressMsg{Code: 0x19} }

// ctrlYStringKey returns the synthetic Text-populated shape for Ctrl+Y —
// exercises the matcher's String() branch in isolation.
func ctrlYStringKey() tea.KeyPressMsg { return tea.KeyPressMsg{Text: "ctrl+y"} }

// newTestSubstrateManager returns a substrate.Manager with minimal config —
// enough for Ctrl+S tests that only need a non-nil manager pointer to satisfy
// Update's nil-guard. The returned manager is not started, and no network or
// subprocess work is performed.
func newTestSubstrateManager(t *testing.T) *substrate.Manager {
	t.Helper()
	return substrate.NewManager(&config.Config{DataDir: t.TempDir()})
}

func TestCtrlL_Repro(t *testing.T) {
	ring := log.NewRingHandler(nil, 100)
	m := NewWithDeps(ring, nil, nil, nil, nil, "", nil)
	m = sizeModel(m)

	// Precondition: no overlay.
	assert.Nil(t, m.overlay)

	next, _ := m.Update(ctrlLKey())
	nm := next.(Model)

	assert.NotNil(t, nm.overlay, "overlay should be set after Ctrl+L")
	_, ok := nm.overlay.(*overlay.LogsModel)
	assert.True(t, ok, "overlay should be a *overlay.LogsModel")
}

func TestCtrlL_NilRing(t *testing.T) {
	m := NewWithDeps(nil, nil, nil, nil, nil, "", nil)
	m = sizeModel(m)

	next, _ := m.Update(ctrlLKey())
	nm := next.(Model)

	assert.Nil(t, nm.overlay, "overlay should NOT be set if ring is nil")
}

// TestCtrlL_UpdatePersistence verifies that the logs overlay survives a
// subsequent Update cycle (e.g. the periodic LogsTickMsg that refreshes
// content) with its pointer identity intact. Without this guarantee the
// overlay appears and then either vanishes or gets replaced on every tick —
// a regression where updateOverlay failed to write the updated sub-model
// value back through the existing heap pointer.
func TestCtrlL_UpdatePersistence(t *testing.T) {
	ring := log.NewRingHandler(nil, 100)
	m := NewWithDeps(ring, nil, nil, nil, nil, "", nil)
	m = sizeModel(m)

	next, _ := m.Update(ctrlLKey())
	nm := next.(Model)
	require.NotNil(t, nm.overlay, "precondition: Ctrl+L must open the overlay")
	before, ok := nm.overlay.(*overlay.LogsModel)
	require.True(t, ok, "precondition: overlay must be a *overlay.LogsModel")

	// Forward a LogsTickMsg — this is what the overlay's own Init() cmd
	// dispatches periodically to refresh content. The root model must
	// route it into the overlay and keep the overlay alive.
	next2, _ := nm.Update(overlay.LogsTickMsg{})
	nm2 := next2.(Model)

	require.NotNil(t, nm2.overlay,
		"overlay must persist across a LogsTickMsg — tick must not dismiss the overlay")
	after, ok := nm2.overlay.(*overlay.LogsModel)
	require.True(t, ok,
		"overlay must remain a *overlay.LogsModel after a tick — updateOverlay must preserve the concrete type")
	assert.Same(t, before, after,
		"overlay pointer identity must be stable across a tick — updateOverlay must write the updated value back through the existing heap pointer, not allocate a new one")
}

// TestCtrlL_ResizePersistence verifies that a redundant WindowSizeMsg (same
// dimensions as the current terminal size) does NOT dismiss an open logs
// overlay. Terminals emit WindowSizeMsg unconditionally at startup and on
// every SIGWINCH; dismissing the overlay on a no-op resize makes Ctrl+L
// appear to flicker closed on its own.
func TestCtrlL_ResizePersistence(t *testing.T) {
	ring := log.NewRingHandler(nil, 100)
	m := NewWithDeps(ring, nil, nil, nil, nil, "", nil)
	m = sizeModel(m)

	next, _ := m.Update(ctrlLKey())
	nm := next.(Model)
	require.NotNil(t, nm.overlay, "precondition: Ctrl+L must open the overlay")

	// Same dimensions sizeModel used — this is a no-op resize.
	next2, _ := nm.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	nm2 := next2.(Model)

	require.NotNil(t, nm2.overlay,
		"redundant WindowSizeMsg (same dimensions) must not dismiss the overlay")
	_, ok := nm2.overlay.(*overlay.LogsModel)
	assert.True(t, ok,
		"overlay must remain a *overlay.LogsModel after a redundant resize")
}

// TestCtrlL_ActualResizeStillDismisses documents the intended behaviour for a
// real resize: if the terminal dimensions actually change, the overlay is
// dismissed because its panel size is now stale. The user can reopen with
// Ctrl+L at the new size.
func TestCtrlL_ActualResizeStillDismisses(t *testing.T) {
	ring := log.NewRingHandler(nil, 100)
	m := NewWithDeps(ring, nil, nil, nil, nil, "", nil)
	m = sizeModel(m)

	next, _ := m.Update(ctrlLKey())
	nm := next.(Model)
	require.NotNil(t, nm.overlay, "precondition: Ctrl+L must open the overlay")

	// Different dimensions — this is a real resize, so the overlay should
	// be dismissed so it can be reopened sized for the new terminal.
	next2, _ := nm.Update(tea.WindowSizeMsg{Width: 80, Height: 24})
	nm2 := next2.(Model)

	assert.Nil(t, nm2.overlay,
		"a real resize (different dimensions) must dismiss the overlay so it can be reopened at the new size")
}

// TestCtrlL_MatcherBranches exercises each of isCtrlKey's three branches
// independently by constructing tea.KeyPressMsg shapes that only one branch
// can recognize. This proves the matcher isn't secretly collapsing to a
// single-field check — every transport variant (String(), Mod+Code, raw
// byte) must independently trigger the logs overlay.
func TestCtrlL_MatcherBranches(t *testing.T) {
	tests := []struct {
		name   string
		key    tea.KeyPressMsg
		branch string
	}{
		{
			name:   "string branch",
			key:    ctrlLStringKey(),
			branch: `msg.String() == "ctrl+l" via Text field`,
		},
		{
			name:   "modifier branch",
			key:    ctrlLKey(),
			branch: `msg.Mod == tea.ModCtrl && msg.Code == 'l' (no extra modifiers)`,
		},
		{
			name:   "raw-byte branch",
			key:    ctrlLRawKey(),
			branch: `msg.Code == 0x0c (no Mod, no Text)`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ring := log.NewRingHandler(nil, 100)
			m := NewWithDeps(ring, nil, nil, nil, nil, "", nil)
			m = sizeModel(m)

			next, _ := m.Update(tc.key)
			nm := next.(Model)

			require.NotNil(t, nm.overlay,
				"overlay should open via %s", tc.branch)
			_, ok := nm.overlay.(*overlay.LogsModel)
			assert.True(t, ok,
				"overlay should be *overlay.LogsModel (branch: %s)", tc.branch)
		})
	}
}

// TestCtrlS_MatcherBranches mirrors TestCtrlL_MatcherBranches for Ctrl+S.
// Ctrl+S opens the status overlay, which requires a non-nil substrate
// manager — we pass a minimally-configured one since the test only cares
// that the overlay model is installed, not that a real status fetch runs.
func TestCtrlS_MatcherBranches(t *testing.T) {
	tests := []struct {
		name   string
		key    tea.KeyPressMsg
		branch string
	}{
		{
			name:   "string branch",
			key:    ctrlSStringKey(),
			branch: `msg.String() == "ctrl+s" via Text field`,
		},
		{
			name:   "modifier branch",
			key:    ctrlSKey(),
			branch: `msg.Mod == tea.ModCtrl && msg.Code == 's' (no extra modifiers)`,
		},
		{
			name:   "raw-byte branch",
			key:    ctrlSRawKey(),
			branch: `msg.Code == 0x13 (no Mod, no Text)`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newTestSubstrateManager(t)
			m := NewWithDeps(nil, mgr, nil, nil, nil, "", nil)
			m = sizeModel(m)

			next, _ := m.Update(tc.key)
			nm := next.(Model)

			require.NotNil(t, nm.overlay,
				"overlay should open via %s", tc.branch)
			_, ok := nm.overlay.(*overlay.StatusModel)
			assert.True(t, ok,
				"overlay should be *overlay.StatusModel (branch: %s)", tc.branch)
		})
	}
}

// TestCtrlS_NilManager confirms Ctrl+S is a no-op when no substrate manager
// is configured, matching the existing Ctrl+L+nil-ring behaviour. This
// guards the matcher's nil-guard path for all three transport shapes.
func TestCtrlS_NilManager(t *testing.T) {
	tests := []struct {
		name string
		key  tea.KeyPressMsg
	}{
		{"string branch", ctrlSStringKey()},
		{"modifier branch", ctrlSKey()},
		{"raw-byte branch", ctrlSRawKey()},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewWithDeps(nil, nil, nil, nil, nil, "", nil)
			m = sizeModel(m)

			next, _ := m.Update(tc.key)
			nm := next.(Model)

			assert.Nil(t, nm.overlay,
				"overlay should NOT be set if substrate manager is nil")
		})
	}
}

// TestIsCtrlKey_RejectsModifiedCombos pins down the matcher contract: only
// the bare Ctrl+<letter> chord matches. Ctrl+Shift+<letter> and
// Ctrl+Alt+<letter> must NOT match the plain combo — they're distinct
// keystrokes that users expect to bind to different actions. A regression
// here silently hijacks Ctrl+Shift+C (common "copy in terminal") into the
// quit path and Ctrl+Shift+L / Ctrl+Alt+S into overlay toggles.
//
// This test exercises isCtrlKey directly — decoupled from Model.Update —
// so any future refactor of the call sites still has to preserve matcher
// strictness.
func TestIsCtrlKey_RejectsModifiedCombos(t *testing.T) {
	tests := []struct {
		name    string
		msg     tea.KeyPressMsg
		letter  rune
		rawCode rune
		str     string
		want    bool
	}{
		// Positive cases — bare Ctrl+<letter> through each branch.
		{"bare ctrl+l via Mod+Code", tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'l'}, 'l', 0x0c, "ctrl+l", true},
		{"bare ctrl+l via raw byte", tea.KeyPressMsg{Code: 0x0c}, 'l', 0x0c, "ctrl+l", true},
		{"bare ctrl+l via Text", tea.KeyPressMsg{Text: "ctrl+l"}, 'l', 0x0c, "ctrl+l", true},
		{"bare ctrl+s via Mod+Code", tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 's'}, 's', 0x13, "ctrl+s", true},
		{"bare ctrl+c via Mod+Code", tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'}, 'c', 0x03, "ctrl+c", true},

		// Negative cases — Ctrl+Shift+<letter>. Keystroke() stringifies
		// these as "ctrl+shift+l" etc. (ultraviolet key.go:414-422), so
		// the String() branch rejects them. The Mod+Code branch must use
		// strict equality (Mod == ModCtrl) — Contains(ModCtrl) would
		// return true for Mod == ModCtrl|ModShift and wrongly accept.
		{"ctrl+shift+l rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModShift, Code: 'l'}, 'l', 0x0c, "ctrl+l", false},
		{"ctrl+shift+s rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModShift, Code: 's'}, 's', 0x13, "ctrl+s", false},
		{"ctrl+shift+c rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModShift, Code: 'c'}, 'c', 0x03, "ctrl+c", false},

		// Negative cases — Ctrl+Alt+<letter>. Same rationale.
		{"ctrl+alt+l rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModAlt, Code: 'l'}, 'l', 0x0c, "ctrl+l", false},
		{"ctrl+alt+s rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModAlt, Code: 's'}, 's', 0x13, "ctrl+s", false},
		{"ctrl+alt+c rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModAlt, Code: 'c'}, 'c', 0x03, "ctrl+c", false},

		// Negative case — Ctrl+Meta+<letter>. Covers the full set of
		// extra-modifier combos Keystroke() can emit.
		{"ctrl+meta+l rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModMeta, Code: 'l'}, 'l', 0x0c, "ctrl+l", false},

		// Negative case — raw control byte with an extra modifier flag.
		// The raw-byte branch requires Mod == 0; if some transport sends
		// {Mod: ModShift, Code: 0x0c}, we do NOT want to treat it as
		// plain Ctrl+L.
		{"raw byte with ModShift rejects", tea.KeyPressMsg{Mod: tea.ModShift, Code: 0x0c}, 'l', 0x0c, "ctrl+l", false},

		// Negative case — unrelated key (lowercase 'l' with no Ctrl).
		{"plain letter rejects", tea.KeyPressMsg{Code: 'l'}, 'l', 0x0c, "ctrl+l", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := isCtrlKey(tc.msg, tc.letter, tc.rawCode, tc.str)
			assert.Equal(t, tc.want, got,
				"isCtrlKey(%#v, %q, 0x%02x, %q) = %v, want %v",
				tc.msg, tc.letter, tc.rawCode, tc.str, got, tc.want)
		})
	}
}

// TestCtrlL_ModifiedCombosDoNotOpenOverlay verifies the behavioural
// consequence of matcher strictness at the Update layer: pressing
// Ctrl+Shift+L or Ctrl+Alt+L must NOT open the logs overlay. Without
// this test, a regression that loosened the modifier branch back to
// Contains would ship green because the positive tests still pass.
func TestCtrlL_ModifiedCombosDoNotOpenOverlay(t *testing.T) {
	tests := []struct {
		name string
		key  tea.KeyPressMsg
	}{
		{"ctrl+shift+l", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModShift, Code: 'l'}},
		{"ctrl+alt+l", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModAlt, Code: 'l'}},
		{"ctrl+meta+l", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModMeta, Code: 'l'}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ring := log.NewRingHandler(nil, 100)
			m := NewWithDeps(ring, nil, nil, nil, nil, "", nil)
			m = sizeModel(m)

			next, _ := m.Update(tc.key)
			nm := next.(Model)

			assert.Nil(t, nm.overlay,
				"overlay must NOT be set for %s — only bare Ctrl+L opens the logs overlay", tc.name)
		})
	}
}

// TestCtrlS_ModifiedCombosDoNotOpenOverlay mirrors the Ctrl+L negative
// test for the status overlay.
func TestCtrlS_ModifiedCombosDoNotOpenOverlay(t *testing.T) {
	tests := []struct {
		name string
		key  tea.KeyPressMsg
	}{
		{"ctrl+shift+s", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModShift, Code: 's'}},
		{"ctrl+alt+s", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModAlt, Code: 's'}},
		{"ctrl+meta+s", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModMeta, Code: 's'}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newTestSubstrateManager(t)
			m := NewWithDeps(nil, mgr, nil, nil, nil, "", nil)
			m = sizeModel(m)

			next, _ := m.Update(tc.key)
			nm := next.(Model)

			assert.Nil(t, nm.overlay,
				"overlay must NOT be set for %s — only bare Ctrl+S opens the status overlay", tc.name)
		})
	}
}

// TestCtrlC_QuitBehaviour covers the double-tap quit requirement.
// A single Ctrl+C must NOT quit; it initiates the exit window. A second
// Ctrl+C within the window must trigger tea.Quit.
func TestCtrlC_QuitBehaviour(t *testing.T) {
	tests := []struct {
		name     string
		key      tea.KeyPressMsg
		wantQuit bool // whether TWO consecutive presses should quit
	}{
		{"bare ctrl+c quits (Mod+Code)", tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'c'}, true},
		{"bare ctrl+c quits (raw byte)", tea.KeyPressMsg{Code: 0x03}, true},
		{"bare ctrl+c quits (Text)", tea.KeyPressMsg{Text: "ctrl+c"}, true},
		{"ctrl+shift+c does NOT quit", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModShift, Code: 'c'}, false},
		{"ctrl+alt+c does NOT quit", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModAlt, Code: 'c'}, false},
		{"ctrl+meta+c does NOT quit", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModMeta, Code: 'c'}, false},
		{"plain 'c' does NOT quit", tea.KeyPressMsg{Code: 'c'}, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewWithDeps(nil, nil, nil, nil, nil, "", nil)
			m = sizeModel(m)

			// First press: must never quit (it either clears input or starts window)
			next, cmd := m.Update(tc.key)
			if cmd != nil {
				_, isQuit := cmd().(tea.QuitMsg)
				assert.False(t, isQuit, "first press of %s must NOT quit", tc.name)
			}

			// Second press: must quit if it's a bare Ctrl+C
			_, cmd = next.Update(tc.key)

			gotQuit := false
			if cmd != nil {
				if _, ok := cmd().(tea.QuitMsg); ok {
					gotQuit = true
				}
			}
			assert.Equal(t, tc.wantQuit, gotQuit,
				"quit behaviour mismatch for %s on second press: wantQuit=%v gotQuit=%v",
				tc.name, tc.wantQuit, gotQuit)
		})
	}
}

// TestCtrlY_MatcherBranches mirrors TestCtrlL_MatcherBranches for Ctrl+Y.
// Ctrl+Y opens the history overlay, which requires a non-nil broker.RunStore
// so the overlay's FetchHistoryCmd has a backing store to list from — we
// pass a NoopRunStore since the test only cares that the overlay model is
// installed, not that a real fetch runs.
func TestCtrlY_MatcherBranches(t *testing.T) {
	tests := []struct {
		name   string
		key    tea.KeyPressMsg
		branch string
	}{
		{
			name:   "string branch",
			key:    ctrlYStringKey(),
			branch: `msg.String() == "ctrl+y" via Text field`,
		},
		{
			name:   "modifier branch",
			key:    ctrlYKey(),
			branch: `msg.Mod == tea.ModCtrl && msg.Code == 'y' (no extra modifiers)`,
		},
		{
			name:   "raw-byte branch",
			key:    ctrlYRawKey(),
			branch: `msg.Code == 0x19 (no Mod, no Text)`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewWithDeps(nil, nil, nil, nil, nil, "", &broker.NoopRunStore{})
			m = sizeModel(m)

			next, _ := m.Update(tc.key)
			nm := next.(Model)

			require.NotNil(t, nm.overlay,
				"overlay should open via %s", tc.branch)
			_, ok := nm.overlay.(*overlay.HistoryModel)
			assert.True(t, ok,
				"overlay should be *overlay.HistoryModel (branch: %s)", tc.branch)
		})
	}
}

// TestCtrlY_NilRunStore confirms Ctrl+Y is a no-op when no run store is
// configured, matching the Ctrl+L+nil-ring and Ctrl+S+nil-manager patterns.
// Covers all three matcher shapes so the nil-guard is enforced on every
// transport path, not just the one a particular terminal happens to send.
func TestCtrlY_NilRunStore(t *testing.T) {
	tests := []struct {
		name string
		key  tea.KeyPressMsg
	}{
		{"string branch", ctrlYStringKey()},
		{"modifier branch", ctrlYKey()},
		{"raw-byte branch", ctrlYRawKey()},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewWithDeps(nil, nil, nil, nil, nil, "", nil)
			m = sizeModel(m)

			next, _ := m.Update(tc.key)
			nm := next.(Model)

			assert.Nil(t, nm.overlay,
				"overlay should NOT be set if run store is nil")
		})
	}
}

// TestCtrlY_ModifiedCombosDoNotOpenOverlay mirrors the Ctrl+L / Ctrl+S
// modifier-strictness negatives for Ctrl+Y. Ctrl+Shift+Y, Ctrl+Alt+Y, and
// Ctrl+Meta+Y are distinct chords users may bind to different actions
// (terminal copy, window manager shortcuts). Any of them silently opening
// the history overlay would be a regression — guard it explicitly.
func TestCtrlY_ModifiedCombosDoNotOpenOverlay(t *testing.T) {
	tests := []struct {
		name string
		key  tea.KeyPressMsg
	}{
		{"ctrl+shift+y", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModShift, Code: 'y'}},
		{"ctrl+alt+y", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModAlt, Code: 'y'}},
		{"ctrl+meta+y", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModMeta, Code: 'y'}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := NewWithDeps(nil, nil, nil, nil, nil, "", &broker.NoopRunStore{})
			m = sizeModel(m)

			next, _ := m.Update(tc.key)
			nm := next.(Model)

			assert.Nil(t, nm.overlay,
				"overlay must NOT be set for %s — only bare Ctrl+Y opens the history overlay", tc.name)
		})
	}
}

// TestBackspaceDoesNotOpenHistoryOverlay is the regression test for the
// Ctrl+H / Backspace collision that motivated choosing Ctrl+Y over Ctrl+H.
//
// Context: ASCII BS (0x08) is what Ctrl+H sends. It is ALSO what terminals
// configured in "backspace sends BS" mode (xterm's default on some Unixes,
// some tmux configs) send for the Backspace key. The ultraviolet decoder
// then normalizes raw BS back to {Code: 'h', Mod: ModCtrl} (see
// decoder.go:1133-1134) — at which point Backspace and Ctrl+H are
// indistinguishable at the application layer.
//
// This test pins down the invariant that none of the event shapes an
// ordinary Backspace keypress can produce — raw BS (0x08), raw DEL (0x7F),
// or the decoder-normalized KeyBackspace event — opens the history
// overlay. The raw-BS case is especially important: the previous Ctrl+H
// implementation bound raw 0x08 directly, so a Backspace that bypassed
// the decoder (some Windows / legacy transport paths) hijacked backspace
// into an overlay-open. The Ctrl+Y binding has no such collision because
// 0x19 (EM) is not emitted by any ordinary key.
func TestBackspaceDoesNotOpenHistoryOverlay(t *testing.T) {
	tests := []struct {
		name string
		key  tea.KeyPressMsg
		why  string
	}{
		{
			name: "raw BS byte (0x08)",
			key:  tea.KeyPressMsg{Code: 0x08},
			why:  "raw BS is what backspace emits on terminals in backspace-sends-BS mode",
		},
		{
			name: "raw DEL byte (0x7F)",
			key:  tea.KeyPressMsg{Code: 0x7f},
			why:  "raw DEL is what backspace emits on modern terminals (VT220 convention)",
		},
		{
			name: "decoder-normalized KeyBackspace",
			key:  tea.KeyPressMsg{Code: 0x7f, Text: "backspace"},
			why:  "what ultraviolet produces after normalizing DEL input",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Use a real RunStore so the only thing preventing the overlay
			// from opening is the matcher itself — not a nil-guard. If
			// Ctrl+Y accidentally ever matches on a backspace shape, this
			// test catches it regardless of store configuration.
			m := NewWithDeps(nil, nil, nil, nil, nil, "", &broker.NoopRunStore{})
			m = sizeModel(m)

			next, _ := m.Update(tc.key)
			nm := next.(Model)

			assert.Nil(t, nm.overlay,
				"backspace-like input (%s: %s) must NOT open the history overlay",
				tc.name, tc.why)
		})
	}
}

// TestIsCtrlKey_CtrlYCoverage extends TestIsCtrlKey_RejectsModifiedCombos
// with the Ctrl+Y cases, and adds an explicit negative for raw 0x08 under
// the Ctrl+Y matcher call. The latter pins down that Ctrl+Y cannot be
// triggered by a backspace-shaped event even if something changed the
// matcher to accept broader Code values.
func TestIsCtrlKey_CtrlYCoverage(t *testing.T) {
	tests := []struct {
		name    string
		msg     tea.KeyPressMsg
		letter  rune
		rawCode rune
		str     string
		want    bool
	}{
		// Positive cases — bare Ctrl+Y through each branch.
		{"bare ctrl+y via Mod+Code", tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'y'}, 'y', 0x19, "ctrl+y", true},
		{"bare ctrl+y via raw byte", tea.KeyPressMsg{Code: 0x19}, 'y', 0x19, "ctrl+y", true},
		{"bare ctrl+y via Text", tea.KeyPressMsg{Text: "ctrl+y"}, 'y', 0x19, "ctrl+y", true},

		// Modifier-strictness negatives for Ctrl+Y.
		{"ctrl+shift+y rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModShift, Code: 'y'}, 'y', 0x19, "ctrl+y", false},
		{"ctrl+alt+y rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModAlt, Code: 'y'}, 'y', 0x19, "ctrl+y", false},
		{"ctrl+meta+y rejects", tea.KeyPressMsg{Mod: tea.ModCtrl | tea.ModMeta, Code: 'y'}, 'y', 0x19, "ctrl+y", false},

		// Backspace-shape negatives under the Ctrl+Y matcher. None of
		// these should ever match — raw 0x08 (BS) and raw 0x7F (DEL)
		// are the byte codes ordinary backspace produces, and neither
		// shares the 0x19 rawCode the Ctrl+Y matcher is looking for.
		{"raw BS (0x08) rejects", tea.KeyPressMsg{Code: 0x08}, 'y', 0x19, "ctrl+y", false},
		{"raw DEL (0x7F) rejects", tea.KeyPressMsg{Code: 0x7f}, 'y', 0x19, "ctrl+y", false},

		// Plain 'y' (no modifier) must not match Ctrl+Y — a user
		// typing the letter y in chat input would otherwise open the
		// overlay.
		{"plain 'y' rejects", tea.KeyPressMsg{Code: 'y'}, 'y', 0x19, "ctrl+y", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := isCtrlKey(tc.msg, tc.letter, tc.rawCode, tc.str)
			assert.Equal(t, tc.want, got,
				"isCtrlKey(%#v, %q, 0x%02x, %q) = %v, want %v",
				tc.msg, tc.letter, tc.rawCode, tc.str, got, tc.want)
		})
	}
}
