package tui

import (
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/tui/overlay"
)

// ctrlLKey returns a tea.KeyPressMsg shaped like what bubbletea v2 actually
// emits for Ctrl+L on a typical terminal — Mod carries ModCtrl and Code
// carries the lowercase letter. The defensive matcher in Update branches on
// Mod/Code as well as String(), so this is the realistic production shape
// rather than the synthetic Text-populated form the earlier tests used.
func ctrlLKey() tea.KeyPressMsg { return tea.KeyPressMsg{Mod: tea.ModCtrl, Code: 'l'} }

func TestCtrlL_Repro(t *testing.T) {
	ring := log.NewRingHandler(nil, 100)
	m := NewWithDeps(ring, nil, nil, nil, "")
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
	m := NewWithDeps(nil, nil, nil, nil, "")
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
	m := NewWithDeps(ring, nil, nil, nil, "")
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
	m := NewWithDeps(ring, nil, nil, nil, "")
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
	m := NewWithDeps(ring, nil, nil, nil, "")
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
