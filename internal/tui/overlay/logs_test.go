package overlay

import (
	"io"
	"log/slog"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	hclog "github.com/theappiary/honeycomb/internal/log"
)

// keyPress builds a tea.KeyPressMsg for a printable character.
func keyPress(char rune) tea.KeyPressMsg {
	return tea.KeyPressMsg{Code: char, Text: string(char)}
}

// specialKey builds a tea.KeyPressMsg for a special key (enter, esc, etc.).
func specialKey(code rune) tea.KeyPressMsg {
	return tea.KeyPressMsg{Code: code}
}

// testRing creates a RingHandler that accepts all levels (including DEBUG).
func testRing(size int) *hclog.RingHandler {
	return hclog.NewRingHandler(
		slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelDebug}),
		size,
	)
}

func TestLogsModel_NewDefaults(t *testing.T) {
	ring := testRing(100)

	m := NewLogs(ring, 80, 24)

	assert.Equal(t, slog.LevelInfo, m.level, "default level should be Info")
	assert.Contains(t, m.View(), "Logs", "View should contain 'Logs'")
}

func TestLogsModel_LevelFilter(t *testing.T) {
	ring := testRing(100)
	logger := slog.New(ring)

	logger.Debug("debug-msg-abc")
	logger.Info("info-msg-def")
	logger.Warn("warn-msg-ghi")
	logger.Error("error-msg-jkl")

	m := NewLogs(ring, 120, 40)

	// Switch to WARN level.
	m, _ = m.Update(keyPress('w'))

	view := m.View()
	assert.NotContains(t, view, "debug-msg-abc", "DEBUG message should be filtered out at WARN level")
	assert.NotContains(t, view, "info-msg-def", "INFO message should be filtered out at WARN level")
	assert.Contains(t, view, "warn-msg-ghi", "WARN message should be visible at WARN level")
	assert.Contains(t, view, "error-msg-jkl", "ERROR message should be visible at WARN level")
}

func TestLogsModel_EscDismisses(t *testing.T) {
	ring := testRing(10)
	m := NewLogs(ring, 80, 24)

	_, cmd := m.Update(specialKey(tea.KeyEscape))

	require.NotNil(t, cmd, "esc should produce a command")
	msg := cmd()
	assert.IsType(t, OverlayDismissMsg{}, msg, "command should produce OverlayDismissMsg")
}

func TestLogsModel_ScrollKeys(t *testing.T) {
	ring := testRing(100)
	logger := slog.New(ring)

	// Add enough lines to make the viewport scrollable.
	for i := range 50 {
		logger.Info("line", "n", i)
	}

	m := NewLogs(ring, 80, 10)

	// Smoke test: sending "j" should not panic or return an error.
	m2, cmd := m.Update(keyPress('j'))
	_ = m2
	_ = cmd
	// If we got here without panic, the delegation works.
}
