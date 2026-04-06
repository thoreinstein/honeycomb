package overlay

import (
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/substrate"
)

func TestStatusModel_NewDefaults(t *testing.T) {
	m := NewStatus(80, 24)

	view := m.View()
	assert.Contains(t, view, "Loading", "initial view should show Loading")
}

func TestStatusModel_StatusFetchedPopulates(t *testing.T) {
	m := NewStatus(80, 24)

	services := []substrate.ServiceStatus{
		{Name: "dolt", Healthy: true, Error: ""},
		{Name: "ngircd", Healthy: true, Error: ""},
		{Name: "leafnode", Healthy: false, Error: "connection refused"},
	}

	m, _ = m.Update(StatusFetchedMsg{Services: services})

	view := m.View()
	assert.Contains(t, view, "dolt", "view should contain dolt service name")
	assert.Contains(t, view, "ngircd", "view should contain ngircd service name")
	assert.Contains(t, view, "leafnode", "view should contain leafnode service name")
	assert.Contains(t, view, "✓", "healthy services should show checkmark")
	assert.Contains(t, view, "✗", "unhealthy services should show X mark")
	assert.Contains(t, view, "connection refused", "unhealthy service error should be visible")
}

func TestStatusModel_TaskInfo(t *testing.T) {
	m := NewStatus(80, 24)
	m = m.SetTaskInfo("implement running")

	services := []substrate.ServiceStatus{
		{Name: "dolt", Healthy: true},
	}
	m, _ = m.Update(StatusFetchedMsg{Services: services})

	view := m.View()
	assert.Contains(t, view, "implement running", "view should contain task info")
}

func TestStatusModel_EscDismisses(t *testing.T) {
	m := NewStatus(80, 24)

	_, cmd := m.Update(specialKey(tea.KeyEscape))

	require.NotNil(t, cmd, "esc should produce a command")
	msg := cmd()
	assert.IsType(t, OverlayDismissMsg{}, msg, "command should produce OverlayDismissMsg")
}
