package chat

import (
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// enterKey builds a tea.KeyPressMsg for the Enter key.
func enterKey() tea.KeyPressMsg {
	return tea.KeyPressMsg{Code: tea.KeyEnter}
}

func TestUpdate_RunCommand(t *testing.T) {
	m := New()
	m.textarea.SetValue("/run test-ticket")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd, "should return a command for /run")
	msg := cmd()
	runMsg, ok := msg.(RunCommandMsg)
	require.True(t, ok, "cmd should produce a RunCommandMsg, got %T", msg)
	assert.Equal(t, "test-ticket", runMsg.TicketID)

	// The user's input should appear in messages.
	require.NotEmpty(t, m.messages)
	assert.Equal(t, "/run test-ticket", m.messages[0].Content)
	assert.Equal(t, "user", m.messages[0].Role)
}

func TestUpdate_RunCommandNoArgs(t *testing.T) {
	m := New()
	m.textarea.SetValue("/run")

	m, cmd := m.Update(enterKey())

	assert.Nil(t, cmd, "should not return a command for /run without args")

	// Should have user message and system usage message.
	require.Len(t, m.messages, 2)
	assert.Equal(t, "user", m.messages[0].Role)
	assert.Equal(t, "/run", m.messages[0].Content)
	assert.Equal(t, "system", m.messages[1].Role)
	assert.Contains(t, m.messages[1].Content, "usage: /run")
}

func TestUpdate_UnknownCommand(t *testing.T) {
	m := New()
	m.textarea.SetValue("/foo")

	m, cmd := m.Update(enterKey())

	assert.Nil(t, cmd, "should not return a command for unknown slash command")

	require.Len(t, m.messages, 2)
	assert.Equal(t, "user", m.messages[0].Role)
	assert.Equal(t, "/foo", m.messages[0].Content)
	assert.Equal(t, "system", m.messages[1].Role)
	assert.Contains(t, m.messages[1].Content, "unknown command: /foo")
}

func TestUpdate_NormalInput(t *testing.T) {
	m := New()
	m.textarea.SetValue("hello world")

	m, cmd := m.Update(enterKey())

	assert.Nil(t, cmd, "normal input should not produce a command")

	require.Len(t, m.messages, 1)
	assert.Equal(t, "user", m.messages[0].Role)
	assert.Equal(t, "hello world", m.messages[0].Content)
}
