package chat

import (
	"fmt"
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

func TestUpdate_PipelineCommand(t *testing.T) {
	m := New()
	m.textarea.SetValue("/pipeline")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd, "should return a command for /pipeline")
	msg := cmd()
	_, ok := msg.(PipelineCommandMsg)
	require.True(t, ok, "cmd should produce a PipelineCommandMsg, got %T", msg)

	// The user's input should appear in messages.
	require.NotEmpty(t, m.messages)
	assert.Equal(t, "/pipeline", m.messages[0].Content)
	assert.Equal(t, "user", m.messages[0].Role)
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

	require.NotNil(t, cmd, "normal input should produce a ChatRequestMsg command")
	msg := cmd()
	chatMsg, ok := msg.(ChatRequestMsg)
	require.True(t, ok, "cmd should produce a ChatRequestMsg, got %T", msg)
	assert.Equal(t, "hello world", chatMsg.Input)

	require.Len(t, m.messages, 1)
	assert.Equal(t, "user", m.messages[0].Role)
	assert.Equal(t, "hello world", m.messages[0].Content)
}

func TestUpdate_NormalInputWithHistory(t *testing.T) {
	m := New()
	m = m.AddMessage(Message{Role: "user", Content: "first"})
	m = m.AddMessage(Message{Role: "coordinator", Content: "response"})
	m = m.AddMessage(Message{Role: "system", Content: "stage started: refine"})
	m.textarea.SetValue("second question")

	m, cmd := m.Update(enterKey())

	require.NotNil(t, cmd)
	msg := cmd()
	chatMsg, ok := msg.(ChatRequestMsg)
	require.True(t, ok)
	assert.Equal(t, "second question", chatMsg.Input)

	// History should include user and coordinator messages, not system.
	require.Len(t, chatMsg.History, 2)
	assert.Equal(t, "user", chatMsg.History[0].Role)
	assert.Equal(t, "first", chatMsg.History[0].Content)
	assert.Equal(t, "coordinator", chatMsg.History[1].Role)
	assert.Equal(t, "response", chatMsg.History[1].Content)
}

func TestReplaceLastMessage(t *testing.T) {
	m := New()
	m = m.SetSize(80, 24)
	m = m.AddMessage(Message{Role: "user", Content: "hello"})
	m = m.AddMessage(Message{Role: "coordinator", Content: "..."})

	m = m.ReplaceLastMessage(Message{Role: "coordinator", Content: "actual response"})

	require.Len(t, m.messages, 2)
	assert.Equal(t, "actual response", m.messages[1].Content)
}

func TestReplaceLastMessage_Empty(t *testing.T) {
	m := New()
	m = m.ReplaceLastMessage(Message{Role: "coordinator", Content: "noop"})
	assert.Empty(t, m.messages, "replace on empty messages should be no-op")
}

func TestBuildChatHistory(t *testing.T) {
	msgs := []Message{
		{Role: "system", Content: "welcome"},
		{Role: "user", Content: "hello"},
		{Role: "coordinator", Content: "hi there"},
		{Role: "system", Content: "stage started"},
		{Role: "user", Content: "what happened"},
	}
	history := buildChatHistory(msgs, 20)

	require.Len(t, history, 3, "should exclude system messages")
	assert.Equal(t, "hello", history[0].Content)
	assert.Equal(t, "hi there", history[1].Content)
	assert.Equal(t, "what happened", history[2].Content)
}

func TestBuildChatHistory_Limit(t *testing.T) {
	var msgs []Message
	for i := 0; i < 30; i++ {
		msgs = append(msgs, Message{Role: "user", Content: fmt.Sprintf("msg-%d", i)})
	}
	history := buildChatHistory(msgs, 5)

	require.Len(t, history, 5)
	assert.Equal(t, "msg-25", history[0].Content, "should take the last 5")
}
