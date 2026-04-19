package coordinator

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNoopChatter_ReturnsErrNoCoordinator(t *testing.T) {
	c := &NoopChatter{}
	req := ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hello"}},
	}

	// Without a ToolSet.
	resp, err := c.Chat(context.Background(), req)
	require.ErrorIs(t, err, ErrNoCoordinator)
	assert.Nil(t, resp)

	// With an (unused) ToolSet to exercise the variadic parameter.
	resp, err = c.Chat(context.Background(), req, &ToolSet{})
	require.ErrorIs(t, err, ErrNoCoordinator)
	assert.Nil(t, resp)
}

func TestLoadChatPrompt_Default(t *testing.T) {
	text, err := LoadChatPrompt("")
	require.NoError(t, err)
	assert.Contains(t, text, "Honeycomb")
	assert.NotEmpty(t, text)
}

func TestLoadChatPrompt_CustomPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "custom.prompt")
	require.NoError(t, os.WriteFile(path, []byte("custom prompt"), 0600))

	text, err := LoadChatPrompt(path)
	require.NoError(t, err)
	assert.Equal(t, "custom prompt", text)
}

func TestLoadChatPrompt_MissingFile(t *testing.T) {
	_, err := LoadChatPrompt("/no/such/file.prompt")
	require.Error(t, err)
}

func TestParseChatResponse_PlainText(t *testing.T) {
	resp := parseChatResponse("Hello, how can I help you?")
	assert.Equal(t, "Hello, how can I help you?", resp.Content)
	assert.Nil(t, resp.ToolProposal)
}

func TestParseChatResponse_WithToolProposal(t *testing.T) {
	text := `I'll retry the implement stage for you.

TOOL_PROPOSAL: {"action": "retry_stage", "params": {"stage": "implement"}, "description": "Retry the implement stage"}`

	resp := parseChatResponse(text)
	assert.Equal(t, "I'll retry the implement stage for you.", resp.Content)
	require.NotNil(t, resp.ToolProposal)
	assert.Equal(t, "retry_stage", resp.ToolProposal.Action)
	assert.Equal(t, "implement", resp.ToolProposal.Params["stage"])
	assert.Equal(t, "Retry the implement stage", resp.ToolProposal.Description)
}

func TestParseChatResponse_MalformedProposal(t *testing.T) {
	text := `Here's what I suggest.

TOOL_PROPOSAL: {not valid json}`

	resp := parseChatResponse(text)
	assert.Contains(t, resp.Content, "Here's what I suggest.")
	assert.Nil(t, resp.ToolProposal, "malformed JSON should be ignored")
}

func TestFormatPipelineContext(t *testing.T) {
	ctx := &PipelineContext{
		TaskID:      "task-123",
		TicketID:    "PROJ-456",
		ActiveStage: "implement",
		Stages: []StageStatus{
			{Name: "refine", State: "completed"},
			{Name: "analyze", State: "completed"},
			{Name: "implement", State: "running"},
			{Name: "review", State: "pending"},
		},
	}
	result := formatPipelineContext(ctx)
	assert.Contains(t, result, "task-123")
	assert.Contains(t, result, "PROJ-456")
	assert.Contains(t, result, "implement")
	assert.Contains(t, result, "refine (completed)")
}

func TestFormatPipelineContext_Nil(t *testing.T) {
	result := formatPipelineContext(nil)
	assert.Empty(t, result)
}
