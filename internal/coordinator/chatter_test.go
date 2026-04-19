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

// TestLoadChatPrompt_ToolContract locks in the behavioral contract introduced
// for the observability tool integration. If any of these substrings drifts
// out of the prompt, the coordinator silently loses the matching capability —
// this test forces an intentional update instead.
func TestLoadChatPrompt_ToolContract(t *testing.T) {
	text, err := LoadChatPrompt("")
	require.NoError(t, err)

	// The five read tools must each be enumerated by name.
	for _, tool := range []string{
		"list_runs",
		"get_run",
		"get_stage_output",
		"get_gate_verdict",
		"tail_logs",
	} {
		assert.Contains(t, text, tool, "prompt must enumerate read tool %q", tool)
	}

	// The verify-before-answering mandate must be present.
	assert.Contains(t, text, "verify live state",
		"prompt must mandate live-state verification before answering")

	// The read-vs-action separation must be explicit so the model does not
	// confuse direct tool calls with the TOOL_PROPOSAL action format.
	assert.Contains(t, text, "TOOL_PROPOSAL",
		"prompt must reference the TOOL_PROPOSAL action format")
	assert.Contains(t, text, "Read tools (call them directly)",
		"prompt must label read tools as directly callable")
	assert.Contains(t, text, "Actions (propose via TOOL_PROPOSAL",
		"prompt must label state-changing operations as proposed actions")

	// Gate verdict categories must match the review-gate taxonomy in
	// .honeycomb/prompts/review.md so the coordinator reasons in terms the
	// reviewer actually emits.
	for _, category := range []string{
		"spec_issues",
		"test_issues",
		"style_issues",
		"security_issues",
		"design_issues",
	} {
		assert.Contains(t, text, category,
			"prompt must reference real gate verdict category %q", category)
	}

	// Categories the system does NOT emit must not appear — guards against
	// regressing to invented names like spec_drift/test_gaps.
	for _, bogus := range []string{"spec_drift", "test_gaps"} {
		assert.NotContains(t, text, bogus,
			"prompt must not reference invented category %q", bogus)
	}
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
