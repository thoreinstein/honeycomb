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

// TestLoadChatPrompt_ToolContract locks in the behavioral contract for
// the native tool-calling interface. If any of these substrings drift
// out of the prompt, the coordinator silently loses the matching
// capability — this test forces an intentional update instead.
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

	// All six action tools must be enumerated by name — they replace the
	// legacy TOOL_PROPOSAL strings and are the only way the coordinator
	// can propose state-changing actions now.
	for _, action := range []string{
		"retry_stage",
		"reroute",
		"approve_gate",
		"reject_gate",
		"cancel_pipeline",
		"start_pipeline",
	} {
		assert.Contains(t, text, action, "prompt must enumerate action tool %q", action)
	}

	// The verify-before-answering mandate must be present.
	assert.Contains(t, text, "verify live state",
		"prompt must mandate live-state verification before answering")

	// The read-vs-action separation must be explicit so the model does
	// not confuse the two families of native tool calls.
	assert.Contains(t, text, "Read tools (call them directly)",
		"prompt must label read tools as directly callable")
	assert.Contains(t, text, "Action tools",
		"prompt must label state-changing operations as action tools")
	assert.Contains(t, text, "human confirmation",
		"prompt must state that action tools require human confirmation")

	// The legacy text-parse proposal format is gone; the prompt must
	// forbid the model from re-inventing it. Either the explicit "legacy"
	// phrasing or an anti-pattern note is acceptable, but the bare
	// "TOOL_PROPOSAL:" affordance without a negative framing would
	// regress us back to the old path.
	assert.Contains(t, text, "legacy format is gone",
		"prompt must explicitly reject the TOOL_PROPOSAL: text format")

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

	// Diagnostic chaining contract. When the user asks about a failure the
	// coordinator must follow a prescribed tool sequence instead of replying
	// generically. These assertions lock the chaining section in place so it
	// cannot silently regress — the prompt is the only carrier of this
	// cognitive workflow, the tools themselves don't enforce ordering.
	assert.Contains(t, text, "Chaining observability tools",
		"prompt must include the diagnostic chaining section header")
	assert.Contains(t, text, "Gate failure",
		"prompt must name the gate failure chain so the model routes to get_gate_verdict")
	assert.Contains(t, text, "Stage failure",
		"prompt must name the stage failure chain so the model routes to get_run → get_stage_output")
	assert.Contains(t, text, "Review failure",
		"prompt must name the review failure chain so the model summarizes the review dimensions")
	// The bridge field is `ResultMessageID` (PascalCase) because
	// broker.StageRecord carries no JSON tags — Go's default marshaling
	// preserves the exported field name. Asserting the literal string
	// the model will see in get_run output keeps the prompt aligned
	// with the real wire shape.
	assert.Contains(t, text, "ResultMessageID",
		"prompt must tell the model to bridge get_run → get_stage_output via ResultMessageID")

	// The prompt must explicitly forbid the generic fallback phrases that
	// originally triggered this contract. If one slips back in, the model
	// will use it and silently regress the diagnostic chain.
	for _, banned := range []string{
		"no specific details are provided",
		"no details found",
		"I don't have more information",
	} {
		assert.Contains(t, text, banned,
			"prompt must list %q as a prohibited fallback phrase", banned)
	}
	assert.Contains(t, text, "Prohibited phrases",
		"prompt must mark the banned fallback phrases under an explicit prohibition heading")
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
