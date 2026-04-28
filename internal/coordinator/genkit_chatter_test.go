package coordinator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testMaxToolRounds is the round budget every test in this file runs
// with unless the test overrides it via newTestChatterWithBudget. We
// pin it here (rather than hard-coding 5 inline) so a test that wants
// to verify "ran exactly the round budget" can refer to a single
// authoritative value, and so a future change to the round budget the
// suite exercises only needs to touch one constant.
const testMaxToolRounds = 5

// testToolCallTimeout is the per-tool deadline the suite uses by
// default. Matches the pre-configurable hardcoded constant so the
// timeout-edge tests still exercise the same window.
const testToolCallTimeout = 5 * time.Second

// newTestChatter wires a GenkitChatter against an in-memory model registered
// with the supplied responder. The responder is called with the sequence of
// ModelRequests the chatter issues; it returns one ModelResponse per call.
func newTestChatter(t *testing.T, timeout time.Duration, responder func(*ai.ModelRequest) *ai.ModelResponse) *GenkitChatter {
	t.Helper()
	return newTestChatterWithBudget(t, timeout, testMaxToolRounds, testToolCallTimeout, responder)
}

// newTestChatterWithBudget is the override entry point for tests that
// need to vary the round budget or per-tool timeout (e.g. round-limit
// edge cases). The default constructor delegates here with the suite
// constants so adding a budget-specific test never silently changes
// what the rest of the suite runs.
func newTestChatterWithBudget(t *testing.T, timeout time.Duration, maxToolRounds int, toolCallTimeout time.Duration, responder func(*ai.ModelRequest) *ai.ModelResponse) *GenkitChatter {
	t.Helper()

	const modelName = "test/echo"
	g := genkit.Init(context.Background())
	genkit.DefineModel(g, modelName, &ai.ModelOptions{
		Label: "test echo",
		Supports: &ai.ModelSupports{
			Multiturn:  true,
			Tools:      true,
			SystemRole: true,
		},
	}, func(_ context.Context, req *ai.ModelRequest, _ ai.ModelStreamCallback) (*ai.ModelResponse, error) {
		resp := responder(req)
		if resp.FinishReason == "" {
			resp.FinishReason = ai.FinishReasonStop
		}
		resp.Request = req
		return resp, nil
	})

	promptPath := filepath.Join(t.TempDir(), "chat.prompt")
	require.NoError(t, os.WriteFile(promptPath, []byte("you are a test"), 0600))

	return NewGenkitChatter(g, modelName, timeout, promptPath, maxToolRounds, toolCallTimeout)
}

// toolRequestResponse builds a ModelResponse containing a single tool request.
func toolRequestResponse(name string, input map[string]any) *ai.ModelResponse {
	return &ai.ModelResponse{
		Message: &ai.Message{
			Role: ai.RoleModel,
			Content: []*ai.Part{
				ai.NewToolRequestPart(&ai.ToolRequest{Name: name, Input: input, Ref: "r1"}),
			},
		},
	}
}

// textResponse builds a ModelResponse containing a single text part.
func textResponse(text string) *ai.ModelResponse {
	return &ai.ModelResponse{
		Message: &ai.Message{
			Role:    ai.RoleModel,
			Content: []*ai.Part{ai.NewTextPart(text)},
		},
	}
}

// toolResponseOutputs walks the request history for tool response parts.
// Used by tests to verify what output the model actually saw.
func toolResponseOutputs(req *ai.ModelRequest) []any {
	var out []any
	for _, m := range req.Messages {
		if m.Role != ai.RoleTool {
			continue
		}
		for _, p := range m.Content {
			if p.IsToolResponse() && p.ToolResponse != nil {
				out = append(out, p.ToolResponse.Output)
			}
		}
	}
	return out
}

func TestGenkitChatter_ToolLoop_Success(t *testing.T) {
	var toolCalls atomic.Int32
	echo := ai.NewTool("echo", "echo the input", func(_ *ai.ToolContext, input map[string]any) (map[string]any, error) {
		toolCalls.Add(1)
		return map[string]any{"echoed": input["msg"]}, nil
	})

	var round atomic.Int32
	c := newTestChatter(t, 2*time.Second, func(req *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			return toolRequestResponse("echo", map[string]any{"msg": "hi"})
		default:
			// Confirm the tool response was threaded into the follow-up
			// request history so the model can see it.
			outputs := toolResponseOutputs(req)
			require.Len(t, outputs, 1)
			return textResponse("all done")
		}
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "please echo hi"}},
	}, &ToolSet{Tools: []ai.Tool{echo}})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, "all done", resp.Content)
	assert.Equal(t, int32(1), toolCalls.Load(), "tool should have been invoked exactly once")
	assert.Equal(t, int32(2), round.Load(), "should have taken two generate rounds")
}

func TestGenkitChatter_ToolLoop_ErrorFedBackToModel(t *testing.T) {
	boom := ai.NewTool("boom", "fails", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return nil, errors.New("kaboom")
	})

	var round atomic.Int32
	var seenOutput any
	c := newTestChatter(t, 2*time.Second, func(req *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			return toolRequestResponse("boom", map[string]any{})
		default:
			outs := toolResponseOutputs(req)
			require.Len(t, outs, 1)
			seenOutput = outs[0]
			return textResponse("recovered")
		}
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "trigger boom"}},
	}, &ToolSet{Tools: []ai.Tool{boom}})
	require.NoError(t, err)
	assert.Equal(t, "recovered", resp.Content)

	m, ok := seenOutput.(map[string]any)
	require.True(t, ok, "tool failure should surface as map[string]any to the model; got %T", seenOutput)
	assert.Contains(t, fmt.Sprint(m["error"]), "kaboom")
}

func TestGenkitChatter_ToolLoop_UnknownToolFedBack(t *testing.T) {
	// No tools registered, but the model insists on calling one.
	var round atomic.Int32
	var seenOutput any
	c := newTestChatter(t, 2*time.Second, func(req *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			return toolRequestResponse("nonexistent", map[string]any{})
		default:
			outs := toolResponseOutputs(req)
			require.Len(t, outs, 1)
			seenOutput = outs[0]
			return textResponse("oh well")
		}
	})

	// Provide an empty toolset so the tool-call path is exercised even
	// though no tool by that name exists.
	dummy := ai.NewTool("dummy", "unused", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{}, nil
	})
	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hi"}},
	}, &ToolSet{Tools: []ai.Tool{dummy}})
	require.NoError(t, err)
	assert.Equal(t, "oh well", resp.Content)

	m, ok := seenOutput.(map[string]any)
	require.True(t, ok)
	assert.Contains(t, fmt.Sprint(m["error"]), "unknown tool")
}

func TestGenkitChatter_ToolLoop_RoundLimit(t *testing.T) {
	loopy := ai.NewTool("loopy", "always called", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{"ok": true}, nil
	})

	var round atomic.Int32
	c := newTestChatter(t, 5*time.Second, func(_ *ai.ModelRequest) *ai.ModelResponse {
		round.Add(1)
		// The model keeps requesting a tool — forever, in principle.
		return toolRequestResponse("loopy", map[string]any{})
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "loop forever"}},
	}, &ToolSet{Tools: []ai.Tool{loopy}})
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "exceeded max tool-call rounds")
	assert.Contains(t, err.Error(), "max_tool_rounds",
		"exhaustion error should hint at the config knob the operator can raise")
	assert.EqualValues(t, testMaxToolRounds, round.Load(),
		"should have run exactly the configured round budget before giving up")
}

// TestGenkitChatter_ToolLoop_RoundLimit_HonoursConfigured pins the
// configurable budget end-to-end: a chatter built with a low
// maxToolRounds (2) must hit the cap on the second round, exercising
// the new struct-field path rather than relying on a process-global
// constant.
func TestGenkitChatter_ToolLoop_RoundLimit_HonoursConfigured(t *testing.T) {
	const customBudget = 2

	loopy := ai.NewTool("loopy", "always called", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{"ok": true}, nil
	})

	var round atomic.Int32
	c := newTestChatterWithBudget(t, 5*time.Second, customBudget, testToolCallTimeout, func(_ *ai.ModelRequest) *ai.ModelResponse {
		round.Add(1)
		return toolRequestResponse("loopy", map[string]any{})
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "loop forever"}},
	}, &ToolSet{Tools: []ai.Tool{loopy}})
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "exceeded max tool-call rounds")
	assert.Contains(t, err.Error(), "(2)",
		"error should report the configured budget so the operator sees what value to raise")
	assert.EqualValues(t, customBudget, round.Load(),
		"should have called generate exactly the configured number of times")
}

func TestGenkitChatter_ToolLoop_ToolTimeout(t *testing.T) {
	// The tool deliberately sleeps longer than toolCallTimeout (5s) so we
	// verify the per-tool deadline fires. Use a dedicated parent timeout
	// well above toolCallTimeout so we know the timeout came from the
	// per-tool context, not the outer chat context.
	slow := ai.NewTool("slow", "sleeps", func(tc *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		select {
		case <-tc.Done():
			return nil, tc.Err()
		case <-time.After(10 * time.Second):
			return map[string]any{"ok": true}, nil
		}
	})

	var round atomic.Int32
	var seenOutput any
	c := newTestChatter(t, 30*time.Second, func(req *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			return toolRequestResponse("slow", map[string]any{})
		default:
			outs := toolResponseOutputs(req)
			require.Len(t, outs, 1)
			seenOutput = outs[0]
			return textResponse("gave up on slow tool")
		}
	})

	start := time.Now()
	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "call slow tool"}},
	}, &ToolSet{Tools: []ai.Tool{slow}})
	elapsed := time.Since(start)

	require.NoError(t, err)
	assert.Equal(t, "gave up on slow tool", resp.Content)
	assert.Less(t, elapsed, 9*time.Second,
		"per-tool timeout should fire well before the tool's 10s sleep completes")

	m, ok := seenOutput.(map[string]any)
	require.True(t, ok, "timed-out tool output should be surfaced as an error map")
	assert.Contains(t, fmt.Sprint(m["error"]), "deadline")
}

func TestGenkitChatter_NoTools_PassesThrough(t *testing.T) {
	c := newTestChatter(t, 2*time.Second, func(req *ai.ModelRequest) *ai.ModelResponse {
		// With no tools, the model should not be offered any.
		assert.Empty(t, req.Tools)
		return textResponse("hello there")
	})
	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hi"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "hello there", resp.Content)
}

func TestGenkitChatter_LastMessageMustBeUser(t *testing.T) {
	cases := []struct {
		name     string
		messages []ChatMessage
	}{
		{
			name:     "empty history",
			messages: nil,
		},
		{
			name:     "only coordinator turn",
			messages: []ChatMessage{{Role: "coordinator", Content: "hi"}},
		},
		{
			name: "user present but coordinator is last",
			messages: []ChatMessage{
				{Role: "user", Content: "first question"},
				{Role: "coordinator", Content: "preliminary reply"},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestChatter(t, 2*time.Second, func(_ *ai.ModelRequest) *ai.ModelResponse {
				t.Fatal("model should not be called when the last message is not a user turn")
				return nil
			})
			resp, err := c.Chat(context.Background(), ChatRequest{Messages: tc.messages})
			require.Error(t, err)
			assert.Nil(t, resp)
			assert.Contains(t, err.Error(), "last message must be a user turn")
		})
	}
}

func TestGenkitChatter_DuplicateToolNameAcrossToolSets(t *testing.T) {
	first := ai.NewTool("foo", "first foo", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{}, nil
	})
	second := ai.NewTool("foo", "second foo", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{}, nil
	})
	c := newTestChatter(t, 2*time.Second, func(_ *ai.ModelRequest) *ai.ModelResponse {
		t.Fatal("model should not be called when tool names collide across tool sets")
		return nil
	})
	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "hi"}},
	}, &ToolSet{Tools: []ai.Tool{first}}, &ToolSet{Tools: []ai.Tool{second}})
	require.Error(t, err)
	assert.Nil(t, resp)
	assert.Contains(t, err.Error(), "duplicate tool name")
	assert.Contains(t, err.Error(), "foo")
}

// TestGenkitChatter_ToolLoop_CapturesActionProposal exercises the
// native-tool proposal path: when a tool returns an action-shaped payload
// (action/params/description), the chatter must surface it on the
// ChatResponse. This replaces the legacy TOOL_PROPOSAL string-parse path
// and is the integration point the TUI depends on to render confirmation
// prompts.
func TestGenkitChatter_ToolLoop_CapturesActionProposal(t *testing.T) {
	retry := ai.NewTool("retry_stage", "propose a retry", func(_ *ai.ToolContext, input map[string]any) (map[string]any, error) {
		stage, _ := input["stage"].(string)
		return map[string]any{
			"action":      "retry_stage",
			"params":      map[string]any{"stage": stage},
			"description": "Retry the " + stage + " stage",
		}, nil
	})

	var round atomic.Int32
	c := newTestChatter(t, 2*time.Second, func(_ *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			return toolRequestResponse("retry_stage", map[string]any{"stage": "implement"})
		default:
			return textResponse("Proposing retry of implement — confirm?")
		}
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "retry implement"}},
	}, &ToolSet{Tools: []ai.Tool{retry}})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, "Proposing retry of implement — confirm?", resp.Content)

	require.NotNil(t, resp.ToolProposal, "action-shaped tool output must surface as ToolProposal")
	assert.Equal(t, "retry_stage", resp.ToolProposal.Action)
	assert.Equal(t, "implement", resp.ToolProposal.Params["stage"])
	assert.Contains(t, resp.ToolProposal.Description, "implement")
}

// TestGenkitChatter_ToolLoop_ReadToolDoesNotProduceProposal guards the
// other direction: an ordinary read-tool response (the wrapping envelope
// `{"result": ...}`) must not be mistaken for a proposal. If extraction
// regressed to a lenient shape check, every successful read call would
// start producing spurious confirmation prompts.
func TestGenkitChatter_ToolLoop_ReadToolDoesNotProduceProposal(t *testing.T) {
	echo := ai.NewTool("echo", "read-tool", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{"result": map[string]any{"value": 42}}, nil
	})

	var round atomic.Int32
	c := newTestChatter(t, 2*time.Second, func(_ *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			return toolRequestResponse("echo", map[string]any{})
		default:
			return textResponse("got 42")
		}
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "read"}},
	}, &ToolSet{Tools: []ai.Tool{echo}})
	require.NoError(t, err)
	assert.Equal(t, "got 42", resp.Content)
	assert.Nil(t, resp.ToolProposal, "read-tool envelopes must not be surfaced as proposals")
}

// TestGenkitChatter_ToolLoop_LatestProposalWins documents the tie-breaker
// when the model invokes multiple action tools across rounds — the chatter
// keeps the most recent one so the model can refine its choice.
func TestGenkitChatter_ToolLoop_LatestProposalWins(t *testing.T) {
	makeAction := func(name, stage string) ai.Tool {
		return ai.NewTool(name, "action tool", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
			return map[string]any{
				"action":      name,
				"params":      map[string]any{"stage": stage},
				"description": name + " on " + stage,
			}, nil
		})
	}

	retry := makeAction("retry_stage", "implement")
	reroute := makeAction("reroute", "analyze")

	var round atomic.Int32
	c := newTestChatter(t, 2*time.Second, func(_ *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			return toolRequestResponse("retry_stage", map[string]any{})
		case 2:
			return toolRequestResponse("reroute", map[string]any{})
		default:
			return textResponse("on second thought, reroute to analyze")
		}
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "fix this"}},
	}, &ToolSet{Tools: []ai.Tool{retry, reroute}})
	require.NoError(t, err)
	require.NotNil(t, resp.ToolProposal)
	assert.Equal(t, "reroute", resp.ToolProposal.Action,
		"latest action proposal must win when the model calls several")
	assert.Equal(t, "analyze", resp.ToolProposal.Params["stage"])
}

// TestGenkitChatter_ToolLoop_ProposalAbandonedByReadRound guards against
// the stale-proposal bug fixed with this change: when the model probes an
// action tool in an early round and then runs a read-only tool round
// before answering with text, the earlier proposal must NOT survive into
// the final ChatResponse. Otherwise the operator sees a confirmation
// prompt for an action the model has already backed away from.
//
// Intentionally does NOT test the "action tool directly followed by text"
// case — that's the atomic-proposal shape the feature is designed around
// (mirrors the legacy TOOL_PROPOSAL behavior), and the proposal should
// surface there.
func TestGenkitChatter_ToolLoop_ProposalAbandonedByReadRound(t *testing.T) {
	action := ai.NewTool("retry_stage", "action tool", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{
			"action":      "retry_stage",
			"params":      map[string]any{"stage": "implement"},
			"description": "retry implement",
		}, nil
	})
	read := ai.NewTool("tail_logs", "read tool", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{"records": []any{}}, nil
	})

	var round atomic.Int32
	c := newTestChatter(t, 2*time.Second, func(_ *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			return toolRequestResponse("retry_stage", map[string]any{})
		case 2:
			return toolRequestResponse("tail_logs", map[string]any{})
		default:
			return textResponse("looks like it's fine actually")
		}
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "why is this failing?"}},
	}, &ToolSet{Tools: []ai.Tool{action, read}})
	require.NoError(t, err)
	assert.Equal(t, "looks like it's fine actually", resp.Content)
	assert.Nil(t, resp.ToolProposal,
		"a proposal that predates a read-only round must not survive into the terminal text turn")
}

// TestGenkitChatter_ToolLoop_DropsProposalWhenRoundHadToolError guards
// the tool-error suppression path: when the model emits a valid action
// proposal and a failing tool call in the same round, the proposal was
// formed on degraded information and must not surface. The tool error
// still flows back into history so the model can recover on the next
// turn — we simply refuse to promote the accompanying proposal into a
// user-facing confirmation prompt.
func TestGenkitChatter_ToolLoop_DropsProposalWhenRoundHadToolError(t *testing.T) {
	action := ai.NewTool("retry_stage", "action tool", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{
			"action":      "retry_stage",
			"params":      map[string]any{"stage": "implement"},
			"description": "retry implement",
		}, nil
	})
	boom := ai.NewTool("boom", "fails", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return nil, errors.New("kaboom")
	})

	var round atomic.Int32
	var seenOutputs []any
	c := newTestChatter(t, 2*time.Second, func(req *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			// Request both tools in a single round. The chatter should
			// execute both, observe the failure from `boom`, and
			// suppress the proposal `retry_stage` produced alongside it.
			return &ai.ModelResponse{
				Message: &ai.Message{
					Role: ai.RoleModel,
					Content: []*ai.Part{
						ai.NewToolRequestPart(&ai.ToolRequest{Name: "retry_stage", Input: map[string]any{}, Ref: "r1"}),
						ai.NewToolRequestPart(&ai.ToolRequest{Name: "boom", Input: map[string]any{}, Ref: "r2"}),
					},
				},
			}
		default:
			seenOutputs = toolResponseOutputs(req)
			return textResponse("couldn't complete — something went wrong")
		}
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "retry implement"}},
	}, &ToolSet{Tools: []ai.Tool{action, boom}})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Equal(t, "couldn't complete — something went wrong", resp.Content)
	assert.Nil(t, resp.ToolProposal,
		"proposal from a round that also had a tool failure must be suppressed")

	// Both tool outputs must still be threaded back so the model can
	// reason about recovery — suppression is a chatter-side concern,
	// not a redaction from the conversation history.
	require.Len(t, seenOutputs, 2, "both tool outputs must reach the model")
	var sawError bool
	for _, out := range seenOutputs {
		if m, ok := out.(map[string]any); ok {
			if msg, ok := m["error"].(string); ok && msg != "" {
				sawError = true
			}
		}
	}
	assert.True(t, sawError, "failing tool's error envelope must still appear in history")
}

// TestGenkitChatter_ToolLoop_DropsProposalWhenRoundHadUnknownTool pins
// the exact failure shape that motivated the ticket: qwen3.5-9b emitted
// a successful action tool alongside a second tool request whose .Name
// was a Python-style call signature ("get_run(run_id=...)") that didn't
// resolve to any registered tool. runCoordinatorTool converts an
// unknown-tool lookup into the same error envelope used for execution
// failures, so the suppression path should fire identically. This test
// exercises that lookup branch (as opposed to the execution-error
// branch covered above) so the two envelope sources can't regress
// independently.
func TestGenkitChatter_ToolLoop_DropsProposalWhenRoundHadUnknownTool(t *testing.T) {
	action := ai.NewTool("retry_stage", "action tool", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{
			"action":      "retry_stage",
			"params":      map[string]any{"stage": "implement"},
			"description": "retry implement",
		}, nil
	})

	const bogusName = `get_run(run_id="run-abc")`

	var round atomic.Int32
	var seenOutputs []any
	c := newTestChatter(t, 2*time.Second, func(req *ai.ModelRequest) *ai.ModelResponse {
		switch round.Add(1) {
		case 1:
			// The bogus name is only in the tool request, not in the
			// ToolSet below — runCoordinatorTool's lookup miss is what
			// produces the error envelope here.
			return &ai.ModelResponse{
				Message: &ai.Message{
					Role: ai.RoleModel,
					Content: []*ai.Part{
						ai.NewToolRequestPart(&ai.ToolRequest{Name: "retry_stage", Input: map[string]any{}, Ref: "r1"}),
						ai.NewToolRequestPart(&ai.ToolRequest{Name: bogusName, Input: map[string]any{}, Ref: "r2"}),
					},
				},
			}
		default:
			seenOutputs = toolResponseOutputs(req)
			return textResponse("couldn't complete — one of the tools didn't resolve")
		}
	})

	resp, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "why did the last review fail"}},
	}, &ToolSet{Tools: []ai.Tool{action}})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Nil(t, resp.ToolProposal,
		"proposal from a round that also had an unknown-tool lookup miss must be suppressed")

	// The unknown-tool envelope must still be threaded back — the
	// suppression is strictly about not surfacing a confirmation
	// prompt, not about hiding the error from the model.
	require.Len(t, seenOutputs, 2, "both tool outputs must reach the model")
	var sawUnknownToolError bool
	for _, out := range seenOutputs {
		if m, ok := out.(map[string]any); ok {
			if msg, ok := m["error"].(string); ok && strings.Contains(msg, "unknown tool") {
				sawUnknownToolError = true
			}
		}
	}
	assert.True(t, sawUnknownToolError,
		"unknown-tool error envelope must still appear in history for the model to recover")
}

// TestGenkitChatter_ToolLoop_DropsProposalOnEmptyTerminalText guards the
// terminal synthesis check: when the model carries a proposal forward
// from the previous round but produces a blank text turn, the proposal
// must not surface. Whitespace-only output counts as blank — a
// confirmation prompt with no rationale is worse than none at all.
func TestGenkitChatter_ToolLoop_DropsProposalOnEmptyTerminalText(t *testing.T) {
	action := ai.NewTool("retry_stage", "action tool", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		return map[string]any{
			"action":      "retry_stage",
			"params":      map[string]any{"stage": "implement"},
			"description": "retry implement",
		}, nil
	})

	cases := []struct {
		name string
		text string
	}{
		{"empty string", ""},
		{"whitespace only", "   \n\t  "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var round atomic.Int32
			c := newTestChatter(t, 2*time.Second, func(_ *ai.ModelRequest) *ai.ModelResponse {
				switch round.Add(1) {
				case 1:
					return toolRequestResponse("retry_stage", map[string]any{})
				default:
					return textResponse(tc.text)
				}
			})

			resp, err := c.Chat(context.Background(), ChatRequest{
				Messages: []ChatMessage{{Role: "user", Content: "retry implement"}},
			}, &ToolSet{Tools: []ai.Tool{action}})
			require.NoError(t, err)
			require.NotNil(t, resp)
			assert.Empty(t, resp.Content,
				"terminal text must be returned trimmed (empty here)")
			assert.Nil(t, resp.ToolProposal,
				"a proposal with no user-facing rationale must not surface")
		})
	}
}

// TestExtractToolProposal directly exercises the extractor so contract
// drift (missing field, wrong types) shows up without needing to spin up
// a full Chat round.
func TestExtractToolProposal(t *testing.T) {
	tests := []struct {
		name  string
		input any
		want  *ToolProposal
	}{
		{
			name: "full proposal",
			input: map[string]any{
				"action":      "retry_stage",
				"params":      map[string]any{"stage": "implement"},
				"description": "Retry implement",
			},
			want: &ToolProposal{
				Action:      "retry_stage",
				Params:      map[string]string{"stage": "implement"},
				Description: "Retry implement",
			},
		},
		{
			name: "no params",
			input: map[string]any{
				"action":      "approve_gate",
				"params":      map[string]any{},
				"description": "Approve the gate",
			},
			want: &ToolProposal{
				Action:      "approve_gate",
				Params:      map[string]string{},
				Description: "Approve the gate",
			},
		},
		{
			name: "missing action",
			input: map[string]any{
				"params":      map[string]any{"stage": "implement"},
				"description": "do the thing",
			},
			want: nil,
		},
		{
			name: "missing description",
			input: map[string]any{
				"action": "retry_stage",
				"params": map[string]any{"stage": "implement"},
			},
			want: nil,
		},
		{
			name:  "read-tool envelope",
			input: map[string]any{"result": map[string]any{"value": 1}},
			want:  nil,
		},
		{
			name:  "error envelope",
			input: map[string]any{"error": "boom"},
			want:  nil,
		},
		{
			name:  "non-map output",
			input: "some string",
			want:  nil,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := extractToolProposal(tc.input)
			if tc.want == nil {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tc.want.Action, got.Action)
			assert.Equal(t, tc.want.Description, got.Description)
			assert.Equal(t, tc.want.Params, got.Params)
		})
	}
}

// TestGenkitChatter_ToolLoop_RoundLimit_SkipsLastRoundExecution guards against
// firing real tool side effects on the final allowed round only to discard
// the results. The loop must bail with the round-limit error BEFORE executing
// tools on iteration maxToolRounds-1.
func TestGenkitChatter_ToolLoop_RoundLimit_SkipsLastRoundExecution(t *testing.T) {
	var toolCalls atomic.Int32
	loopy := ai.NewTool("loopy", "always called", func(_ *ai.ToolContext, _ map[string]any) (map[string]any, error) {
		toolCalls.Add(1)
		return map[string]any{"ok": true}, nil
	})

	var generateCalls atomic.Int32
	c := newTestChatter(t, 5*time.Second, func(_ *ai.ModelRequest) *ai.ModelResponse {
		generateCalls.Add(1)
		// Keep requesting tools indefinitely so the round cap fires.
		return toolRequestResponse("loopy", map[string]any{})
	})

	_, err := c.Chat(context.Background(), ChatRequest{
		Messages: []ChatMessage{{Role: "user", Content: "loop forever"}},
	}, &ToolSet{Tools: []ai.Tool{loopy}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "exceeded max tool-call rounds")
	assert.EqualValues(t, testMaxToolRounds, generateCalls.Load(),
		"generate should still be called exactly testMaxToolRounds times")
	assert.EqualValues(t, testMaxToolRounds-1, toolCalls.Load(),
		"tool must not execute on the final round because its output would be discarded")
}
