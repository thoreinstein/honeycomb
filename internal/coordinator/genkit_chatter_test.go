package coordinator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestChatter wires a GenkitChatter against an in-memory model registered
// with the supplied responder. The responder is called with the sequence of
// ModelRequests the chatter issues; it returns one ModelResponse per call.
func newTestChatter(t *testing.T, timeout time.Duration, responder func(*ai.ModelRequest) *ai.ModelResponse) *GenkitChatter {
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

	return NewGenkitChatter(g, modelName, timeout, promptPath)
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
	assert.EqualValues(t, maxToolRounds, round.Load(),
		"should have run exactly maxToolRounds generate calls before giving up")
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
	assert.EqualValues(t, maxToolRounds, generateCalls.Load(),
		"generate should still be called exactly maxToolRounds times")
	assert.EqualValues(t, maxToolRounds-1, toolCalls.Load(),
		"tool must not execute on the final round because its output would be discarded")
}
