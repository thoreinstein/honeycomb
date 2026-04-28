package coordinator

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"time"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"
)

// GenkitChatter implements Chatter using Firebase Genkit.
//
// maxToolRounds caps the number of generate/tool-call iterations per chat
// turn — beyond this the chatter refuses to keep calling tools so a
// malfunctioning model can't loop forever. toolCallTimeout bounds each
// individual tool invocation, separately from the overall chat timeout
// (timeout). Both come in via NewGenkitChatter so the operator-visible
// values from internal/config flow through and the chatter never reads
// process-global state.
type GenkitChatter struct {
	g               *genkit.Genkit
	model           string
	timeout         time.Duration
	promptPath      string
	maxToolRounds   int
	toolCallTimeout time.Duration
}

// NewGenkitChatter creates a chatter backed by a Genkit instance.
//
// maxToolRounds and toolCallTimeout encode the per-turn tool-loop budget.
// The caller is responsible for validating the values (see
// internal/config.CoordinatorConfig). Construction accepts the values as
// given so unit tests can pin small budgets without wiring through the
// full config cascade; misconfigured production values are caught at
// daemon boot in cmd/hc, not here.
func NewGenkitChatter(g *genkit.Genkit, model string, timeout time.Duration, promptPath string, maxToolRounds int, toolCallTimeout time.Duration) *GenkitChatter {
	return &GenkitChatter{
		g:               g,
		model:           model,
		timeout:         timeout,
		promptPath:      promptPath,
		maxToolRounds:   maxToolRounds,
		toolCallTimeout: toolCallTimeout,
	}
}

// Chat sends the conversation to the LLM and returns the response.
//
// When one or more ToolSets are supplied, their tools are registered with
// the model and any tool_call responses are executed locally. The loop
// continues — up to maxToolRounds — until the model produces a final text
// response. Tool errors are fed back to the model as structured output so
// it can recover rather than aborting the whole turn.
func (c *GenkitChatter) Chat(ctx context.Context, req ChatRequest, toolSets ...*ToolSet) (*ChatResponse, error) {
	systemPrompt, err := LoadChatPrompt(c.promptPath)
	if err != nil {
		return nil, fmt.Errorf("chatter load prompt: %w", err)
	}

	// Append pipeline context to system prompt if available.
	if pctx := formatPipelineContext(req.PipelineState); pctx != "" {
		systemPrompt += "\n\n" + pctx
	}

	// The conversation must end on a user turn. Anything else means we'd be
	// asking the model to extend a prior model/coordinator turn without a
	// fresh prompt, which is never the intended shape.
	if len(req.Messages) == 0 || req.Messages[len(req.Messages)-1].Role != "user" {
		return nil, fmt.Errorf("chatter: last message must be a user turn")
	}

	// Build initial message history. All request messages (including the
	// final user turn) go into the conversation; additional tool-request
	// and tool-response messages are appended as the loop progresses.
	messages := make([]*ai.Message, 0, len(req.Messages))
	for _, m := range req.Messages {
		switch m.Role {
		case "user":
			messages = append(messages, ai.NewUserTextMessage(m.Content))
		case "coordinator":
			messages = append(messages, ai.NewModelTextMessage(m.Content))
		}
	}

	// Collect available tools across all supplied ToolSets, indexed by name.
	// Duplicate names across ToolSets would register twice with the model
	// while collapsing to a single executable in toolsByName, so the model
	// would see two definitions for the same name and execution would
	// silently pick whichever arrived last. Reject it up front.
	toolsByName := make(map[string]ai.Tool)
	var toolRefs []ai.ToolRef
	for _, ts := range toolSets {
		if ts == nil {
			continue
		}
		for _, t := range ts.Tools {
			if t == nil {
				continue
			}
			name := t.Name()
			if _, exists := toolsByName[name]; exists {
				return nil, fmt.Errorf("chatter: duplicate tool name %q across tool sets", name)
			}
			toolsByName[name] = t
			toolRefs = append(toolRefs, t)
		}
	}

	// Overall chat timeout bounds all generate calls + tool executions.
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	// finalProposal holds the proposal from the round IMMEDIATELY before
	// the model's terminal text turn. Scoping to the prior round (not the
	// whole session) prevents a stale confirmation prompt when the model
	// probes an action tool, then backs away with read-only tool calls or
	// a direct text answer. Within a round, "latest tool-call wins" still
	// applies — the model can call retry_stage and reroute in the same
	// round and the last one will surface.
	var finalProposal *ToolProposal

	for i := range c.maxToolRounds {
		opts := []ai.GenerateOption{
			ai.WithSystemFn(func(_ context.Context, _ any) (string, error) {
				return systemPrompt, nil
			}),
			ai.WithMessages(messages...),
			ai.WithModelName(c.model),
		}
		if len(toolRefs) > 0 {
			opts = append(opts,
				ai.WithTools(toolRefs...),
				ai.WithReturnToolRequests(true),
			)
		}

		resp, err := genkit.Generate(ctx, c.g, opts...)
		if err != nil {
			return nil, fmt.Errorf("chatter generate: %w", err)
		}

		toolReqs := resp.ToolRequests()
		if len(toolReqs) == 0 {
			content := strings.TrimSpace(resp.Text())
			// An empty terminal response means the model never produced a
			// user-facing explanation for the action it proposed in the
			// previous round. Surfacing a confirmation prompt with no
			// accompanying rationale would be actively misleading, so
			// discard any carry-over proposal when the text is blank.
			if content == "" {
				finalProposal = nil
			}
			// Log rounds-consumed-vs-budget at DEBUG so an operator
			// running with -v can see how close a turn came to the cap
			// without polluting INFO. Useful when tuning
			// max_tool_rounds: if turns routinely settle near the
			// budget the operator knows it's worth raising before they
			// hit the exhaustion error.
			slog.Debug("coordinator chat turn complete",
				"rounds_used", i+1,
				"max_tool_rounds", c.maxToolRounds,
			)
			return &ChatResponse{
				Content:      content,
				ToolProposal: finalProposal,
			}, nil
		}

		// If we're on the last allowed round and the model still wants
		// tools, abort before executing them. Running them now would fire
		// real side effects (DB writes, API calls) whose results we're
		// about to discard because there's no next generate call to feed
		// the tool responses into.
		if i == c.maxToolRounds-1 {
			return nil, fmt.Errorf(
				"chatter: exceeded max tool-call rounds (%d); raise [coordinator] max_tool_rounds in config or set HONEYCOMB_COORDINATOR_MAX_TOOL_ROUNDS to allow more iterations",
				c.maxToolRounds,
			)
		}

		// Preserve the model's tool-request message in history so the next
		// round has matching request/response pairs.
		if resp.Message != nil {
			messages = append(messages, resp.Message)
		}

		// thisRoundProposal captures any action-tool proposal emitted in
		// the current round. It replaces finalProposal at round end so
		// only the IMMEDIATELY-PRECEDING round's proposal survives into
		// a terminal text turn. A read-only round resets finalProposal to
		// nil, which is the correct stale-proposal guard.
		var thisRoundProposal *ToolProposal
		// roundHasError flags whether any tool in this round failed.
		// A proposal formed in a round that also saw a failure was built
		// on degraded information — the model may have selected the
		// action precisely because a read it needed came back empty — so
		// we refuse to promote it. Scoping the flag to a single round
		// preserves recovery: if the next round re-proposes after seeing
		// the error in its history, that proposal surfaces normally.
		roundHasError := false

		// Execute each requested tool and collect response parts.
		toolResponseParts := make([]*ai.Part, 0, len(toolReqs))
		for _, tr := range toolReqs {
			// Log tool name at INFO for observability; tool payloads may
			// contain file contents, ticket text, or other sensitive data
			// so raw inputs go to DEBUG only.
			slog.Info("coordinator tool invocation", "tool", tr.Name)
			slog.Debug("coordinator tool input",
				"tool", tr.Name,
				"input", tr.Input,
			)
			output := c.runCoordinatorTool(ctx, toolsByName, tr)

			if isToolErrorEnvelope(output) {
				roundHasError = true
			}

			// Action tools return a proposal payload rather than a read
			// result. Track only this round's latest proposal; the raw
			// output is still threaded back into the model's
			// tool-response history so it can compose a user-facing reply
			// that references the pending proposal.
			if p := extractToolProposal(output); p != nil {
				thisRoundProposal = p
			}

			toolResponseParts = append(toolResponseParts, ai.NewToolResponsePart(&ai.ToolResponse{
				Name:   tr.Name,
				Ref:    tr.Ref,
				Output: output,
			}))
		}

		// Drop any proposal formed alongside a failure in the same round.
		// The error still rides the tool-response history back to the
		// model so it can reason about recovery on the next turn.
		if roundHasError {
			thisRoundProposal = nil
		}

		// Promote: if the NEXT round turns out to be terminal, this
		// round's proposal is the one that surfaces. If the next round
		// has more tool calls, this value will be overwritten by that
		// round's outcome, keeping the "last-action-wins" semantic
		// scoped to the most recent tool round.
		finalProposal = thisRoundProposal

		messages = append(messages, &ai.Message{
			Role:    ai.RoleTool,
			Content: toolResponseParts,
		})
	}

	// Unreachable: the in-loop check on the final round always returns, and
	// c.maxToolRounds is validated at construction (≥ 1) so the loop always
	// executes at least once. Kept to satisfy Go's flow analysis.
	return nil, fmt.Errorf("chatter: tool loop terminated unexpectedly")
}

// runCoordinatorTool dispatches a single tool request, applying the
// per-call timeout (c.toolCallTimeout) and translating any error into
// structured output the model can reason about on the next turn. Method
// receiver so the per-tool deadline tracks the operator-configured value
// rather than a process-global constant.
func (c *GenkitChatter) runCoordinatorTool(ctx context.Context, tools map[string]ai.Tool, tr *ai.ToolRequest) any {
	tool, ok := tools[tr.Name]
	if !ok {
		msg := fmt.Sprintf("unknown tool %q", tr.Name)
		slog.Error("coordinator tool error",
			"tool", tr.Name,
			"err", msg,
		)
		return map[string]any{"error": msg}
	}

	toolCtx, cancel := context.WithTimeout(ctx, c.toolCallTimeout)
	defer cancel()

	result, err := tool.RunRaw(toolCtx, tr.Input)
	if err != nil {
		slog.Error("coordinator tool error",
			"tool", tr.Name,
			"err", err.Error(),
		)
		// Feed the failure back to the model so it can recover instead of
		// aborting the whole chat turn.
		return map[string]any{"error": err.Error()}
	}

	// Tool name at INFO, raw result at DEBUG — outputs may contain
	// sensitive payloads (file contents, issue text, etc).
	slog.Info("coordinator tool result", "tool", tr.Name)
	slog.Debug("coordinator tool output",
		"tool", tr.Name,
		"output", result,
	)
	return result
}

// isToolErrorEnvelope reports whether output matches the standard tool
// error envelope `map[string]any{"error": "<non-empty string>"}`. That
// envelope has two legitimate sources: runCoordinatorTool translating
// an unknown-tool lookup or an execution failure, and a tool handler
// returning the same shape directly on a validation/read failure (see
// internal/coordinator/tools/tools.go). Either source is a real error
// signal and should suppress a same-round proposal; the envelope is
// never the success payload of a well-behaved tool.
func isToolErrorEnvelope(output any) bool {
	m, ok := output.(map[string]any)
	if !ok {
		return false
	}
	msg, ok := m["error"].(string)
	return ok && msg != ""
}

// extractToolProposal recognizes an action-tool output payload and
// decodes it into a ToolProposal. Returns nil for any output that isn't
// shaped like a proposal — read-tool outputs, error envelopes, primitive
// strings, etc. — so the caller can safely invoke it on every tool
// response without branching on tool name.
//
// The payload contract (see tools.proposal) is a map with three keys:
//
//	action:      string (required, non-empty)
//	description: string (required, non-empty)
//	params:      map of string→string, possibly empty
//
// `params` arrives as map[string]any after a JSON round-trip through
// Genkit's response marshalling, so we coerce each value back to a
// string; non-string values are skipped rather than stringified, since
// the TUI expects string params and a silent Sprintf would let garbage
// flow through.
func extractToolProposal(output any) *ToolProposal {
	m, ok := output.(map[string]any)
	if !ok {
		return nil
	}
	action, _ := m["action"].(string)
	description, _ := m["description"].(string)
	if action == "" || description == "" {
		return nil
	}
	params := map[string]string{}
	switch p := m["params"].(type) {
	case map[string]string:
		maps.Copy(params, p)
	case map[string]any:
		for k, v := range p {
			if s, ok := v.(string); ok {
				params[k] = s
			}
		}
	}
	return &ToolProposal{
		Action:      action,
		Params:      params,
		Description: description,
	}
}

// formatPipelineContext returns a human-readable summary of the pipeline state
// for appending to the system prompt. Returns empty string if ctx is nil.
func formatPipelineContext(ctx *PipelineContext) string {
	if ctx == nil {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("Current pipeline state:\n")
	fmt.Fprintf(&sb, "  Task: %s | Ticket: %s\n", ctx.TaskID, ctx.TicketID)
	if ctx.ActiveStage != "" {
		fmt.Fprintf(&sb, "  Active stage: %s\n", ctx.ActiveStage)
	}
	sb.WriteString("  Stages: ")
	for i, s := range ctx.Stages {
		if i > 0 {
			sb.WriteString(" → ")
		}
		fmt.Fprintf(&sb, "%s (%s)", s.Name, s.State)
	}
	sb.WriteString("\n")
	return sb.String()
}
