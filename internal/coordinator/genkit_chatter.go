package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"
)

const toolProposalPrefix = "TOOL_PROPOSAL: "

// GenkitChatter implements Chatter using Firebase Genkit.
type GenkitChatter struct {
	g          *genkit.Genkit
	model      string
	timeout    time.Duration
	promptPath string
}

// NewGenkitChatter creates a chatter backed by a Genkit instance.
func NewGenkitChatter(g *genkit.Genkit, model string, timeout time.Duration, promptPath string) *GenkitChatter {
	return &GenkitChatter{
		g:          g,
		model:      model,
		timeout:    timeout,
		promptPath: promptPath,
	}
}

// Chat sends the conversation to the LLM and returns the response.
func (c *GenkitChatter) Chat(ctx context.Context, req ChatRequest) (*ChatResponse, error) {
	systemPrompt, err := LoadChatPrompt(c.promptPath)
	if err != nil {
		return nil, fmt.Errorf("chatter load prompt: %w", err)
	}

	// Append pipeline context to system prompt if available.
	if pctx := formatPipelineContext(req.PipelineState); pctx != "" {
		systemPrompt += "\n\n" + pctx
	}

	// Build conversation history as Genkit messages (all except the last user message).
	// The last user message becomes the prompt via WithPromptFn.
	var history []*ai.Message
	var lastUserMsg string
	for i, m := range req.Messages {
		if m.Role == "user" && i == len(req.Messages)-1 {
			lastUserMsg = m.Content
			continue
		}
		switch m.Role {
		case "user":
			history = append(history, ai.NewUserTextMessage(m.Content))
		case "coordinator":
			history = append(history, ai.NewModelTextMessage(m.Content))
		}
	}

	if lastUserMsg == "" {
		return nil, fmt.Errorf("chatter: no user message in request")
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	opts := []ai.GenerateOption{
		ai.WithSystemFn(func(_ context.Context, _ any) (string, error) {
			return systemPrompt, nil
		}),
		ai.WithPromptFn(func(_ context.Context, _ any) (string, error) {
			return lastUserMsg, nil
		}),
		ai.WithModelName(c.model),
	}
	if len(history) > 0 {
		opts = append(opts, ai.WithMessages(history...))
	}

	resp, err := genkit.Generate(ctx, c.g, opts...)
	if err != nil {
		return nil, fmt.Errorf("chatter generate: %w", err)
	}

	return parseChatResponse(resp.Text()), nil
}

// parseChatResponse extracts the text content and optional tool proposal
// from the LLM response. The tool proposal is identified by a TOOL_PROPOSAL:
// prefix on its own line.
func parseChatResponse(text string) *ChatResponse {
	lines := strings.Split(text, "\n")
	var contentLines []string
	var proposal *ToolProposal

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, toolProposalPrefix) {
			jsonStr := strings.TrimPrefix(trimmed, toolProposalPrefix)
			var tp ToolProposal
			if err := json.Unmarshal([]byte(jsonStr), &tp); err == nil {
				proposal = &tp
				continue
			}
		}
		contentLines = append(contentLines, line)
	}

	content := strings.TrimSpace(strings.Join(contentLines, "\n"))
	return &ChatResponse{
		Content:      content,
		ToolProposal: proposal,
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
