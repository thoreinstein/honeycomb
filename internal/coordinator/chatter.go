package coordinator

import (
	"context"

	"github.com/firebase/genkit/go/ai"
)

// ChatMessage represents one turn in a conversation.
type ChatMessage struct {
	Role    string // "user" or "coordinator"
	Content string
}

// PipelineContext provides live pipeline state to the coordinator.
type PipelineContext struct {
	TaskID      string
	TicketID    string
	Stages      []StageStatus
	ActiveStage string
}

// StageStatus describes the state of a single pipeline stage.
type StageStatus struct {
	Name  string
	State string // "pending", "running", "completed", "failed", "gated"
}

// ChatRequest carries the user's message and conversation history.
type ChatRequest struct {
	Messages      []ChatMessage
	PipelineState *PipelineContext // nil when no pipeline running
}

// ToolProposal is a structured action the coordinator proposes.
// The TUI mediates confirmation before execution.
type ToolProposal struct {
	Action      string            `json:"action"`
	Params      map[string]string `json:"params"`
	Description string            `json:"description"`
}

// ChatResponse is the coordinator's reply, with an optional action proposal.
type ChatResponse struct {
	Content      string
	ToolProposal *ToolProposal // nil when no action proposed
}

// ToolSet wraps a collection of Genkit tools the coordinator may invoke
// during a chat turn. A Chatter registers the tools with the model and
// executes any requested calls in a multi-turn loop.
type ToolSet struct {
	Tools []ai.Tool
}

// Chatter handles free-form conversational chat with the user.
// Optional ToolSets can be passed to make native tool-calling available
// to the underlying model; passing no ToolSets preserves the original
// text-only behavior.
type Chatter interface {
	Chat(ctx context.Context, req ChatRequest, toolSets ...*ToolSet) (*ChatResponse, error)
}

// NoopChatter is the default when no LLM is configured.
type NoopChatter struct{}

// Chat always returns ErrNoCoordinator.
func (n *NoopChatter) Chat(_ context.Context, _ ChatRequest, _ ...*ToolSet) (*ChatResponse, error) {
	return nil, ErrNoCoordinator
}
