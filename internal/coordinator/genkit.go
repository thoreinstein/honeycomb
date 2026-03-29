package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/firebase/genkit/go/ai"
	"github.com/firebase/genkit/go/genkit"

	"github.com/theappiary/honeycomb/internal/protocol"
)

// GenkitCoordinator implements Coordinator using Firebase Genkit.
type GenkitCoordinator struct {
	g          *genkit.Genkit
	model      string
	timeout    time.Duration
	promptPath string
}

// NewGenkitCoordinator creates a coordinator backed by a Genkit instance.
func NewGenkitCoordinator(g *genkit.Genkit, model string, timeout time.Duration, promptPath string) *GenkitCoordinator {
	return &GenkitCoordinator{
		g:          g,
		model:      model,
		timeout:    timeout,
		promptPath: promptPath,
	}
}

// Route calls the LLM to decide which stage to route a failed task to.
func (c *GenkitCoordinator) Route(ctx context.Context, req RoutingRequest) (RoutingDecision, error) {
	tmplText, err := LoadPrompt(c.promptPath)
	if err != nil {
		return RoutingDecision{}, fmt.Errorf("coordinator load prompt: %w", err)
	}

	prompt, err := RenderPrompt(tmplText, PromptData(req))
	if err != nil {
		return RoutingDecision{}, fmt.Errorf("coordinator render prompt: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	// Use WithPromptFn instead of WithPrompt to avoid fmt.Sprintf
	// interpreting percent signs in the rendered prompt text.
	resp, err := genkit.Generate(ctx, c.g,
		ai.WithPromptFn(func(_ context.Context, _ any) (string, error) {
			return prompt, nil
		}),
		ai.WithModelName(c.model),
	)
	if err != nil {
		return RoutingDecision{}, fmt.Errorf("coordinator generate: %w", err)
	}

	return parseRoutingResponse(resp.Text(), req.Stages)
}

// routingResponse is the expected JSON shape from the LLM.
type routingResponse struct {
	TargetStage string `json:"target_stage"`
	Reasoning   string `json:"reasoning"`
}

// parseRoutingResponse parses the LLM's JSON response and validates the target stage.
func parseRoutingResponse(text string, validStages []protocol.Stage) (RoutingDecision, error) {
	text = strings.TrimSpace(text)

	var resp routingResponse
	if err := json.Unmarshal([]byte(text), &resp); err != nil {
		return RoutingDecision{}, fmt.Errorf("coordinator parse response: %w", err)
	}

	target := protocol.Stage(resp.TargetStage)
	valid := false
	for _, s := range validStages {
		if s == target {
			valid = true
			break
		}
	}
	if !valid {
		return RoutingDecision{}, fmt.Errorf("coordinator returned invalid stage %q", resp.TargetStage)
	}

	return RoutingDecision{
		TargetStage: target,
		Reasoning:   resp.Reasoning,
	}, nil
}
