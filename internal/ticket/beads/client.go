package beads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"

	"github.com/theappiary/honeycomb/internal/broker"
)

// CommandRunner executes an external command and returns its stdout.
// Stderr is available via the returned error, if any. The default
// implementation uses exec.CommandContext. Override in tests to avoid
// real bd CLI calls.
type CommandRunner func(ctx context.Context, name string, args ...string) ([]byte, error)

func defaultRunner(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return nil, fmt.Errorf("%w: %s", err, exitErr.Stderr)
		}
		return nil, err
	}
	return out, nil
}

// Client implements broker.TicketFetcher using the bd CLI.
type Client struct {
	runner CommandRunner
}

// NewClient creates a new beads client.
func NewClient(runner CommandRunner) *Client {
	if runner == nil {
		runner = defaultRunner
	}
	return &Client{runner: runner}
}

// beadsTicket represents the JSON structure of a ticket from bd show --json.
type beadsTicket struct {
	ID                 string   `json:"id"`
	Title              string   `json:"title"`
	Description        string   `json:"description"`
	AcceptanceCriteria string   `json:"acceptance_criteria"`
	Context            string   `json:"context"`
	Labels             []string `json:"labels"`
}

// Fetch retrieves a ticket by its ID using the bd CLI.
func (c *Client) Fetch(ctx context.Context, ticketID string) (broker.TicketContent, error) {
	out, err := c.runner(ctx, "bd", "show", "--json", "--", ticketID)
	if err != nil {
		return broker.TicketContent{}, fmt.Errorf("beads fetch ticket %s: %w", ticketID, err)
	}

	// bd show --json returns an array of results.
	var results []beadsTicket
	if err := json.Unmarshal(out, &results); err != nil {
		return broker.TicketContent{}, fmt.Errorf("beads fetch ticket %s: decode JSON: %w", ticketID, err)
	}

	if len(results) == 0 {
		return broker.TicketContent{}, fmt.Errorf("beads fetch ticket %s: not found", ticketID)
	}

	ticket := results[0]
	return broker.TicketContent{
		ID:                 ticket.ID,
		Title:              ticket.Title,
		Description:        ticket.Description,
		AcceptanceCriteria: ticket.AcceptanceCriteria,
		Context:            ticket.Context,
		Labels:             ticket.Labels,
	}, nil
}
