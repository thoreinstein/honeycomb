package beads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"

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

// CreateRequest captures the fields Create passes to `bd create`.
// Only Title is required; an empty Title produces a validation error
// rather than a surprising bd-level rejection.
//
// ParentID, when non-empty, is recorded as a `discovered-from:<id>`
// dependency so the parent ticket's tree view shows the follow-up.
// Using `discovered-from` (rather than `blocks` or `child-of`) is the
// right semantic for PR-surfaced out-of-scope work: the new ticket
// is neither a blocker nor a child, it's a referent the operator
// found while reviewing.
type CreateRequest struct {
	Title    string
	Body     string
	Labels   []string
	ParentID string
}

// Create opens a new ticket and returns its ID. Uses `bd create
// --silent` so only the issue ID appears on stdout; the trailing
// newline is stripped before returning. An empty Title is rejected
// before shelling out — bd returns a less helpful error and tests
// get a clearer failure mode when the guard lives here.
func (c *Client) Create(ctx context.Context, req CreateRequest) (string, error) {
	title := strings.TrimSpace(req.Title)
	if title == "" {
		return "", fmt.Errorf("beads create: title is required")
	}

	args := []string{"create", "--silent", "--title", title}
	if strings.TrimSpace(req.Body) != "" {
		args = append(args, "--description", req.Body)
	}
	if len(req.Labels) > 0 {
		// bd accepts a comma-separated -l/--labels list. Joining
		// here keeps the shell invocation simple; escaping per
		// label isn't needed because exec.Command doesn't go
		// through a shell.
		args = append(args, "--labels", strings.Join(req.Labels, ","))
	}
	if strings.TrimSpace(req.ParentID) != "" {
		args = append(args, "--deps", "discovered-from:"+strings.TrimSpace(req.ParentID))
	}

	out, err := c.runner(ctx, "bd", args...)
	if err != nil {
		return "", fmt.Errorf("beads create: %w", err)
	}
	id := strings.TrimSpace(string(out))
	if id == "" {
		return "", fmt.Errorf("beads create: bd returned empty id")
	}
	return id, nil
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
