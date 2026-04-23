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

// Client implements broker.TicketFetcher and broker.TicketCloser
// using the bd CLI.
type Client struct {
	runner CommandRunner
}

// Compile-time assertions that *Client satisfies the broker's ticket
// contracts. Catches interface drift at build time so the broker can
// wire this in without a runtime type-switch.
var (
	_ broker.TicketFetcher = (*Client)(nil)
	_ broker.TicketCloser  = (*Client)(nil)
)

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

// Close marks a ticket as done via `bd close <id>`. The method is
// idempotent: closing an already-closed ticket surfaces bd's
// "already closed" / "already done" stderr as a success, matching
// the broker.TicketCloser contract. Other failures (unknown ticket,
// bd missing, network / auth error) surface as errors.
//
// bd's CLI does not emit a machine-readable "already closed" code;
// the helper therefore treats the failure as benign only when the
// error looks like a CLI exit failure (an *exec.ExitError or a
// wrapped "exit status" tail) AND the lowercased text contains one
// of bd's current phrases for this condition: "already closed" or
// "already done". Either axis on its own is insufficient — that's
// what keeps an unrelated stderr mentioning "already" from being
// swallowed. If bd rephrases the message in a later release this
// helper may require adjustment rather than silently widening the
// swallowed error class.
func (c *Client) Close(ctx context.Context, ticketID string) error {
	if strings.TrimSpace(ticketID) == "" {
		return fmt.Errorf("beads close: ticket id is required")
	}
	if _, err := c.runner(ctx, "bd", "close", "--", ticketID); err != nil {
		if isAlreadyClosedErr(err) {
			return nil
		}
		return fmt.Errorf("beads close ticket %s: %w", ticketID, err)
	}
	return nil
}

// isAlreadyClosedErr reports whether a bd CLI error indicates the
// ticket was already in a closed / done state. The match is narrow
// on two axes: (1) only command-execution errors (an *exec.ExitError
// or a wrapped message carrying "exit status") count — a wiring
// failure or a context-cancelled error that happens to include
// "already" in its text must not be swallowed; (2) only the specific
// phrases bd currently emits for this condition ("already closed"
// and "already done") are treated as benign. Centralising the check
// means a phrasing change in bd only updates one place.
func isAlreadyClosedErr(err error) bool {
	if err == nil {
		return false
	}
	var exitErr *exec.ExitError
	msg := strings.ToLower(err.Error())
	if !errors.As(err, &exitErr) && !strings.Contains(msg, "exit status") {
		return false
	}
	return strings.Contains(msg, "already closed") || strings.Contains(msg, "already done")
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
