package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
)

// Client interacts with GitHub Issues via the gh CLI.
type Client struct {
	repo   string
	runner CommandRunner
}

// Option configures a Client.
type Option func(*Client)

// WithRunner sets a custom CommandRunner (for testing).
func WithRunner(r CommandRunner) Option {
	return func(c *Client) { c.runner = r }
}

// NewClient creates a Client for the given repo (owner/repo format).
func NewClient(repo string, opts ...Option) *Client {
	c := &Client{
		repo:   repo,
		runner: defaultRunner,
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

func defaultRunner(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return nil, fmt.Errorf("%s: %s", err, exitErr.Stderr)
		}
		return nil, err
	}
	return out, nil
}

// ghIssue is the JSON shape returned by gh issue list/view --json.
type ghIssue struct {
	Number    int          `json:"number"`
	Title     string       `json:"title"`
	Body      string       `json:"body"`
	State     string       `json:"state"`
	Assignees []ghAssignee `json:"assignees"`
	Labels    []ghLabel    `json:"labels"`
}

type ghAssignee struct {
	Login string `json:"login"`
}

type ghLabel struct {
	Name string `json:"name"`
}

func (g ghIssue) hasLabel(name string) bool {
	for _, l := range g.Labels {
		if l.Name == name {
			return true
		}
	}
	return false
}

func (g ghIssue) toIssue() Issue {
	status := StatusOpen
	switch g.State {
	case "CLOSED":
		status = StatusClosed
	default:
		if g.hasLabel("in-progress") {
			status = StatusInProgress
		}
	}

	var assignee string
	if len(g.Assignees) > 0 {
		assignee = g.Assignees[0].Login
	}

	return Issue{
		ID:          strconv.Itoa(g.Number),
		Status:      status,
		Title:       g.Title,
		Description: g.Body,
		Assignee:    assignee,
	}
}

// statusToGHState maps our Status to the gh CLI --state flag value.
func statusToGHState(s Status) string {
	switch s {
	case StatusClosed:
		return "closed"
	default:
		return "open"
	}
}

// Get returns a single issue by number.
func (c *Client) Get(ctx context.Context, number string) (Issue, error) {
	out, err := c.runner(ctx, "gh", "issue", "view", number,
		"--repo", c.repo,
		"--json", "number,title,body,state,assignees,labels",
	)
	if err != nil {
		return Issue{}, fmt.Errorf("github get issue %s: %w", number, err)
	}

	var raw ghIssue
	if err := json.Unmarshal(out, &raw); err != nil {
		return Issue{}, fmt.Errorf("github get issue %s: parse issue: %w", number, err)
	}

	return raw.toIssue(), nil
}

// Assign adds a user as an assignee on the issue.
func (c *Client) Assign(ctx context.Context, number string, user string) error {
	_, err := c.runner(ctx, "gh", "issue", "edit", number,
		"--repo", c.repo,
		"--add-assignee", user,
	)
	if err != nil {
		return fmt.Errorf("github assign issue %s: %w", number, err)
	}
	return nil
}

// SetStatus updates the issue state. StatusClosed closes, StatusOpen reopens,
// StatusInProgress adds an "in-progress" label (GitHub has no native
// in-progress state).
func (c *Client) SetStatus(ctx context.Context, number string, status Status) error {
	var args []string
	switch status {
	case StatusClosed:
		args = []string{"issue", "close", number, "--repo", c.repo}
	case StatusOpen:
		args = []string{"issue", "reopen", number, "--repo", c.repo}
	case StatusInProgress:
		args = []string{"issue", "edit", number, "--repo", c.repo, "--add-label", "in-progress"}
	default:
		return fmt.Errorf("github set status: unknown status %q", status)
	}

	_, err := c.runner(ctx, "gh", args...)
	if err != nil {
		return fmt.Errorf("github set status %s on issue %s: %w", status, number, err)
	}
	return nil
}

// List returns issues matching the given status.
func (c *Client) List(ctx context.Context, status Status) ([]Issue, error) {
	out, err := c.runner(ctx, "gh", "issue", "list",
		"--repo", c.repo,
		"--state", statusToGHState(status),
		"--json", "number,title,body,state,assignees,labels",
		"--limit", "100",
	)
	if err != nil {
		return nil, fmt.Errorf("github list issues: %w", err)
	}

	var raw []ghIssue
	if err := json.Unmarshal(out, &raw); err != nil {
		return nil, fmt.Errorf("github list issues: parse issues: %w", err)
	}

	issues := make([]Issue, len(raw))
	for i, r := range raw {
		issues[i] = r.toIssue()
	}
	return issues, nil
}
