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
			return nil, fmt.Errorf("%w: %s", err, exitErr.Stderr)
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
// Only StatusOpen and StatusClosed have direct GitHub state equivalents.
// StatusInProgress is handled separately via label filtering in List.
func statusToGHState(s Status) string {
	switch s {
	case StatusClosed:
		return "closed"
	case StatusOpen, StatusInProgress:
		return "open"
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

// SetStatus updates the issue state. StatusClosed closes the issue.
// StatusOpen reopens and removes the "in-progress" label. StatusInProgress
// reopens (if needed) and adds the "in-progress" label. GitHub has no
// native in-progress state, so it's convention-based via labels.
func (c *Client) SetStatus(ctx context.Context, number string, status Status) error {
	switch status {
	case StatusClosed:
		if _, err := c.runner(ctx, "gh", "issue", "close", number, "--repo", c.repo); err != nil {
			return fmt.Errorf("github set status %s on issue %s: %w", status, number, err)
		}
	case StatusOpen:
		if _, err := c.runner(ctx, "gh", "issue", "reopen", number, "--repo", c.repo); err != nil {
			return fmt.Errorf("github set status %s on issue %s: %w", status, number, err)
		}
		// Clear the in-progress label so toIssue() maps back to StatusOpen.
		if _, err := c.runner(ctx, "gh", "issue", "edit", number, "--repo", c.repo, "--remove-label", "in-progress"); err != nil {
			return fmt.Errorf("github set status %s on issue %s: %w", status, number, err)
		}
	case StatusInProgress:
		// Ensure the issue is open before labeling.
		if _, err := c.runner(ctx, "gh", "issue", "reopen", number, "--repo", c.repo); err != nil {
			return fmt.Errorf("github set status %s on issue %s: %w", status, number, err)
		}
		if _, err := c.runner(ctx, "gh", "issue", "edit", number, "--repo", c.repo, "--add-label", "in-progress"); err != nil {
			return fmt.Errorf("github set status %s on issue %s: %w", status, number, err)
		}
	default:
		return fmt.Errorf("github set status: unknown status %q", status)
	}
	return nil
}

// List returns issues matching the given status. For StatusInProgress,
// filters by the "in-progress" label. For StatusOpen, excludes issues
// with the "in-progress" label so each status is a disjoint set.
func (c *Client) List(ctx context.Context, status Status) ([]Issue, error) {
	switch status {
	case StatusOpen, StatusClosed, StatusInProgress:
	default:
		return nil, fmt.Errorf("github list issues: unknown status %q", status)
	}

	args := []string{"issue", "list",
		"--repo", c.repo,
		"--state", statusToGHState(status),
		"--json", "number,title,body,state,assignees,labels",
		"--limit", "100",
	}
	if status == StatusInProgress {
		args = append(args, "--label", "in-progress")
	}

	out, err := c.runner(ctx, "gh", args...)
	if err != nil {
		return nil, fmt.Errorf("github list issues: %w", err)
	}

	var raw []ghIssue
	if err := json.Unmarshal(out, &raw); err != nil {
		return nil, fmt.Errorf("github list issues: parse issues: %w", err)
	}

	// Filter results to match only the requested status. This ensures
	// List(StatusOpen) excludes in-progress issues (which GitHub returns
	// as open since in-progress is label-based, not a native state).
	issues := make([]Issue, 0, len(raw))
	for _, r := range raw {
		issue := r.toIssue()
		if issue.Status == status {
			issues = append(issues, issue)
		}
	}
	return issues, nil
}
