package github

import "context"

// Status represents the state of a GitHub issue from Honeycomb's perspective.
type Status string

const (
	StatusOpen       Status = "open"
	StatusInProgress Status = "in_progress"
	StatusClosed     Status = "closed"
)

// Issue holds the fields Honeycomb needs from a GitHub issue.
type Issue struct {
	ID          string // GitHub issue number as string (e.g., "42")
	Status      Status
	Title       string
	Description string
	Assignee    string // GitHub login of first assignee, or empty
}

// CommandRunner executes an external command and returns its stdout.
// Stderr is available via the returned error, if any. The default
// implementation uses exec.CommandContext. Override in tests to avoid
// real gh CLI calls.
type CommandRunner func(ctx context.Context, name string, args ...string) ([]byte, error)
