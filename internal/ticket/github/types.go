package github

import (
	"context"
	"time"
)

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

// PRState is a GitHub pull request's lifecycle state from Honeycomb's
// perspective. Maps to the `state` field gh returns (OPEN/CLOSED/MERGED).
// We model MERGED separately from CLOSED because "merged" is the happy
// path while "closed without merge" means the PR was abandoned — the
// broker's cleanup behavior diverges based on which terminal state wins.
type PRState string

const (
	PRStateOpen   PRState = "open"
	PRStateClosed PRState = "closed"
	PRStateMerged PRState = "merged"
)

// PRReviewState enumerates the terminal states of a GitHub PR review.
// Matches gh's strings verbatim so the poller can diff them directly
// without reinterpreting a local enum.
type PRReviewState string

const (
	PRReviewApproved         PRReviewState = "APPROVED"
	PRReviewChangesRequested PRReviewState = "CHANGES_REQUESTED"
	PRReviewCommented        PRReviewState = "COMMENTED"
	PRReviewDismissed        PRReviewState = "DISMISSED"
)

// PR captures the fields Honeycomb needs from a GitHub pull request.
// Comments and reviews are the PR's review/discussion activity; the
// poller diffs their IDs against persisted state to emit "new comment"
// or "new review" events without re-emitting old ones.
type PR struct {
	Number      int
	State       PRState
	Title       string
	Body        string
	HeadRefName string
	Author      string
	URL         string
	IsDraft     bool
	Merged      bool
	MergedAt    time.Time
	ClosedAt    time.Time
	UpdatedAt   time.Time
	CreatedAt   time.Time
	Comments    []PRComment
	Reviews     []PRReview
}

// PRComment is a single issue-style comment on a PR. (GitHub models
// inline code review comments separately; those live under PRReview.)
type PRComment struct {
	ID        int64
	Author    string
	Body      string
	CreatedAt time.Time
}

// PRReview is a completed pull request review event. A single reviewer
// may leave multiple reviews over the PR's lifetime; each one is its
// own PRReview with a unique ID.
type PRReview struct {
	ID          int64
	Author      string
	State       PRReviewState
	Body        string
	SubmittedAt time.Time
}

// CommandRunner executes an external command and returns its stdout.
// Stderr is available via the returned error, if any. The default
// implementation uses exec.CommandContext. Override in tests to avoid
// real gh CLI calls.
type CommandRunner func(ctx context.Context, name string, args ...string) ([]byte, error)
