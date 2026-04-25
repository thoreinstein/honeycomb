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

// PRCheckConclusion enumerates the terminal outcomes of a GitHub
// status check (combined commit status + check run). Empty string
// means the check is still in flight (gh reports `conclusion: null`
// for queued / in_progress checks); the poller treats only non-empty
// conclusions as "completed". Matches gh's `--json statusCheckRollup`
// `conclusion` field strings verbatim so the broker can route on the
// raw value without re-interpreting an internal enum.
type PRCheckConclusion string

const (
	PRCheckSuccess        PRCheckConclusion = "SUCCESS"
	PRCheckFailure        PRCheckConclusion = "FAILURE"
	PRCheckCancelled      PRCheckConclusion = "CANCELLED"
	PRCheckSkipped        PRCheckConclusion = "SKIPPED"
	PRCheckTimedOut       PRCheckConclusion = "TIMED_OUT"
	PRCheckActionRequired PRCheckConclusion = "ACTION_REQUIRED"
	PRCheckNeutral        PRCheckConclusion = "NEUTRAL"
	// PRCheckStale is observed on rerun-pending checks; gh emits the
	// uppercase string so we mirror it as-is.
	PRCheckStale PRCheckConclusion = "STALE"
)

// PRSnapshot captures the fields Honeycomb needs from a GitHub pull
// request at a single point in time. It is a value-type "picture" of
// the PR the poller hands off to the broker; the broker's Translator
// does all state-transition work by diffing a PRSnapshot against the
// prior persisted state. Keeping the snapshot stateless (no methods
// that mutate it, no poller-internal bookkeeping) is what lets the
// Translator live in a separate package without circular imports.
//
// MergeCommitOID is the SHA of the commit GitHub created when the PR
// was merged (squash, rebase, or merge-commit — gh reports the same
// field for all three). Empty until the PR transitions to MERGED;
// surfaced on the broker's pr_merged event so downstream tooling
// (worktree reaper, knowledge-extraction stage) can pin to the exact
// commit the merge produced rather than re-deriving it from the
// branch tip after a rebase.
//
// Comments is the unified activity stream for the PR: issue-style
// comments (no file context) and inline review comments (anchored to
// Path/Line on the diff) share the same slice so the Translator can
// diff them with one pass. PRComment's Path/Line/InReplyTo fields are
// populated only on inline comments; issue comments leave them
// zero-valued.
//
// StatusChecks is the rolled-up commit status set: combined statuses
// + check runs, exactly as gh's `statusCheckRollup` JSON field
// reports them. The Translator diffs `Conclusion` per check name to
// emit one pr_status_check event per terminal-conclusion transition
// without re-emitting checks that were already terminal on the prior
// observation.
type PRSnapshot struct {
	Number         int
	State          PRState
	Title          string
	Body           string
	HeadRefName    string
	Author         string
	URL            string
	IsDraft        bool
	Merged         bool
	MergedAt       time.Time
	ClosedAt       time.Time
	UpdatedAt      time.Time
	CreatedAt      time.Time
	MergeCommitOID string
	Comments       []PRComment
	Reviews        []PRReview
	StatusChecks   []PRStatusCheck
}

// PRComment is a single comment on a PR — either an issue-style
// comment (no file context) or an inline review comment (anchored to
// a file/line in the diff). The two live in one type so the
// Translator can diff them through a single dedup path; callers that
// need to distinguish them test whether Path is empty.
//
// IDs are GraphQL node-ID strings (e.g. "IC_kwDO..." for issue
// comments, "PRRC_kwDO..." for inline review comments) — see
// hc-4ni.17 for the production parse failure that motivated the
// flip from int64 to string. Node IDs are stable across the v3/v4
// API surface and are what `gh pr view --json` emits, so we use
// them as the dedup / persistence key.
//
// RESTID and InReplyToRESTID hold the legacy numeric REST `id` /
// `in_reply_to_id` for inline review comments and are populated
// ONLY when the comment came back from the REST list endpoint
// (`GET /repos/{owner}/{repo}/pulls/{n}/comments`). They are needed
// because GitHub's documented reply endpoint —
// `POST /repos/{owner}/{repo}/pulls/{n}/comments/{comment_id}/replies`
// — accepts only the integer REST id, not the GraphQL node ID
// (verified against https://docs.github.com/en/rest/pulls/comments).
// Issue-style comments leave both zero because the
// review-comment reply endpoint does not accept their IDs at all
// (different REST namespace), so the agent falls back to
// `gh pr comment` for those.
//
// Path / Line / InReplyTo are populated only on inline review
// comments. Path is the file the comment targets; Line is the
// 1-indexed line number on the head sha of the diff (gh uses GitHub's
// `line` field, not the deprecated `position`). InReplyTo is the
// parent comment's node-ID when this comment continues a thread; an
// empty string means a top-level (thread-starting) comment. Issue
// comments leave all three zero-valued.
type PRComment struct {
	ID              string
	RESTID          int64
	Author          string
	Body            string
	CreatedAt       time.Time
	Path            string
	Line            int
	InReplyTo       string
	InReplyToRESTID int64
}

// PRReview is a completed pull request review event. A single reviewer
// may leave multiple reviews over the PR's lifetime; each one is its
// own PRReview with a unique ID. ID is the GraphQL node-ID string
// (e.g. "PRR_kwDO...") returned by `gh pr view --json reviews`; see
// hc-4ni.17.
type PRReview struct {
	ID          string
	Author      string
	State       PRReviewState
	Body        string
	SubmittedAt time.Time
}

// PRStatusCheck is one entry in gh's `statusCheckRollup` array.
// GitHub fuses two heterogeneous concepts here — legacy commit
// statuses (Travis-style "context" + "state") and the newer Checks
// API (named "name" with a richer status/conclusion lifecycle) —
// into a single JSON shape. We follow gh's normalization and key on
// `Name` (which gh fills from either "context" or "name") so the
// poller can dedupe across reruns of the same check without caring
// which API surfaced it.
//
// Conclusion is the field the poller diffs against persisted state.
// Empty Conclusion ("") indicates an in-flight check (status is one
// of QUEUED / IN_PROGRESS / PENDING). The poller emits a
// pr_status_check event only when Conclusion transitions from empty
// (or absent) to a non-empty terminal value, so a long-running check
// generates one event when it finishes — never per-tick noise.
type PRStatusCheck struct {
	// Name uniquely identifies this check on the PR's head commit.
	// gh fills it from `name` (Checks API) or `context` (legacy
	// commit-status API). The poller treats Name as the dedup key.
	Name string
	// Status is the lifecycle phase ("QUEUED", "IN_PROGRESS",
	// "COMPLETED", or empty for legacy commit statuses where gh only
	// reports `state` + `context`).
	Status string
	// Conclusion is the terminal outcome once Status == COMPLETED;
	// empty while in flight. See PRCheckConclusion for the canonical
	// strings.
	Conclusion PRCheckConclusion
	// DetailsURL points operators at the upstream check page (CI run,
	// external service dashboard) so PR_STATUS_CHECK events can deep-
	// link without the broker having to assemble one.
	DetailsURL string
	// CompletedAt is gh's `completedAt` for Checks API entries; zero
	// for legacy commit statuses. Used as the event timestamp when
	// non-zero.
	CompletedAt time.Time
}

// CommandRunner executes an external command and returns its stdout.
// Stderr is available via the returned error, if any. The default
// implementation uses exec.CommandContext. Override in tests to avoid
// real gh CLI calls.
type CommandRunner func(ctx context.Context, name string, args ...string) ([]byte, error)
