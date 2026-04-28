package github

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Client interacts with GitHub Issues via the gh CLI.
//
// The compile-time guard that Client satisfies broker.TicketCloser
// lives in cmd/hc/pipeline.go (alongside the PRAutoOpener contract
// guards) rather than here: the broker package imports this one, so
// importing broker from github would close a dependency cycle. Every
// other github→broker contract is pinned the same way.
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

// DetectRepo asks gh to report the owner/name pair for the current
// working directory's remote. Used by the broker setup to auto-wire
// the PR poller without requiring operators to hand-roll a config
// entry. Returns an error if gh isn't on PATH, the directory isn't a
// git checkout with a github.com remote, or gh's auth token lacks
// access to the repo.
//
// The runner defaults to the package's real gh invocation; tests
// pass a stub via WithRunner and get a deterministic result without
// a real gh binary.
func DetectRepo(ctx context.Context, opts ...Option) (string, error) {
	c := &Client{runner: defaultRunner}
	for _, o := range opts {
		o(c)
	}
	out, err := c.runner(ctx, "gh", "repo", "view", "--json", "nameWithOwner", "--jq", ".nameWithOwner")
	if err != nil {
		return "", fmt.Errorf("github detect repo: %w", err)
	}
	repo := strings.TrimSpace(string(out))
	if repo == "" {
		return "", fmt.Errorf("github detect repo: gh returned empty nameWithOwner")
	}
	return repo, nil
}

// GetSelf returns the GitHub login of the user authenticated against
// the local `gh` CLI. Used by the PR comments agent to recognise
// events authored by its own token and skip them — otherwise an
// agent-posted reply would re-fire the comment loop, billing triage
// budget against itself and risking runaway echo threads.
//
// Failure modes the caller is expected to handle:
//
//   - gh is not on PATH: defaultRunner surfaces exec.ErrNotFound.
//   - gh has no auth token: gh exits non-zero with a stderr message.
//   - the response is empty: rejected here with an explicit error so
//     the caller can fall back to the disabled-gate path rather than
//     silently wiring an empty login (which would match every PR
//     author whose login is empty — none in practice, but the empty
//     string is a footgun across substring/equality checks).
//
// The runner defaults to the package's real gh invocation; tests
// pass a stub via WithRunner.
func GetSelf(ctx context.Context, opts ...Option) (string, error) {
	c := &Client{runner: defaultRunner}
	for _, o := range opts {
		o(c)
	}
	out, err := c.runner(ctx, "gh", "api", "user", "--jq", ".login")
	if err != nil {
		return "", fmt.Errorf("github get self: %w", err)
	}
	login := strings.TrimSpace(string(out))
	if login == "" {
		return "", fmt.Errorf("github get self: gh returned empty login")
	}
	return login, nil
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

// Close closes a GitHub issue via `gh issue close <number>`. The
// method is idempotent: closing an already-closed issue is treated
// as a success (gh returns a non-zero exit with "already closed" in
// its stderr), matching the broker.TicketCloser contract. Other
// failures (issue missing, gh missing, auth error) surface as
// errors.
//
// The empty-id guard fires before shelling out to gh because gh
// prints a less-helpful error on an empty argument and the broker's
// ticket IDs are always expected to be non-empty when Close is
// called — flagging the caller bug at the boundary keeps the log
// clean.
func (c *Client) Close(ctx context.Context, ticketID string) error {
	if strings.TrimSpace(ticketID) == "" {
		return fmt.Errorf("github close: ticket id is required")
	}
	if _, err := c.runner(ctx, "gh", "issue", "close", ticketID, "--repo", c.repo); err != nil {
		if isGHAlreadyClosedErr(err) {
			return nil
		}
		return fmt.Errorf("github close issue %s: %w", ticketID, err)
	}
	return nil
}

// isGHAlreadyClosedErr reports whether a gh CLI error indicates the
// issue was already in a closed state. gh emits "issue has already
// been closed" (case may drift between releases) to stderr and exits
// non-zero; matching on the lowercased "already been closed"
// substring catches every released variant we've observed without
// swallowing unrelated exit-1 errors.
func isGHAlreadyClosedErr(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(strings.ToLower(err.Error()), "already been closed")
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

// prFields is the JSON field list passed to `gh pr view --json`. Centralising
// it here keeps ListPRs and ViewPR in lockstep — they hand the same fields
// to the same decoder, so a field rename only happens in one place.
//
// `mergeCommit` carries the SHA of the merge commit (squash, rebase, or
// merge — gh uses the same field for all three) so the broker's
// pr_merged event can pin downstream tooling to the exact OID rather
// than re-deriving it from the branch tip.
//
// `statusCheckRollup` carries the union of legacy commit statuses and
// Checks API entries; the poller diffs them per name to emit one
// pr_status_check event per terminal-conclusion transition.
const prFields = "number,state,title,body,headRefName,author,url,isDraft,mergedAt,closedAt,updatedAt,createdAt,mergeCommit,comments,reviews,statusCheckRollup"

// ghPRAuthor is gh's nested author object for PRs, comments, and reviews.
// The `login` field is "app/..." for apps, so we don't assume it's a human.
type ghPRAuthor struct {
	Login string `json:"login"`
}

// ghPRComment is the gh JSON shape for a PR issue-comment. gh emits
// `createdAt` as RFC3339; time.Time can decode that directly.
//
// ID is a string because `gh pr view --json comments` now returns
// GraphQL node IDs (e.g. "IC_kwDOABC...") rather than the legacy
// numeric REST IDs. See hc-4ni.17 for the production parse failure
// that motivated this flip.
type ghPRComment struct {
	ID        string     `json:"id"`
	Author    ghPRAuthor `json:"author"`
	Body      string     `json:"body"`
	CreatedAt time.Time  `json:"createdAt"`
}

// ghPRReview is the gh JSON shape for a completed PR review. gh emits
// empty-string state when the review was dismissed without body; we
// normalise it in toPR.
//
// ID is a string because `gh pr view --json reviews` now returns
// GraphQL node IDs (e.g. "PRR_kwDOABC...") rather than the legacy
// numeric REST IDs. See hc-4ni.17.
type ghPRReview struct {
	ID          string     `json:"id"`
	Author      ghPRAuthor `json:"author"`
	State       string     `json:"state"`
	Body        string     `json:"body"`
	SubmittedAt time.Time  `json:"submittedAt"`
}

// ghMergeCommit is gh's nested mergeCommit object. gh omits the field
// entirely when the PR has not been merged, so this is a pointer field
// on ghPR; an absent commit decodes to nil rather than a struct with
// an empty `oid`.
type ghMergeCommit struct {
	OID string `json:"oid"`
}

// ghStatusCheck is one entry in gh's `statusCheckRollup` array. The
// JSON shape is heterogeneous because gh fuses commit statuses and
// Checks API entries into a single array — for legacy commit statuses
// only `context`, `state`, and `targetUrl` are populated; for Checks
// API entries the richer `name`, `status`, `conclusion`, `detailsUrl`,
// and `completedAt` apply. We capture both flavors and reconcile them
// in toPRStatusCheck below so callers see a single, normalised shape.
type ghStatusCheck struct {
	Name        string    `json:"name"`
	Context     string    `json:"context"`
	Status      string    `json:"status"`
	State       string    `json:"state"`
	Conclusion  string    `json:"conclusion"`
	DetailsURL  string    `json:"detailsUrl"`
	TargetURL   string    `json:"targetUrl"`
	CompletedAt time.Time `json:"completedAt"`
}

// ghPR is the JSON shape returned by `gh pr view/list --json`. Optional
// timestamps (mergedAt, closedAt) are pointers because gh omits the
// field entirely when the PR has not reached that state yet.
type ghPR struct {
	Number            int             `json:"number"`
	State             string          `json:"state"`
	Title             string          `json:"title"`
	Body              string          `json:"body"`
	HeadRefName       string          `json:"headRefName"`
	Author            ghPRAuthor      `json:"author"`
	URL               string          `json:"url"`
	IsDraft           bool            `json:"isDraft"`
	MergedAt          *time.Time      `json:"mergedAt"`
	ClosedAt          *time.Time      `json:"closedAt"`
	UpdatedAt         time.Time       `json:"updatedAt"`
	CreatedAt         time.Time       `json:"createdAt"`
	MergeCommit       *ghMergeCommit  `json:"mergeCommit"`
	Comments          []ghPRComment   `json:"comments"`
	Reviews           []ghPRReview    `json:"reviews"`
	StatusCheckRollup []ghStatusCheck `json:"statusCheckRollup"`
}

// toPRStatusCheck normalises a ghStatusCheck (which may have come from
// either the Checks API or the legacy commit-status API) into our
// single PRStatusCheck shape. Precedence rules:
//
//   - Name: prefer `name` (Checks API); fall back to `context` (legacy).
//     One of the two is always non-empty for valid entries.
//   - Conclusion: prefer `conclusion` (Checks API); fall back to
//     `state` (legacy) — but NOT when that state is "PENDING", which is
//     the legacy API's in-flight signal. The Checks API expresses
//     in-flight as an empty conclusion, and downstream consumers
//     (poller.diffAndEmit, terminalCheckNames) key dedup off "non-empty
//     Conclusion means terminal". If a legacy PENDING leaked through as
//     Conclusion="PENDING", that check would be persisted as terminally
//     completed and the later real terminal event (SUCCESS/FAILURE/ERROR)
//     for the same check name would be deduped-dropped. gh emits both
//     strings as uppercase, so we uppercase defensively in case a future
//     gh release changes case.
//   - DetailsURL: prefer `detailsUrl` (Checks API); fall back to
//     `targetUrl` (legacy commit-status convention).
func (g ghStatusCheck) toPRStatusCheck() PRStatusCheck {
	name := g.Name
	if name == "" {
		name = g.Context
	}
	conclusion := g.Conclusion
	if conclusion == "" && !strings.EqualFold(g.State, "PENDING") {
		conclusion = g.State
	}
	detailsURL := g.DetailsURL
	if detailsURL == "" {
		detailsURL = g.TargetURL
	}
	return PRStatusCheck{
		Name:        name,
		Status:      strings.ToUpper(g.Status),
		Conclusion:  PRCheckConclusion(strings.ToUpper(conclusion)),
		DetailsURL:  detailsURL,
		CompletedAt: g.CompletedAt,
	}
}

// prStateFromGH maps gh's state string to our PRState. gh uses uppercase
// ("OPEN"/"CLOSED"/"MERGED"); anything unexpected falls back to PRStateOpen
// rather than returning an error because the poller should degrade gracefully
// when GitHub introduces a new state — the caller will still see the raw PR
// and can decide how to react.
func prStateFromGH(s string) PRState {
	switch strings.ToUpper(s) {
	case "MERGED":
		return PRStateMerged
	case "CLOSED":
		return PRStateClosed
	default:
		return PRStateOpen
	}
}

// toPRSnapshot converts the gh JSON shape to our PRSnapshot type.
// Pointer timestamps become zero-valued time.Time when absent,
// matching Go's "no value" idiom (callers can test with IsZero).
func (g ghPR) toPRSnapshot() PRSnapshot {
	pr := PRSnapshot{
		Number:      g.Number,
		State:       prStateFromGH(g.State),
		Title:       g.Title,
		Body:        g.Body,
		HeadRefName: g.HeadRefName,
		Author:      g.Author.Login,
		URL:         g.URL,
		IsDraft:     g.IsDraft,
		UpdatedAt:   g.UpdatedAt,
		CreatedAt:   g.CreatedAt,
	}
	if g.MergedAt != nil {
		pr.MergedAt = *g.MergedAt
		pr.Merged = true
	}
	if g.ClosedAt != nil {
		pr.ClosedAt = *g.ClosedAt
	}
	if g.MergeCommit != nil {
		pr.MergeCommitOID = g.MergeCommit.OID
	}
	pr.Comments = make([]PRComment, 0, len(g.Comments))
	for _, c := range g.Comments {
		pr.Comments = append(pr.Comments, PRComment{
			ID:        c.ID,
			Author:    c.Author.Login,
			Body:      c.Body,
			CreatedAt: c.CreatedAt,
		})
	}
	pr.Reviews = make([]PRReview, 0, len(g.Reviews))
	for _, r := range g.Reviews {
		pr.Reviews = append(pr.Reviews, PRReview{
			ID:          r.ID,
			Author:      r.Author.Login,
			State:       PRReviewState(strings.ToUpper(r.State)),
			Body:        r.Body,
			SubmittedAt: r.SubmittedAt,
		})
	}
	pr.StatusChecks = make([]PRStatusCheck, 0, len(g.StatusCheckRollup))
	for _, c := range g.StatusCheckRollup {
		pr.StatusChecks = append(pr.StatusChecks, c.toPRStatusCheck())
	}
	return pr
}

// ListPRs returns PRs whose head branch matches the given branch name.
// Uses `gh pr list --head <branch> --state all` so the poller sees
// merged/closed PRs as well as open ones — a merged PR is the signal
// the broker uses to initiate cleanup, so filtering it out would break
// the lifecycle. Empty branch returns an error rather than listing
// every PR on the repo; the poller always knows which branch it is
// polling, and an unbounded list would hit the API rate limit fast.
func (c *Client) ListPRs(ctx context.Context, branch string) ([]PRSnapshot, error) {
	if strings.TrimSpace(branch) == "" {
		return nil, fmt.Errorf("github list prs: branch is required")
	}

	out, err := c.runner(ctx, "gh", "pr", "list",
		"--repo", c.repo,
		"--head", branch,
		"--state", "all",
		"--json", prFields,
		"--limit", "100",
	)
	if err != nil {
		return nil, fmt.Errorf("github list prs for branch %s: %w", branch, err)
	}

	var raw []ghPR
	if err := json.Unmarshal(out, &raw); err != nil {
		return nil, fmt.Errorf("github list prs for branch %s: parse prs: %w", branch, err)
	}

	prs := make([]PRSnapshot, 0, len(raw))
	for _, r := range raw {
		prs = append(prs, r.toPRSnapshot())
	}
	return prs, nil
}

// ViewPR returns the full snapshot of a single PR by number, including
// every comment and review the poller needs to diff. The returned
// error wraps gh's stderr, so callers can match on "no pull requests
// found" to detect a deleted PR.
//
// Two gh calls happen here: `gh pr view --json ...` covers the PR
// metadata, issue comments, reviews, and status-check rollup; a
// second `gh api /repos/.../pulls/NUM/comments` fetches inline review
// comments (path/line-anchored). The plan called for a single
// `reviewComments` JSON field, but `gh pr view --json` doesn't expose
// one — inline comments only surface via the REST API or a bespoke
// GraphQL query. Splitting lets us reuse the well-tested --json path
// and graft inline comments onto PRSnapshot.Comments in a single
// unified slice, matching the spec.
func (c *Client) ViewPR(ctx context.Context, number int) (PRSnapshot, error) {
	if number <= 0 {
		return PRSnapshot{}, fmt.Errorf("github view pr: number must be positive, got %d", number)
	}

	out, err := c.runner(ctx, "gh", "pr", "view", strconv.Itoa(number),
		"--repo", c.repo,
		"--json", prFields,
	)
	if err != nil {
		return PRSnapshot{}, fmt.Errorf("github view pr %d: %w", number, err)
	}

	var raw ghPR
	if err := json.Unmarshal(out, &raw); err != nil {
		return PRSnapshot{}, fmt.Errorf("github view pr %d: parse pr: %w", number, err)
	}
	snap := raw.toPRSnapshot()

	// Graft inline review comments onto the same Comments slice. A
	// failure here surfaces as an error so the poller logs WARN and
	// retries next tick rather than silently dropping inline threads —
	// inline comments are the primary signal for code-review routing.
	inline, err := c.listReviewComments(ctx, number)
	if err != nil {
		return PRSnapshot{}, fmt.Errorf("github view pr %d: %w", number, err)
	}
	if len(inline) > 0 {
		snap.Comments = append(snap.Comments, inline...)
	}
	return snap, nil
}

// ghReviewComment is the GitHub REST API shape for an inline PR
// review comment (GET /repos/{owner}/{repo}/pulls/{num}/comments).
// The `in_reply_to_id` field is absent for top-level comments; Go's
// JSON decoder leaves it zero, which matches PRComment's
// "empty/zero means thread root" convention.
//
// We decode BOTH identifiers GitHub returns:
//
//   - `node_id` (NodeID, string) — the GraphQL node-ID
//     ("PRRC_kwDO..."). Stable across the v3/v4 API surface; this is
//     what `gh pr view --json comments`/`reviews` emits for issue and
//     review activity, so we use it as the dedup / persistence key
//     and the parent-thread loop-guard root.
//   - `id` (RESTID, int64) — the legacy numeric REST id. This is the
//     ONLY value GitHub's documented reply endpoint accepts in
//     `POST /repos/{owner}/{repo}/pulls/{num}/comments/{comment_id}/replies`
//     (per https://docs.github.com/en/rest/pulls/comments). Without
//     it, threaded inline replies fail with 404/422 — see hc-4ni.17
//     review feedback. The numeric id is only meaningful for the
//     write-side; the rest of the pipeline never persists or diffs it.
//
// `in_reply_to_node_id` (parent's node-ID, string) and
// `in_reply_to_id` (parent's REST id, int64) are absent on top-level
// comments and decode to empty / zero. Both flow through to PRComment
// so the comment agent can either dedup-loop-guard against the
// thread root (node-ID) or post a reply pinned to the parent's
// numeric REST id, depending on which side it is on.
//
// NB: node IDs live in a different REST namespace than issue
// comments (GET /repos/{owner}/{repo}/issues/{num}/comments), but
// GraphQL node IDs are globally unique by design (the type prefix —
// "IC_" for issue comments, "PRRC_" for PR review comments — disambiguates
// them), so merging them into a single Comments slice keyed by string
// node ID is safe.
type ghReviewComment struct {
	NodeID string `json:"node_id"`
	RESTID int64  `json:"id"`
	User   struct {
		Login string `json:"login"`
	} `json:"user"`
	Body            string    `json:"body"`
	Path            string    `json:"path"`
	Line            int       `json:"line"`
	InReplyToNodeID string    `json:"in_reply_to_node_id"`
	InReplyToRESTID int64     `json:"in_reply_to_id"`
	CreatedAt       time.Time `json:"created_at"`
}

// listReviewComments fetches inline review comments for a PR via the
// GitHub REST API. We use `gh api --paginate --slurp`: `--paginate`
// alone emits each page as a separate JSON array concatenated back to
// back (e.g. `[...][...]`), which is not valid JSON and silently
// breaks on PRs with more than one page (>30 inline comments by
// default). `--slurp` instead wraps every page in an outer array, so
// the response shape is always `[[page1...], [page2...], ...]` and we
// flatten it below.
//
// Returns an empty slice (not nil) when the PR has no inline review
// comments so callers can iterate without a nil check.
func (c *Client) listReviewComments(ctx context.Context, number int) ([]PRComment, error) {
	path := fmt.Sprintf("repos/%s/pulls/%d/comments", c.repo, number)
	out, err := c.runner(ctx, "gh", "api", path, "--paginate", "--slurp")
	if err != nil {
		return nil, fmt.Errorf("list review comments pr %d: %w", number, err)
	}
	// Treat an empty response body as "no comments" rather than a
	// parse error. gh normally emits `[]` (or `[[]]` under --slurp) for
	// empty arrays but older shims and some mock setups return a bare
	// newline.
	if len(bytes.TrimSpace(out)) == 0 {
		return []PRComment{}, nil
	}
	// With --slurp the outer array holds one entry per page; each page
	// is itself the JSON array the REST endpoint returns. Unmarshaling
	// into [][]ghReviewComment handles single-page (`[[...]]`),
	// multi-page (`[[...], [...]]`), and empty (`[]` or `[[]]`)
	// responses uniformly, then we flatten into a flat comment slice.
	var pages [][]ghReviewComment
	if err := json.Unmarshal(out, &pages); err != nil {
		return nil, fmt.Errorf("list review comments pr %d: parse: %w", number, err)
	}
	total := 0
	for _, p := range pages {
		total += len(p)
	}
	comments := make([]PRComment, 0, total)
	for _, page := range pages {
		for _, r := range page {
			comments = append(comments, PRComment{
				ID:              r.NodeID,
				RESTID:          r.RESTID,
				Author:          r.User.Login,
				Body:            r.Body,
				CreatedAt:       r.CreatedAt,
				Path:            r.Path,
				Line:            r.Line,
				InReplyTo:       r.InReplyToNodeID,
				InReplyToRESTID: r.InReplyToRESTID,
			})
		}
	}
	return comments, nil
}

// CreatePRRequest captures the arguments for opening a PR via `gh pr create`.
// Body may be empty; Title and Head are required. Base defaults to the repo's
// default branch when unset (gh handles this server-side).
type CreatePRRequest struct {
	Title string
	Body  string
	// Head is the source branch (must already exist on the remote).
	Head string
	// Base is the target branch. Empty means "let gh pick the default".
	Base string
	// Draft opens the PR as a draft when true.
	Draft bool
}

// CreatePRResult is the parsed outcome of a successful `gh pr create` call.
// URL is the canonical browser URL gh printed to stdout; Number is the
// pull request number parsed from the trailing path segment.
type CreatePRResult struct {
	URL    string
	Number int
}

// CreatePR opens a pull request via `gh pr create` and parses the URL and
// number from gh's stdout. gh prints one URL per line — usually the PR URL
// last — so we scan for the final github.com/.../pull/<N> match rather
// than parsing the first line, which older gh versions use for preamble
// ("Creating pull request for ...").
//
// Fails early on empty Title or Head — gh would reject either server-side,
// but surfacing the error before shelling out keeps the broker's error
// path clean and avoids opening a PR with the wrong metadata if a caller
// passes partial fields.
func (c *Client) CreatePR(ctx context.Context, req CreatePRRequest) (CreatePRResult, error) {
	if strings.TrimSpace(req.Title) == "" {
		return CreatePRResult{}, fmt.Errorf("github create pr: title is required")
	}
	if strings.TrimSpace(req.Head) == "" {
		return CreatePRResult{}, fmt.Errorf("github create pr: head branch is required")
	}

	args := []string{"pr", "create",
		"--repo", c.repo,
		"--title", req.Title,
		"--body", req.Body,
		"--head", req.Head,
	}
	if strings.TrimSpace(req.Base) != "" {
		args = append(args, "--base", req.Base)
	}
	if req.Draft {
		args = append(args, "--draft")
	}

	out, err := c.runner(ctx, "gh", args...)
	if err != nil {
		return CreatePRResult{}, fmt.Errorf("github create pr for branch %s: %w", req.Head, err)
	}

	url, number, err := parseCreatePROutput(out)
	if err != nil {
		return CreatePRResult{}, fmt.Errorf("github create pr for branch %s: %w", req.Head, err)
	}
	return CreatePRResult{URL: url, Number: number}, nil
}

// parseCreatePROutput extracts the canonical PR URL and number from the
// stdout of `gh pr create`. gh prints one URL per line (and sometimes a
// preamble line before it), so we scan every line and keep the LAST
// line that contains a `/pull/<N>` segment — preamble and remote URLs
// (if any) are discarded. Returns an error when no pull URL is found;
// the caller wraps it so the operator sees the unparseable stdout.
//
// Matching rules, documented to match the implementation (not the
// other way round):
//   - The host portion is not validated — any scheme/host that
//     contains "/pull/<N>" is accepted. This is by design: GitHub
//     Enterprise and mirror hosts produce the same path structure as
//     github.com, and narrowing to a literal "github.com" substring
//     would break on those.
//   - Trailing path segments and fragments after "/pull/<N>" are
//     tolerated ("/pull/42/files", "/pull/42#issuecomment-...") —
//     IndexAny on "/?#" trims the first boundary so the integer
//     parse sees just the number. In practice gh prints a bare URL
//     with no trailing segments, but accepting the richer form costs
//     nothing and future-proofs against gh output changes.
//   - "/pull/<N>" at the end of the line with no trailing punctuation
//     also parses cleanly (the empty tail hits strconv.Atoi).
//   - Any line that doesn't yield a positive integer for <N> is
//     skipped; the LAST valid match wins, so a preamble "Creating
//     pull request for branch → https://.../pull/42" picks 42 and
//     discards anything earlier on the same line.
func parseCreatePROutput(out []byte) (string, int, error) {
	var lastURL string
	var lastNum int
	for line := range strings.SplitSeq(string(out), "\n") {
		candidate := strings.TrimSpace(line)
		if candidate == "" {
			continue
		}
		idx := strings.LastIndex(candidate, "/pull/")
		if idx < 0 {
			continue
		}
		tail := candidate[idx+len("/pull/"):]
		if cut := strings.IndexAny(tail, "/?#"); cut >= 0 {
			tail = tail[:cut]
		}
		n, err := strconv.Atoi(tail)
		if err != nil || n <= 0 {
			continue
		}
		lastURL = candidate
		lastNum = n
	}
	if lastURL == "" {
		return "", 0, fmt.Errorf("could not parse PR URL from gh output: %q", bytes.TrimSpace(out))
	}
	return lastURL, lastNum, nil
}

// AddReply posts a reply to a PR. When inReplyToCommentID is non-zero,
// the reply is attached as a threaded response to the referenced
// inline review comment via GitHub's documented "Create a reply for a
// review comment" REST endpoint:
//
//	POST /repos/{owner}/{repo}/pulls/{num}/comments/{comment_id}/replies
//
// Per the REST contract
// (https://docs.github.com/en/rest/pulls/comments?apiVersion=2022-11-28#create-a-reply-for-a-review-comment),
// `comment_id` is the legacy numeric REST id of the inline review
// comment to reply to — NOT a GraphQL node ID. Passing a node ID
// (e.g. "PRRC_kwDO...") into the URL path 404s because GitHub's REST
// router only resolves integer comment ids on this endpoint. This is
// why we plumb a separate int64 through the comment agent (the read /
// dedup side keeps the node-ID string for stable cross-API
// deduplication; the write side has to use the integer id).
//
// A zero inReplyToCommentID falls back to `gh pr comment` so the
// reply surfaces as a top-level PR comment — the common shape for
// issue-style comments that don't participate in a file-anchored
// thread, and the safe fallback for review events whose IDs would
// not be valid `comment_id`s on the replies endpoint.
//
// Trims the body's trailing whitespace only so gh / the REST API
// don't reject the payload when the Triager leaves a trailing
// newline. Leading whitespace is preserved because Markdown treats a
// four-space indent as a code block, and trimming the left side
// would silently corrupt a reviewer's reply when the Triager chose
// to open with one. An empty body (post-trim) is an error because
// GitHub would reject it server-side and the error message is
// clearer when raised here.
func (c *Client) AddReply(ctx context.Context, number int, inReplyToCommentID int64, body string) error {
	if number <= 0 {
		return fmt.Errorf("github add reply: pr number must be positive, got %d", number)
	}
	if inReplyToCommentID < 0 {
		return fmt.Errorf("github add reply: in-reply-to comment id must be non-negative, got %d", inReplyToCommentID)
	}
	trimmed := strings.TrimRightFunc(body, unicode.IsSpace)
	if trimmed == "" {
		return fmt.Errorf("github add reply: body is empty")
	}

	if inReplyToCommentID == 0 {
		// Top-level PR comment: `gh pr comment <number> --body <text>`.
		_, err := c.runner(ctx, "gh", "pr", "comment", strconv.Itoa(number),
			"--repo", c.repo, "--body", trimmed,
		)
		if err != nil {
			return fmt.Errorf("github add pr comment %d: %w", number, err)
		}
		return nil
	}

	// Inline-thread reply: POST to the documented `/replies` endpoint
	// with the integer comment id in the URL path. The body is the
	// only payload field the endpoint accepts, encoded with `-f`
	// (always-string) since "body" is a string field.
	path := fmt.Sprintf("repos/%s/pulls/%d/comments/%d/replies", c.repo, number, inReplyToCommentID)
	_, err := c.runner(ctx, "gh", "api", path,
		"-X", "POST",
		"-f", "body="+trimmed,
	)
	if err != nil {
		return fmt.Errorf("github add review reply to comment %d on pr %d: %w", inReplyToCommentID, number, err)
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

// actionsRunIDPattern matches the numeric run id in a GitHub Actions
// details URL. The expected shape is
// `https://github.com/<owner>/<repo>/actions/runs/<run_id>` with
// optional trailing path / query / fragment segments
// (`/job/<job_id>`, `?check_suite_focus=true`, `#step:1:1`). The
// pattern is anchored at the path root and requires the
// `<owner>/<repo>` prefix so a path that merely happens to contain
// the substring `/actions/runs/<digits>` somewhere deeper in the
// hierarchy cannot slip through. Combined with the host check in
// ParseActionsRunID, this is the gate that rejects a third-party
// CI's `targetUrl` even when its path mimics the Actions shape.
var actionsRunIDPattern = regexp.MustCompile(`^/[^/]+/[^/]+/actions/runs/(\d+)(?:/|$)`)

// ParseActionsRunID extracts the GitHub Actions run id from a
// PRStatusCheck.DetailsURL. Returns ("", false) when the URL is
// empty, malformed, or does not point at the Actions surface — a
// failure mode the PRCheckFixAgent treats as "DEFER, surface ticket"
// because no log payload can be retrieved without a run id.
//
// The parser is deliberately strict on two axes:
//
//   - Host: must be `github.com` (public GitHub) or a host whose
//     first DNS label is `github` (the GitHub Enterprise convention,
//     e.g. `github.example.com`). A third-party CI hostname like
//     `circleci.com`, `travis-ci.example.com`, or `jenkins.foo.com`
//     is rejected even when its path imitates the Actions shape —
//     gh occasionally emits such hostnames as `targetUrl` for
//     legacy commit statuses, and feeding that run id to
//     `gh run view` would fetch logs for an unrelated workflow run
//     in the *configured* repo, drawing the agent's triage at a
//     phantom failure.
//   - Path: must match `/<owner>/<repo>/actions/runs/<id>` rooted at
//     the path's start. Anything else — `/commit/<sha>/checks`,
//     `/foo/actions/runs/123` (no owner/repo prefix), a build server
//     dashboard — falls through.
//
// The run id is returned as a string because gh's `gh run view`
// accepts the id verbatim and intermediate parsing to int64 only
// invites truncation for an ID space GitHub does not bound.
func ParseActionsRunID(detailsURL string) (string, bool) {
	if strings.TrimSpace(detailsURL) == "" {
		return "", false
	}
	// url.Parse gives us a clean Path field even when the input
	// carries a fragment / query so the regex doesn't have to
	// re-implement URL parsing. A malformed URL surfaces here as
	// an error which we treat as "no run id".
	u, err := url.Parse(detailsURL)
	if err != nil {
		return "", false
	}
	if !isGitHubActionsHost(u.Hostname()) {
		return "", false
	}
	match := actionsRunIDPattern.FindStringSubmatch(u.Path)
	if len(match) < 2 {
		return "", false
	}
	return match[1], true
}

// isGitHubActionsHost reports whether `host` looks like a hostname
// that serves the GitHub Actions surface. Accepts:
//
//   - `github.com` (public GitHub), case-insensitively;
//   - any host whose first DNS label is exactly `github` followed by
//     at least one more label (the GHE convention, e.g.
//     `github.example.com`). The "at least one more label" guard
//     prevents bare `github` from matching while still accepting
//     real-world GHE deployments.
//
// Lookalikes such as `evilgithub.com` (no `github.` prefix) and
// `github` (no further labels — not a real DNS name) are rejected.
// We deliberately do NOT try to enumerate the universe of legitimate
// GHE hostnames: GHE administrators choose their own, and the next
// stage (`gh run view --repo c.repo`) is bounded by the configured
// repo, so even a permissive host match cannot exfiltrate against
// an attacker-controlled host.
func isGitHubActionsHost(host string) bool {
	host = strings.ToLower(strings.TrimSpace(host))
	if host == "" {
		return false
	}
	if host == "github.com" {
		return true
	}
	// Require at least one character after `github.` so that
	// degenerate inputs like `github.` are rejected.
	if rest, ok := strings.CutPrefix(host, "github."); ok && rest != "" {
		return true
	}
	return false
}

// FailedJobLogsLimit caps the byte length of the log payload the
// agent prompt receives. 64 KiB is the empirically-derived sweet spot
// (see hc-4ni.* triage analysis): large enough to capture the typical
// `go test -v` failure stanza (a few KiB), small enough that the
// triage prompt + log + comment context still fits comfortably in a
// 200K-token context window with room for the LLM's response. Stays
// a const because the value lives at a prompt-budget boundary —
// operators tuning verbosity have no need to reach in here, and a
// deployment-wide override would invite prompt-truncation surprises.
const FailedJobLogsLimit = 64 * 1024

// ansiEscapePattern matches ANSI CSI escape sequences (colour codes,
// cursor moves) the way `gh run view --log-failed` emits them under
// most CI configurations. Stripping them keeps the log payload
// readable inside the LLM prompt — the model has no use for `^[[31m`
// markers, and they consume token budget that should go to the
// failure context. Conservative regex: matches ESC `[` followed by a
// run of parameter / intermediate bytes terminated by an alphabetic
// final byte. Does NOT cover OSC sequences (ESC `]`) because
// `gh run view` does not emit those for log content.
var ansiEscapePattern = regexp.MustCompile(`\x1b\[[0-9;?]*[A-Za-z]`)

// GetFailedJobLogs fetches the failed-job logs for a GitHub Actions
// run via `gh run view <runID> --log-failed`. The PRCheckFixAgent
// uses these logs as the primary triage context — the LLM cannot
// classify a CI failure without the actual error stanza, and the
// status-check event itself only carries the check name + conclusion.
//
// Sanitisation:
//
//   - ANSI colour escapes are stripped via ansiEscapePattern. The
//     `claude` / Genkit prompt is plaintext; ANSI codes waste tokens
//     and confuse the LLM's parsing of log boundaries.
//   - The result is truncated to FailedJobLogsLimit bytes, KEEPING
//     THE TAIL. The actionable failure (Go panic, assertion line,
//     compiler error) almost always lives at the END of the failed
//     job's output; truncating the head preserves the most relevant
//     signal when CI's prologue (matrix setup, dependency install,
//     etc.) consumes most of the budget.
//
// Failure modes:
//
//   - empty runID returns an error (caller bug);
//   - gh exits non-zero: returned wrapped so the caller can DEFER;
//   - empty stdout: returned as ("", nil) — gh emits no payload when
//     a run has no failed jobs (e.g. all jobs succeeded after a
//     re-run between the poll and our fetch). The caller treats this
//     as "no remediation context available" and DEFERs.
//
// Logs are returned verbatim (modulo sanitisation/truncation); the
// caller is responsible for keeping the full body at DEBUG and only
// rendering metadata at INFO — see CLAUDE.md sensitive-payload
// guidance.
func (c *Client) GetFailedJobLogs(ctx context.Context, runID string) (string, error) {
	if strings.TrimSpace(runID) == "" {
		return "", fmt.Errorf("github get failed job logs: run id is required")
	}
	out, err := c.runner(ctx, "gh", "run", "view", runID,
		"--repo", c.repo,
		"--log-failed",
	)
	if err != nil {
		return "", fmt.Errorf("github get failed job logs for run %s: %w", runID, err)
	}
	return SanitizeFailedJobLogs(out), nil
}

// SanitizeFailedJobLogs strips ANSI escapes and truncates `raw` to
// FailedJobLogsLimit bytes, preserving the TAIL of the payload. The
// truncation marker (`... [truncated <N> bytes from head] ...\n`) is
// prepended to the retained tail when bytes were dropped so the LLM
// sees a clear signal that earlier output was cut. Exported (rather
// than kept private) so the agent can sanitise log payloads that
// arrived through a different code path — e.g. a unit test that
// stubs the gh runner directly with a synthetic transcript.
func SanitizeFailedJobLogs(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	stripped := ansiEscapePattern.ReplaceAll(raw, nil)
	if len(stripped) <= FailedJobLogsLimit {
		return string(stripped)
	}
	// Keep the last FailedJobLogsLimit bytes; the failure stanza
	// almost always lives at the tail of CI output.
	dropped := len(stripped) - FailedJobLogsLimit
	tail := stripped[dropped:]
	return fmt.Sprintf("... [truncated %d bytes from head] ...\n%s", dropped, tail)
}
