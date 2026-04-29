package github

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// TicketIDPrefix is the synthetic namespace prepended to GitHub
// issue numbers when they flow through the broker as ticket IDs.
//
// The pipeline's slug-based naming (worktree branches, newsgroups,
// run records) keys off ticket IDs. Beads issues a string-shaped
// ID like "hc-4ni.7" out of the box; GitHub issue numbers are bare
// integers ("42"), which would collide with beads-shaped IDs in
// shared substrate state and produce ambiguous newsgroup paths.
// Prefixing with "gh-" carves out a backend-disambiguated namespace
// — e.g. "gh-42" survives in worktree dir names and newsgroup
// segments without colliding with future trackers, and the
// adapter strips the prefix before shelling out to gh.
//
// Numeric-only suffixes after the prefix (e.g. "gh-42") are the
// only shape the IssueClient accepts; embedded "gh-" elsewhere in
// a ticket ID is unrelated to this namespace and unaffected.
const TicketIDPrefix = "gh-"

// IssueDetails carries the issue metadata Honeycomb's pipeline cares
// about. It mirrors broker.TicketContent's field set in everything
// except package — the github package cannot import broker (broker
// already imports github for PR types, so doing so would close an
// import cycle), so the wiring layer in cmd/hc adapts this struct
// to broker.TicketContent at the boundary. AcceptanceCriteria and
// Context have no native equivalent on a GitHub issue, so they
// stay empty here and operators put structured criteria in the
// body if they want them surfaced verbatim.
type IssueDetails struct {
	ID          string // synthetic prefixed form (e.g. "gh-42")
	Title       string
	Description string
	Labels      []string
}

// IssueCreateRequest is the payload for IssueClient.Create. Mirrors
// broker.TicketCreateRequest in field shape; the wiring adapter
// translates between them. Kept minimal so future fields (priority,
// type) can extend without breaking callers.
type IssueCreateRequest struct {
	Title    string
	Body     string
	Labels   []string
	ParentID string
}

// IssueClient adapts the gh CLI to ticket Fetch/Close/Create
// operations. It is the GitHub Issues counterpart to *beads.Client.
// The wiring layer (cmd/hc/pipeline.go) wraps an *IssueClient in an
// adapter that satisfies broker.TicketFetcher, broker.TicketCloser,
// and broker.TicketCreator; the adapter pattern lives there because
// importing broker here would close a cycle.
//
// Ticket IDs at the IssueClient boundary always carry the "gh-"
// synthetic prefix (see TicketIDPrefix); the adapter strips it
// before shelling out to gh and re-applies it to IDs returned
// from Create. The bare numeric form GitHub uses internally is
// never exposed past the adapter.
type IssueClient struct {
	repo   string
	runner CommandRunner
}

// IssueOption configures an IssueClient.
type IssueOption func(*IssueClient)

// WithIssueRunner sets a custom CommandRunner (for testing).
func WithIssueRunner(r CommandRunner) IssueOption {
	return func(c *IssueClient) { c.runner = r }
}

// NewIssueClient creates an IssueClient for the given repo
// (owner/repo format). The default runner shells out to the real
// gh CLI; tests pass a stub via WithIssueRunner.
func NewIssueClient(repo string, opts ...IssueOption) *IssueClient {
	c := &IssueClient{
		repo:   repo,
		runner: defaultRunner,
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// numericTail validates that the post-prefix component is one or
// more decimal digits with no leading zero. GitHub issue numbers
// are positive integers; anything else is a caller bug or a
// broker-side ID typo we want to flag at the boundary rather than
// dispatching to gh and seeing an opaque "could not resolve"
// error.
var numericTail = regexp.MustCompile(`^[1-9][0-9]*$`)

// stripTicketPrefix validates a broker-side ticket ID and returns
// the bare numeric form gh expects. An ID without the "gh-" prefix
// is rejected because mixing prefixed and unprefixed IDs across the
// pipeline is exactly the namespace collision the prefix is there
// to prevent — surfacing the violation here is more useful than
// silently dispatching to gh and seeing it fail downstream.
func stripTicketPrefix(ticketID string) (string, error) {
	trimmed := strings.TrimSpace(ticketID)
	if trimmed == "" {
		return "", fmt.Errorf("github issue: ticket id is required")
	}
	rest, ok := strings.CutPrefix(trimmed, TicketIDPrefix)
	if !ok {
		return "", fmt.Errorf("github issue: ticket id %q missing %q prefix", trimmed, TicketIDPrefix)
	}
	if !numericTail.MatchString(rest) {
		return "", fmt.Errorf("github issue: ticket id %q has non-numeric suffix after %q", trimmed, TicketIDPrefix)
	}
	return rest, nil
}

// Fetch retrieves a GitHub issue's metadata via `gh issue view`.
// The returned IssueDetails.ID carries the synthetic "gh-" prefix
// so it round-trips with the input — the broker uses TicketContent.ID
// to populate task assignment bodies, and an unprefixed ID at that
// boundary would re-open the namespace collision the prefix exists
// to prevent.
func (c *IssueClient) Fetch(ctx context.Context, ticketID string) (IssueDetails, error) {
	number, err := stripTicketPrefix(ticketID)
	if err != nil {
		return IssueDetails{}, err
	}

	out, err := c.runner(ctx, "gh", "issue", "view", number,
		"--repo", c.repo,
		"--json", "number,title,body,state,assignees,labels",
	)
	if err != nil {
		return IssueDetails{}, fmt.Errorf("github fetch issue %s: %w", ticketID, err)
	}

	var raw ghIssue
	if err := json.Unmarshal(out, &raw); err != nil {
		return IssueDetails{}, fmt.Errorf("github fetch issue %s: parse: %w", ticketID, err)
	}

	labels := make([]string, 0, len(raw.Labels))
	for _, l := range raw.Labels {
		labels = append(labels, l.Name)
	}

	return IssueDetails{
		ID:          TicketIDPrefix + strconv.Itoa(raw.Number),
		Title:       raw.Title,
		Description: raw.Body,
		Labels:      labels,
	}, nil
}

// Close closes a GitHub issue via `gh issue close`. Idempotent:
// closing an already-closed issue is a no-op (gh exits non-zero
// with "already been closed" on stderr; isGHAlreadyClosedErr
// recognises every released phrasing we've observed). Other
// failures (issue missing, gh missing, auth error) surface as
// errors so the broker logs them.
func (c *IssueClient) Close(ctx context.Context, ticketID string) error {
	number, err := stripTicketPrefix(ticketID)
	if err != nil {
		return err
	}
	if _, err := c.runner(ctx, "gh", "issue", "close", number, "--repo", c.repo); err != nil {
		if isGHAlreadyClosedErr(err) {
			return nil
		}
		return fmt.Errorf("github close issue %s: %w", ticketID, err)
	}
	return nil
}

// Create opens a new GitHub issue via `gh issue create` and returns
// its ID with the synthetic "gh-" prefix applied so the broker can
// thread it through the rest of the pipeline.
//
// gh prints the new issue's URL on stdout (e.g.
// "https://github.com/owner/repo/issues/42"); we parse the trailing
// `/issues/<n>` segment to recover the number. An unparseable
// stdout surfaces as an error so the caller (PRCommentsAgent) can
// retry the event on the next poller tick rather than persisting a
// half-created run record with no ticket id.
//
// ParentID is recorded in the issue body as a "Discovered from:
// <parent>" footer rather than a GitHub-native dependency. GitHub
// has no first-class "discovered from" relation; appending a body
// footer keeps the trace visible to operators while staying
// compatible with the bare REST API. Empty ParentID skips the
// footer.
//
// Labels are passed verbatim to gh; an empty/whitespace label is
// skipped so a caller passing []string{""} doesn't poison the
// command line.
func (c *IssueClient) Create(ctx context.Context, req IssueCreateRequest) (string, error) {
	title := strings.TrimSpace(req.Title)
	if title == "" {
		return "", fmt.Errorf("github create issue: title is required")
	}

	body := req.Body
	if parent := strings.TrimSpace(req.ParentID); parent != "" {
		footer := fmt.Sprintf("\n\nDiscovered from: %s", parent)
		body = strings.TrimRight(body, "\n") + footer
	}

	args := []string{"issue", "create",
		"--repo", c.repo,
		"--title", title,
		"--body", body,
	}
	for _, l := range req.Labels {
		l = strings.TrimSpace(l)
		if l == "" {
			continue
		}
		args = append(args, "--label", l)
	}

	out, err := c.runner(ctx, "gh", args...)
	if err != nil {
		return "", fmt.Errorf("github create issue: %w", err)
	}

	number, err := parseIssueCreateOutput(out)
	if err != nil {
		return "", fmt.Errorf("github create issue: %w", err)
	}
	return TicketIDPrefix + strconv.Itoa(number), nil
}

// parseIssueCreateOutput extracts the new issue number from the
// stdout of `gh issue create`. gh prints the issue URL on its own
// line — usually preceded by a "Creating issue ..." preamble — so
// we scan every line and keep the LAST one that contains an
// `/issues/<N>` segment. Returns an error when no issue URL is
// found; the caller wraps it so the operator sees the unparseable
// stdout.
//
// The matching rules mirror parseCreatePROutput's posture:
//   - Host is not validated; GitHub Enterprise paths are accepted
//     verbatim because the URL shape is identical.
//   - Trailing path / query / fragment after the number are
//     tolerated (`/issues/42`, `/issues/42/comments`, `/issues/42#abc`)
//     so a future gh release that adds suffixes doesn't silently
//     break parsing.
//   - Lines that don't yield a positive integer are skipped; the
//     LAST valid match wins so a preamble line on the same
//     stdout flow can't outvote the actual URL.
func parseIssueCreateOutput(out []byte) (int, error) {
	var lastNum int
	for line := range strings.SplitSeq(string(out), "\n") {
		candidate := strings.TrimSpace(line)
		if candidate == "" {
			continue
		}
		idx := strings.LastIndex(candidate, "/issues/")
		if idx < 0 {
			continue
		}
		tail := candidate[idx+len("/issues/"):]
		if cut := strings.IndexAny(tail, "/?#"); cut >= 0 {
			tail = tail[:cut]
		}
		n, err := strconv.Atoi(tail)
		if err != nil || n <= 0 {
			continue
		}
		lastNum = n
	}
	if lastNum == 0 {
		return 0, fmt.Errorf("could not parse issue URL from gh output: %q", strings.TrimSpace(string(out)))
	}
	return lastNum, nil
}
