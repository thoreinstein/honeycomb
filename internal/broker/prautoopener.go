package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// Per-operation timeouts for the external `gh` and `git` calls the
// auto-opener issues. The opener runs on a context without a deadline
// (pipeline wiring uses context.WithoutCancel so the goroutine outlives
// setup), so without explicit ceilings a hung invocation would block
// the event loop indefinitely and delay handling of subsequent
// compound-completion events. The values favour "fail fast, emit
// EventPRCreationFailed" over "wait for a wedged network call":
//
//   - ListPRs is a single `gh pr list` round-trip; 30s is already
//     generous for the GitHub API.
//   - Push includes network transfer — a fresh feature-branch push is
//     a handful of objects, 60s clears any reasonable repo.
//   - CreatePR is another single `gh pr create` round-trip; matches
//     ListPRs.
//
// Exposed as vars (not consts) so tests can patch to very small
// values without waiting real seconds for the timeout to fire. Not
// part of the public API — intentionally lowercase.
var (
	prAutoListTimeout   = 30 * time.Second
	prAutoPushTimeout   = 60 * time.Second
	prAutoCreateTimeout = 30 * time.Second
)

// PRAutoOpenerGitClient is the narrow git contract PRAutoOpener needs
// from worktree.Manager. Defined here (consumer-side) so tests can
// inject a fake without depending on the real worktree package.
type PRAutoOpenerGitClient interface {
	Push(ctx context.Context, branch, remote string, setUpstream bool) error
}

// PRAutoOpenerGithubClient is the narrow GitHub contract PRAutoOpener
// needs. Consumer-side interface — only the two methods the opener
// actually invokes (ListPRs for idempotency, CreatePR for the open).
// Real implementation: *github.Client.
type PRAutoOpenerGithubClient interface {
	ListPRs(ctx context.Context, branch string) ([]github.PRSnapshot, error)
	CreatePR(ctx context.Context, req github.CreatePRRequest) (github.CreatePRResult, error)
}

// PRAutoOpener opens a GitHub pull request automatically when the
// compound stage completes successfully. It subscribes to broker
// events via an Observer, filters for EventStageCompleted + StageCompound
// + ExitCode == 0, pushes the task's branch, then calls `gh pr create`
// and emits EventPROpened (or EventPRCreationFailed on error).
//
// Idempotency: before creating, the opener calls ListPRs to check
// whether a PR for the branch already exists. A re-run of the compound
// stage therefore does not open duplicates.
//
// Failure mode: a push or gh failure does NOT mark the run failed —
// the code shipped successfully. The operator sees
// EventPRCreationFailed in logs/TUI and can open the PR manually.
type PRAutoOpener struct {
	observer      *Observer
	store         RunStore
	fetcher       NNTPFetcher
	ticketFetcher TicketFetcher
	git           PRAutoOpenerGitClient
	gh            PRAutoOpenerGithubClient
	emit          func(BrokerEvent)

	// repo is the short repo slug (e.g. "honeycomb") used to locate
	// compound knowledge articles in the right newsgroup. Not used for
	// the gh invocation (that one takes `owner/repo` via the gh
	// client's own config).
	repo string
	// remote is the git remote to push to. Defaults to "origin".
	remote string
	// base is the target branch for the PR. Empty means "let gh pick
	// the repo's default branch", which is the usual case.
	base string
	// ticketURLPrefix is prepended to TicketID when constructing the
	// PR body's "Closes <url>" line. Empty disables the Closes line.
	ticketURLPrefix string

	// opened tracks which (runID) pairs the opener has already
	// processed this lifetime, guarding against duplicate attempts
	// when the compound stage re-emits a completion event for the
	// same run (e.g. if the pipeline ever retries it without clearing
	// state). The persistent idempotency check is still ListPRs —
	// this map is a fast-path to avoid redundant ListPRs round-trips.
	mu     sync.Mutex
	opened map[string]bool
}

// PRAutoOpenerOption configures a PRAutoOpener.
type PRAutoOpenerOption func(*PRAutoOpener)

// WithPRAutoOpenerRemote overrides the remote name (default: "origin").
func WithPRAutoOpenerRemote(remote string) PRAutoOpenerOption {
	return func(p *PRAutoOpener) {
		if strings.TrimSpace(remote) != "" {
			p.remote = remote
		}
	}
}

// WithPRAutoOpenerBase sets the target branch for opened PRs. Empty
// (the default) lets gh fall back to the repo's default branch.
func WithPRAutoOpenerBase(base string) PRAutoOpenerOption {
	return func(p *PRAutoOpener) { p.base = base }
}

// WithPRAutoOpenerTicketURLPrefix sets a URL prefix so the PR body can
// carry a "Closes <prefix><ticketID>" line. For GitHub Issues-style
// tickets, pass e.g. "https://github.com/owner/repo/issues/".
func WithPRAutoOpenerTicketURLPrefix(prefix string) PRAutoOpenerOption {
	return func(p *PRAutoOpener) { p.ticketURLPrefix = prefix }
}

// WithPRAutoOpenerTicketFetcher sets the ticket fetcher used to retrieve
// ticket metadata for PR titles.
func WithPRAutoOpenerTicketFetcher(f TicketFetcher) PRAutoOpenerOption {
	return func(p *PRAutoOpener) { p.ticketFetcher = f }
}

// NewPRAutoOpener wires the auto-opener to a broker's observer channel.
// The caller retains ownership of observer/store/fetcher/git/gh/emit —
// the opener only reads from and writes through them.
//
// All dependencies are required except ticketFetcher (optional). A nil
// observer would make Run a no-op; a nil store or fetcher would force
// every PR body to be empty; a nil git/gh client would crash on first
// compound completion. Better to reject the misconfiguration at
// construction time than to silently swallow it at runtime.
func NewPRAutoOpener(
	observer *Observer,
	store RunStore,
	fetcher NNTPFetcher,
	git PRAutoOpenerGitClient,
	gh PRAutoOpenerGithubClient,
	emit func(BrokerEvent),
	repo string,
	opts ...PRAutoOpenerOption,
) (*PRAutoOpener, error) {
	switch {
	case observer == nil:
		return nil, errors.New("prautoopener: observer is required")
	case store == nil:
		return nil, errors.New("prautoopener: store is required")
	case fetcher == nil:
		return nil, errors.New("prautoopener: fetcher is required")
	case git == nil:
		return nil, errors.New("prautoopener: git client is required")
	case gh == nil:
		return nil, errors.New("prautoopener: github client is required")
	case emit == nil:
		return nil, errors.New("prautoopener: emit callback is required")
	case strings.TrimSpace(repo) == "":
		return nil, errors.New("prautoopener: repo is required")
	}

	p := &PRAutoOpener{
		observer: observer,
		store:    store,
		fetcher:  fetcher,
		git:      git,
		gh:       gh,
		emit:     emit,
		repo:     repo,
		remote:   "origin",
		opened:   make(map[string]bool),
	}
	for _, o := range opts {
		o(p)
	}
	return p, nil
}

// Run consumes observer events until ctx is cancelled or the observer
// channel closes. Every compound-completion event is processed
// synchronously in this goroutine — PR creation is cheap compared to
// broker fan-out, and serialising the work avoids racing two
// completions from the same run against each other.
//
// Returns ctx.Err() on cancellation and nil on channel close.
func (p *PRAutoOpener) Run(ctx context.Context) error {
	logger := hclog.FromContext(ctx)
	logger.InfoContext(ctx, "pr auto-opener starting", "repo", p.repo, "remote", p.remote)
	defer logger.InfoContext(ctx, "pr auto-opener stopped")

	events := p.observer.Events()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e, ok := <-events:
			if !ok {
				return nil
			}
			if !p.shouldHandle(e) {
				continue
			}
			p.handleCompound(ctx, e)
		}
	}
}

// shouldHandle reports whether the event is a clean compound-stage
// completion that warrants opening a PR.
func (p *PRAutoOpener) shouldHandle(e BrokerEvent) bool {
	if e.Type != EventStageCompleted {
		return false
	}
	if e.Stage != protocol.StageCompound {
		return false
	}
	if e.ExitCode != 0 {
		return false
	}
	if strings.TrimSpace(e.TaskID) == "" {
		return false
	}
	return true
}

// handleCompound runs the push + PR-create sequence for a single run.
// Emits EventPROpened on success or EventPRCreationFailed on any
// failure path. Never returns — errors are already surfaced as events.
func (p *PRAutoOpener) handleCompound(ctx context.Context, e BrokerEvent) {
	logger := hclog.FromContext(ctx).With(hclog.KeyRunID, e.TaskID, hclog.KeyTicketID, e.TicketID)

	// Mark the run as in-flight up front so a concurrent re-emission of
	// the same completion event (plausible with multiple observers or a
	// burst of route-back retries that land compound twice) can't race
	// us into a duplicate push/PR-create. `success` below leaves the
	// entry in place; the deferred cleanup clears it on any failure so
	// a future event can retry.
	p.mu.Lock()
	if p.opened[e.TaskID] {
		p.mu.Unlock()
		logger.DebugContext(ctx, "pr auto-opener: skipping already-processed run")
		return
	}
	p.opened[e.TaskID] = true
	p.mu.Unlock()

	success := false
	defer func() {
		if success {
			return
		}
		p.mu.Lock()
		delete(p.opened, e.TaskID)
		p.mu.Unlock()
	}()

	branch := branchForRun(e.TaskID)
	if branch == "" {
		p.emitFailure(ctx, e, "", "empty run id")
		return
	}

	// Each external call runs on its own bounded context that is
	// detached from the Run ctx (context.WithoutCancel + WithTimeout)
	// so the pipeline's Cleanup — which cancels the Run ctx as soon
	// as the broker's main loop exits — cannot SIGKILL a `gh` or
	// `git` subprocess that's in the middle of running. Without the
	// shield, a compound-completion event that fired microseconds
	// before Cleanup would have its ListPRs/Push/CreatePR subprocess
	// killed, leaving the PR unopened even on the happy path. The
	// per-op timeouts (30s / 60s / 30s) still bound each call, so a
	// genuinely wedged network or gh invocation can't stall forever.
	// The Run loop's select on ctx.Done still exits the event loop
	// promptly — it just won't preempt an in-flight handleCompound.
	//
	// Idempotency: if a PR for this branch already exists (e.g. a
	// prior compound run opened one, or a human did), don't open
	// another. List returns both open and closed PRs — matching on
	// the head branch alone is the correct filter.
	listCtx, cancelList := context.WithTimeout(context.WithoutCancel(ctx), prAutoListTimeout)
	existing, err := p.gh.ListPRs(listCtx, branch)
	cancelList()
	if err != nil {
		// Log at WARN but continue: a transient ListPRs failure should
		// not skip PR creation. The worst case is a duplicate PR,
		// which gh rejects server-side ("a pull request already exists
		// for X") and we'll surface as an EventPRCreationFailed.
		logger.WarnContext(ctx, "pr auto-opener: list prs failed, proceeding anyway",
			hclog.KeyError, err)
	} else if len(existing) > 0 {
		// Re-emit the already-open PR so observers see a consistent
		// EventPROpened envelope regardless of whether this run or a
		// prior one opened the PR. Pick the newest by CreatedAt.
		pr := pickLatestPR(existing)
		logger.InfoContext(ctx, "pr auto-opener: pr already exists, re-emitting",
			"pr_number", pr.Number, "pr_url", pr.URL)
		// Persist the PR number + observed state to the RunStore
		// BEFORE emitting EventPROpened. This is the authoritative
		// moment the broker learns the PR number for the run —
		// without it, PRPollerSink.ActiveRuns (which now gates on
		// PRNumber > 0 to avoid GraphQL rate-limit burn on discovery)
		// would skip the run on every subsequent tick, and the
		// OPEN → MERGED transition would never be observed.
		//
		// ListPRs uses `--state all`, so `pr.State` can be merged or
		// closed on a rerun after the PR has already settled. Passing
		// the snapshot's state through (rather than hard-coding
		// "open") avoids downgrading a persisted "merged"/"closed"
		// LastState — which would wrongly re-admit the run to
		// PRPollerSink.ActiveRuns's cleanup-cohort filter at
		// prpoller.go:178 and restart already-completed cleanup work.
		p.persistPRState(ctx, e.TaskID, pr.Number, pr.State)
		p.emitSuccess(ctx, e, branch, pr.URL, pr.Number)
		success = true
		return
	}

	// Fetch ticket content for title derivation. Failure is non-fatal:
	// buildPRContent handles fallback to the implement body.
	ticketTitle := ""
	if p.ticketFetcher != nil && e.TicketID != "" {
		fetchCtx, cancel := context.WithTimeout(ctx, prAutoListTimeout) // reuse list timeout
		content, err := p.ticketFetcher.Fetch(fetchCtx, e.TicketID)
		cancel()
		if err != nil {
			logger.WarnContext(ctx, "pr auto-opener: ticket fetch failed; falling back to stage content",
				hclog.KeyError, err)
		} else {
			ticketTitle = content.Title
		}
	}

	// Fetch stage articles for title/body derivation. Failures fall
	// through to a minimal body — the PR still opens.
	//
	// One StageHistory query feeds both the implement aggregation and
	// the review-body lookup. Splitting them into two store calls per
	// compound completion would double Dolt traffic on every PR open
	// for no gain — the records are sorted most-recent-first so the
	// per-stage filters below pick the right entries from the same
	// slice.
	stageRecords := p.fetchStageRecords(ctx, e.TaskID)
	implBodies := p.bodiesFromRecords(ctx, stageRecords, protocol.StageImplement)
	reviewBody := ""
	if reviewBodies := p.bodiesFromRecords(ctx, stageRecords, protocol.StageReview); len(reviewBodies) > 0 {
		reviewBody = reviewBodies[0]
	}

	title, body := buildPRContent(e.TicketID, ticketTitle, p.ticketURLPrefix, branch, implBodies, reviewBody)

	// Push first. If push fails, the PR can't open regardless.
	// Context detached from Run ctx for the same reason as ListPRs —
	// see the shield rationale above.
	pushCtx, cancelPush := context.WithTimeout(context.WithoutCancel(ctx), prAutoPushTimeout)
	pushErr := p.git.Push(pushCtx, branch, p.remote, true)
	cancelPush()
	if pushErr != nil {
		logger.ErrorContext(ctx, "pr auto-opener: push failed",
			"branch", branch, "remote", p.remote, hclog.KeyError, pushErr)
		p.emitFailure(ctx, e, branch, fmt.Sprintf("push: %v", pushErr))
		return
	}

	// Emit EventPRPushed BEFORE the gh pr create round-trip so operators
	// see the push land in the Events Log and can distinguish "branch is
	// up on the remote, gh is still talking to GitHub" from "we are
	// stuck somewhere upstream of the push". On a happy-path run this
	// fires a fraction of a second before EventPROpened; on a CreatePR
	// failure, it remains the last positive signal before
	// EventPRCreationFailed.
	p.emit(BrokerEvent{
		Type:      EventPRPushed,
		TaskID:    e.TaskID,
		RunID:     e.TaskID,
		TicketID:  e.TicketID,
		State:     e.State,
		Stage:     e.Stage,
		Branch:    branch,
		Timestamp: time.Now(),
	})

	// Context detached from Run ctx for the same reason as ListPRs —
	// see the shield rationale above.
	createCtx, cancelCreate := context.WithTimeout(context.WithoutCancel(ctx), prAutoCreateTimeout)
	result, err := p.gh.CreatePR(createCtx, github.CreatePRRequest{
		Title: title,
		Body:  body,
		Head:  branch,
		Base:  p.base,
	})
	cancelCreate()
	if err != nil {
		logger.ErrorContext(ctx, "pr auto-opener: create pr failed",
			"branch", branch, hclog.KeyError, err)
		p.emitFailure(ctx, e, branch, fmt.Sprintf("create: %v", err))
		return
	}

	logger.InfoContext(ctx, "pr auto-opener: pr opened",
		"pr_number", result.Number, "pr_url", result.URL)
	// Persist the PR number + baseline "open" state to the RunStore
	// BEFORE emitting EventPROpened. See the matching comment on the
	// existing-PR branch above — this is the only place the broker
	// learns the PR number for the run, and PRPollerSink.ActiveRuns
	// now gates on PRNumber > 0 to avoid burning GraphQL budget on
	// discovery polls for runs without a known PR.
	//
	// A freshly-created PR is always open — unlike the existing-PR
	// branch we don't need to read state from a snapshot. CreatePR
	// has no "already merged" path because gh would have returned an
	// error we'd have surfaced above.
	p.persistPRState(ctx, e.TaskID, result.Number, github.PRStateOpen)
	p.emitSuccess(ctx, e, branch, result.URL, result.Number)
	success = true
}

// persistPRState writes the freshly-observed PR number and lifecycle
// state onto the run's RunRecord.PRState. Called exactly once per
// successful PR creation (or re-discovery of an existing PR) so that
// PRPollerSink.ActiveRuns can see a non-zero PRNumber on the next tick
// and include the run in its poll set. Without this write, the
// poller's gating filter would silently skip the run forever and the
// OPEN → MERGED transition would never fire.
//
// `state` must reflect the lifecycle state GitHub reports for the PR
// right now:
//   - CreatePR just succeeded → PRStateOpen.
//   - ListPRs returned an existing PR (uses `--state all`) →
//     whatever pr.State is, including merged/closed for reruns after
//     the PR settled.
//
// Hard-coding PRStateOpen on the existing-PR path would regress a
// previously-observed merged/closed state back to "open" and re-admit
// the run to PRPollerSink's cleanup-cohort filter
// (prpoller.go: `LastState == merged → skip`), restarting cleanup
// phases that had already run. Empty state is treated as "no update" —
// RunStore.SetPRState preserves whatever the store already holds
// rather than zeroing it.
//
// Uses RunStore.SetPRState (narrow setter) rather than a Get→Upsert
// cycle. The production DoltStore implementation does the write as a
// single atomic JSON_SET statement that mutates only the pr_number and
// last_state keys inside the pr_state JSON blob, leaving every other
// key (poller-owned dedup slices, timestamps, comment_iterations) and
// every other column (merge_cleanup_state, state, stage, retry_count,
// result-id columns) untouched. That closes two races a prior review
// flagged: (1) a full Get→Upsert round-trip would pull
// MergeCleanupState into memory and write it back verbatim, regressing
// any in-flight cleanup progress the MergeCleanupAgent advanced between
// our read and write; and (2) a naive SELECT-then-UPDATE
// implementation inside a transaction would still leave a window for a
// concurrent poller Upsert to commit between the SELECT and UPDATE,
// reverting SeenCommentIDs / SeenReviewIDs / CompletedCheckNames to
// the stale value the setter had read. The single-statement JSON_SET
// eliminates the read entirely — the DB merges the two target keys
// server-side, so there is no stale Go-side memory to write back.
//
// Failure handling: a SetPRState error is logged at WARN but does NOT
// block EventPROpened — the PR is already open on GitHub and the
// operator should still see the opening event. The warn log surfaces
// the state-persistence failure so it can be reconciled manually
// (e.g., by rerunning the compound stage once the store is reachable
// again). Store writes use context.WithoutCancel so a
// Cleanup-racing-handler scenario can't truncate the UPDATE.
func (p *PRAutoOpener) persistPRState(ctx context.Context, runID string, number int, state github.PRState) {
	logger := hclog.FromContext(ctx).With(
		hclog.KeyRunID, runID, "pr_number", number, "pr_state", string(state))

	// Shield the store I/O from the handler's Run-ctx cancellation
	// (see the same rationale on ListPRs/Push/CreatePR above). A 10s
	// ceiling is generous for a local Dolt write; the default in-mem
	// NoopRunStore returns immediately.
	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	if err := p.store.SetPRState(storeCtx, runID, number, string(state)); err != nil {
		logger.WarnContext(ctx,
			"pr auto-opener: persist pr state failed; pr opened but state not tracked",
			hclog.KeyError, err)
		return
	}
}

// fetchStageRecords pulls the run's StageHistory once. Returns nil on
// any failure (store miss, empty history). Logged at DEBUG — a missing
// history is expected on runs that haven't reached the store yet, and
// WARN would create noise.
//
// Split from the body-collection helpers so handleCompound can run
// one query and feed the results to multiple per-stage filters
// without doubling Dolt traffic on every PR open.
func (p *PRAutoOpener) fetchStageRecords(ctx context.Context, runID string) []StageRecord {
	logger := hclog.FromContext(ctx).With(hclog.KeyRunID, runID)
	records, err := p.store.StageHistory(ctx, runID)
	if err != nil {
		logger.DebugContext(ctx, "pr auto-opener: stage history unavailable", hclog.KeyError, err)
		return nil
	}
	return records
}

// bodiesFromRecords returns every successful stage article body for the
// requested stage in the input records, ordered most-recent-first
// (StageHistory's order). Records with the wrong stage, a non-zero
// exit code, or a blank ResultMessageID are skipped. NNTP fetch
// failures on individual records are logged at DEBUG and dropped from
// the result, matching the previous helper's "missing article is
// expected" stance.
//
// Records-in / bodies-out shape lets handleCompound feed one
// StageHistory result to both the implement and review filters
// without re-querying Dolt.
func (p *PRAutoOpener) bodiesFromRecords(ctx context.Context, records []StageRecord, stage protocol.Stage) []string {
	if len(records) == 0 {
		return nil
	}
	logger := hclog.FromContext(ctx).With("stage", string(stage))

	var bodies []string
	for _, rec := range records {
		if rec.Stage != stage || rec.ExitCode != 0 || strings.TrimSpace(rec.ResultMessageID) == "" {
			continue
		}
		fetchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		art, err := p.fetcher.Fetch(fetchCtx, rec.ResultMessageID)
		cancel()
		if err != nil {
			logger.DebugContext(ctx, "pr auto-opener: fetch stage article failed",
				hclog.KeyRunID, rec.RunID,
				"message_id", rec.ResultMessageID, hclog.KeyError, err)
			continue
		}
		bodies = append(bodies, art.Body)
	}
	return bodies
}

// emitSuccess fires an EventPROpened with the PR coordinates set so
// downstream observers can deep-link without a round-trip. Branch is
// populated alongside PR coordinates so TUI consumers can render the
// "branch -> PR" relationship without re-deriving the branch from
// TaskID.
func (p *PRAutoOpener) emitSuccess(_ context.Context, e BrokerEvent, branch string, url string, number int) {
	p.emit(BrokerEvent{
		Type:      EventPROpened,
		TaskID:    e.TaskID,
		RunID:     e.TaskID,
		TicketID:  e.TicketID,
		State:     e.State,
		Stage:     e.Stage,
		Branch:    branch,
		PRNumber:  number,
		PRURL:     url,
		Timestamp: time.Now(),
	})
}

// emitFailure fires an EventPRCreationFailed carrying the branch (when
// known) and the diagnostic message in PRFailureReason. PRURL is left
// empty so downstream observers can continue to treat it as an actual
// URL across every event type without sniffing for "http" prefixes to
// disambiguate failure reasons from real deep-links. Branch (when known)
// is propagated through the dedicated field so observers don't need to
// parse the failure reason to identify the branch.
func (p *PRAutoOpener) emitFailure(_ context.Context, e BrokerEvent, branch string, reason string) {
	p.emit(BrokerEvent{
		Type:            EventPRCreationFailed,
		TaskID:          e.TaskID,
		RunID:           e.TaskID,
		TicketID:        e.TicketID,
		State:           e.State,
		Stage:           e.Stage,
		Branch:          branch,
		PRFailureReason: reason,
		Timestamp:       time.Now(),
	})
}

// pickLatestPR returns the PR with the most recent CreatedAt from the
// non-empty slice. When CreatedAt ties, the highest PR number wins —
// GitHub monotonically allocates numbers so this is the "newer" PR.
func pickLatestPR(prs []github.PRSnapshot) github.PRSnapshot {
	best := prs[0]
	for _, pr := range prs[1:] {
		switch {
		case pr.CreatedAt.After(best.CreatedAt):
			best = pr
		case pr.CreatedAt.Equal(best.CreatedAt) && pr.Number > best.Number:
			best = pr
		}
	}
	return best
}

// buildPRContent derives a PR title and body from the ticket ID, ticket title,
// an optional ticket URL prefix, and the markdown bodies of the run's
// implement/review articles. Missing bodies degrade gracefully to a
// short default — the PR still opens with enough context to be useful.
//
// Title format: "<ticketID>: <sanitized ticket title>". When the ticket
// fetch fails, falls back to the most recent implement summary.
//
// Body format:
//
//	## Summary
//	<most recent summary from implement>
//
//	## Iteration history (if > 1 iteration)
//	- <summary 1>
//	- <summary 2>
//	...
//
//	## Review
//	<review body excerpt>
//	Closes <ticketURLPrefix><ticketID>
func buildPRContent(ticketID, ticketTitle, ticketURLPrefix, branch string, implBodies []string, reviewBody string) (string, string) {
	title := deriveTitle(ticketID, ticketTitle, implBodies)

	var sb strings.Builder
	sb.WriteString("## Summary\n\n")

	var mostRecentImpl string
	if len(implBodies) > 0 {
		mostRecentImpl = implBodies[0]
	}

	summary := extractSection(mostRecentImpl, "Summary")
	if summary == "" {
		summary = firstParagraph(mostRecentImpl)
	}
	if summary == "" {
		summary = fmt.Sprintf("Honeycomb pipeline run for branch `%s`.", branch)
	}
	sb.WriteString(summary)
	sb.WriteString("\n\n")

	if len(implBodies) > 1 {
		sb.WriteString("## Iteration history\n\n")
		// implBodies is most-recent-first; iteration history should be
		// chronological (oldest-first).
		for i := len(implBodies) - 1; i >= 0; i-- {
			iterSummary := extractSection(implBodies[i], "Summary")
			if iterSummary == "" {
				iterSummary = firstProseLine(implBodies[i])
			}
			// Collapse to a single line — extractSection can return
			// multi-paragraph markdown, and embedding `\n` inside a
			// `- %s` bullet drops every continuation line out of the
			// list. Take the first paragraph, then flatten remaining
			// newlines so the bullet renders as one item even when the
			// implement summary was wrapped across lines.
			iterSummary = bulletizeSummary(iterSummary)
			if iterSummary != "" {
				fmt.Fprintf(&sb, "- %s\n", iterSummary)
			}
		}
		sb.WriteString("\n")
	}

	if trimmedReview := strings.TrimSpace(reviewBody); trimmedReview != "" {
		sb.WriteString("## Review\n\n")
		// Cap the review excerpt so enormous review articles don't
		// dump 50 KB of markdown into every PR body. 2 KB is enough
		// for a summary + verdict and keeps the PR readable.
		//
		// Truncation runs on the rune boundary — slicing by byte index
		// could cut mid-rune and produce invalid UTF-8 in the PR body
		// when review markdown contains non-ASCII (e.g. the "…" glyph
		// in prior Copilot reviews, code fences with Unicode comments,
		// author names with diacritics).
		excerpt := truncateUTF8(trimmedReview, 2048)
		if excerpt != trimmedReview {
			excerpt += "\n…\n"
		}
		sb.WriteString(excerpt)
		sb.WriteString("\n\n")
	}

	if strings.TrimSpace(ticketID) != "" {
		if strings.TrimSpace(ticketURLPrefix) != "" {
			fmt.Fprintf(&sb, "Closes %s%s\n", ticketURLPrefix, ticketID)
		} else {
			fmt.Fprintf(&sb, "Ticket: %s\n", ticketID)
		}
	}

	sb.WriteString("\n🤖 Generated by Honeycomb\n")
	return title, sb.String()
}

// deriveTitle builds a PR title from the ticket and implement body.
// Preference order: the fetched ticket title (verbatim), then first
// non-header, non-empty line of most recent implBody (sanitized), then
// "honeycomb: <ticketID>". Trims to 72 runes to fit the commit-message
// subject line convention GitHub renders.
//
// In every branch where the ticketID is known, the returned title is
// prefixed with "<ticketID>: " so reviewers can grep PRs by ticket and
// the merged commit subject carries the identifier. The prose-fallback
// branch detects an existing "<ticketID>: " prefix on the source line
// and reuses it rather than double-prefixing.
//
// Sanitization applies ONLY on the prose-fallback path. The ticket
// title is authoritative metadata fetched from the ticket tracker —
// stripping "Re:" / "Address feedback" out of it would corrupt
// legitimate ticket titles that happen to begin with those words.
// Pipeline-internal iteration markers only appear in pipeline-generated
// prose (handoff summaries, route-back articles), never in tickets.
func deriveTitle(ticketID, ticketTitle string, implBodies []string) string {
	const maxLen = 72

	prefix := ""
	if strings.TrimSpace(ticketID) != "" {
		prefix = ticketID + ": "
	}

	if trimmed := strings.TrimSpace(ticketTitle); trimmed != "" {
		// Authoritative ticket title: pass through verbatim (only
		// surrounding whitespace removed). No prefix-stripping — see
		// the doc comment above.
		title := prefix + trimmed
		return truncateUTF8Runes(title, maxLen)
	}

	// Fallback path: most recent successful implement summary.
	// Preserve the ticket ID prefix so reviewers can still identify
	// the PR by ticket when the ticket fetch failed. If the prose
	// already carries the prefix, reuse it to avoid "hc-XXX: hc-XXX:".
	if len(implBodies) > 0 {
		if line := firstProseLine(implBodies[0]); line != "" {
			sanitized := sanitizeTitle(line)
			if prefix != "" && !strings.HasPrefix(sanitized, prefix) {
				sanitized = prefix + sanitized
			}
			return truncateUTF8Runes(sanitized, maxLen)
		}
	}

	if strings.TrimSpace(ticketID) != "" {
		return "honeycomb: " + ticketID
	}
	return "honeycomb: auto-opened pipeline run"
}

// truncateUTF8Runes truncates s to at most maxRunes, adding an ellipsis
// if truncated. Slicing is done on rune boundaries to ensure valid UTF-8.
func truncateUTF8Runes(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes-1]) + "…"
}

// sanitizeTitle strips pipeline-internal iteration markers and
// common prefixes from a title string.
//
// Used ONLY for prose-fallback titles (firstProseLine of an implement
// body). NOT applied to authoritative fetched ticket titles — see
// deriveTitle. The markers stripped here are pipeline-internal
// conventions ("Re:", "Address feedback") emitted by route-back /
// review-rejection prose; tickets in the upstream tracker do not use
// these prefixes.
func sanitizeTitle(s string) string {
	s = strings.TrimSpace(s)
	// Strip "Re: " prefixes (common in routed feedback articles)
	for strings.HasPrefix(strings.ToLower(s), "re:") {
		s = strings.TrimSpace(s[3:])
	}
	// Strip common iteration markers
	markers := []string{
		"Address rejection feedback",
		"Address the rejection feedback",
		"Address feedback",
	}
	for _, m := range markers {
		if !strings.HasPrefix(strings.ToLower(s), strings.ToLower(m)) {
			continue
		}
		// After removing the marker, common joiner words may follow:
		// "Address feedback: ...", "Address feedback for ...",
		// "Address feedback by ...", "Address feedback on ...". Strip
		// the joiner and any surrounding whitespace so the resulting
		// title reads cleanly. Order matters: TrimLeft eats the space
		// between marker and joiner, then TrimPrefix removes the
		// joiner ("for ", "by ", "on ") — without leading space, since
		// the space is gone — and the colon variant.
		s = s[len(m):]
		s = strings.TrimLeft(s, " \t")
		s = strings.TrimPrefix(s, ":")
		s = strings.TrimLeft(s, " \t")
		switch {
		case strings.HasPrefix(s, "for "):
			s = s[len("for "):]
		case strings.HasPrefix(s, "by "):
			s = s[len("by "):]
		case strings.HasPrefix(s, "on "):
			s = s[len("on "):]
		}
		s = strings.TrimSpace(s)
	}
	return s
}

// truncateUTF8 returns s clipped to at most maxBytes bytes, aligned to
// the rune boundary just below that cap so the result stays valid
// UTF-8. Short inputs round-trip unchanged; multi-byte runes that would
// straddle the cap are dropped entirely rather than cut mid-sequence.
// Used as a small helper so byte-budget call sites (the 2 KB review
// excerpt in particular) don't have to repeat the rune-walk.
func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	// utf8.RuneStart on s[i] is true only at the first byte of a rune;
	// walk backwards from the byte cap until we hit one, then slice
	// there. In the worst case (a 4-byte rune straddling the cap) we
	// drop at most 3 bytes of the input.
	i := maxBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

// firstProseLine returns the first non-empty, non-header, non-bullet
// line of markdown. Used to draft a one-line PR title from the
// implement article.
func firstProseLine(md string) string {
	for line := range strings.SplitSeq(md, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			continue
		}
		if strings.HasPrefix(trimmed, "- ") || strings.HasPrefix(trimmed, "* ") {
			continue
		}
		if strings.HasPrefix(trimmed, "|") {
			continue
		}
		return trimmed
	}
	return ""
}

// bulletizeSummary collapses an iteration summary into a single-line
// string safe to drop into a `- %s` bullet. extractSection can return
// multi-paragraph markdown, and embedding `\n` inside a list item makes
// every continuation line fall out of the bullet on render. Reusing
// firstParagraph (which already joins lines with single spaces) gives
// us the leading paragraph as one string; trimming guards against a
// trailing newline that would re-introduce the broken-bullet shape.
func bulletizeSummary(s string) string {
	return strings.TrimSpace(firstParagraph(s))
}

// firstParagraph returns the first non-empty paragraph of markdown,
// skipping leading headers. Used as a fallback for the PR body's
// Summary section when no ### Summary heading is present.
func firstParagraph(md string) string {
	var out []string
	started := false
	for line := range strings.SplitSeq(md, "\n") {
		trimmed := strings.TrimSpace(line)
		if !started {
			if trimmed == "" {
				continue
			}
			if strings.HasPrefix(trimmed, "#") {
				continue
			}
			started = true
		} else if trimmed == "" {
			break
		}
		out = append(out, trimmed)
	}
	return strings.Join(out, " ")
}

// extractSection returns the body of a markdown section whose heading
// matches `name` (case-insensitively, ignoring the leading `#`s).
// Returns "" when no matching heading is found. The section ends at
// the next heading of equal or higher level, or end of input.
//
// Used to pull a "Summary" or "Decisions" section out of a stage
// article for the PR body, matching the conventions in
// prompts/implement.md.
func extractSection(md, name string) string {
	lines := strings.Split(md, "\n")
	target := strings.ToLower(strings.TrimSpace(name))
	startIdx := -1
	startLevel := 0
	for i, line := range lines {
		trimmed := strings.TrimLeft(line, " \t")
		if !strings.HasPrefix(trimmed, "#") {
			continue
		}
		level := 0
		for level < len(trimmed) && trimmed[level] == '#' {
			level++
		}
		heading := strings.ToLower(strings.TrimSpace(trimmed[level:]))
		// Drop trailing punctuation from headings like "## Summary:".
		heading = strings.TrimRight(heading, ":")
		if heading == target {
			startIdx = i + 1
			startLevel = level
			break
		}
	}
	if startIdx < 0 {
		return ""
	}
	var out []string
	for _, line := range lines[startIdx:] {
		trimmed := strings.TrimLeft(line, " \t")
		if strings.HasPrefix(trimmed, "#") {
			level := 0
			for level < len(trimmed) && trimmed[level] == '#' {
				level++
			}
			if level <= startLevel {
				break
			}
		}
		out = append(out, line)
	}
	return strings.TrimSpace(strings.Join(out, "\n"))
}
