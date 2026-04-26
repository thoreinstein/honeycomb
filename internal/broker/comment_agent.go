package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// defaultMaxCommentIterations caps how many automated responses the
// PR Comments Agent will issue against a single comment-thread root
// across the run's lifetime. Chosen as the smallest value that still
// allows a "bot fixes typo, reviewer acknowledges, bot confirms
// mergeability" loop to complete without giving a second bot enough
// rope to drive the agent in circles. Exposed as a var (not const)
// so tests can lower it to 1 without replicating the guard logic.
var defaultMaxCommentIterations = 2

// TriageAction is the LLM's classification of a single PR comment.
// Callers route on this value to decide whether to apply a fix, post
// an explanatory reply, or open a follow-up ticket.
type TriageAction string

const (
	// TriageApply indicates the comment requests a code change the
	// agent should attempt automatically. The verdict's FixPrompt is
	// handed to the code-fixer subagent; its output is committed and
	// pushed to the run's branch.
	TriageApply TriageAction = "APPLY"
	// TriageReply indicates the comment is asking for an explanation
	// or architectural context that can be answered in-thread without
	// touching code. The verdict's ReplyBody is posted verbatim.
	TriageReply TriageAction = "REPLY"
	// TriageDefer indicates the comment raises an out-of-scope
	// concern worth tracking but not worth blocking the PR on. A
	// follow-up ticket is created and an acknowledging reply posted.
	TriageDefer TriageAction = "DEFER"
)

// TriageRequest is the bundle of context handed to a Triager for a
// single PR comment or review. The Triager uses this to decide the
// action and draft the response body / fix prompt.
//
// Article bodies are expensive to assemble (each is an NNTP fetch),
// so the PRCommentsAgent only fills this with the most recent
// successful Implement/Analyze/Refine articles — the bare minimum
// the LLM needs to ground an answer in the actual implementation.
type TriageRequest struct {
	RunID         string
	TicketID      string
	PRNumber      int
	CommentID     string
	CommentAuthor string
	CommentBody   string
	// CommentPath, CommentLine are populated only for inline review
	// comments anchored to a file diff; empty/zero for issue-style
	// comments. The Triager uses them to include a snippet of the
	// relevant file in its prompt when they are set.
	CommentPath string
	CommentLine int
	// ThreadRoot is the GraphQL node-ID identifier for the
	// comment thread; for inline replies it's the top-level
	// comment ID, for issue comments it's the comment's own ID.
	// Used as the loop-guard key. Empty when the event carried
	// no usable identifier (in which case the agent skips it).
	ThreadRoot string
	// ReplyInReplyToCommentID is the integer REST `comment_id` the
	// agent hands to PRCommentReplier.AddReply for the documented
	// `POST /repos/{o}/{r}/pulls/{n}/comments/{comment_id}/replies`
	// endpoint. It is the legacy numeric REST id, NOT the GraphQL
	// node-ID — GitHub's REST router only accepts integer ids on the
	// replies endpoint. The set of IDs that can legally appear here
	// is narrower than ThreadRoot's:
	//
	//   - For inline review comments (PRCommentPath != ""), this is
	//     the parent's REST id (PRCommentInReplyToRESTID) when this
	//     comment continues a thread, or this comment's own REST id
	//     (PRCommentRESTID) when it is the thread root.
	//   - For issue-style PR comments (PRCommentPath == "") and
	//     formal PR reviews (EventPRReviewed), this is zero so
	//     AddReply posts a top-level PR comment via `gh pr comment`.
	//     Review IDs and issue-comment REST ids are NOT valid
	//     `comment_id`s for the review-comments reply endpoint, so
	//     passing them would 404 / 422 the call.
	//
	// ThreadRoot keeps using the GraphQL node-ID for loop-guard
	// dedup so the in-memory and persisted "seen" sets stay stable
	// across the v3/v4 API surface; only the wire value for the
	// reply call uses the integer REST id.
	ReplyInReplyToCommentID int64
	// Branch is the run's git branch so the Triager can reference
	// the worktree path if it needs to read files directly.
	Branch string
	// Articles carries the run's most recent successful stage
	// outputs (Refine / Analyze / Implement / Review) so the LLM
	// can ground its response in the original spec and plan. Order
	// is newest-first by stage recency.
	Articles []protocol.Article
}

// TriageVerdict is the Triager's decision plus any drafted response.
// Exactly one of ReplyBody / FixPrompt / DeferTitle is populated,
// matching the Action:
//
//   - Action=APPLY:  FixPrompt must be non-empty; ReplyBody optional.
//   - Action=REPLY:  ReplyBody must be non-empty.
//   - Action=DEFER:  DeferTitle and ReplyBody must be non-empty.
//
// Reason is a human-readable justification the agent persists in the
// audit log so operators can inspect why the LLM chose its branch.
type TriageVerdict struct {
	Action     TriageAction
	Reason     string
	ReplyBody  string
	FixPrompt  string
	DeferTitle string
	// DeferLabels lets the Triager attach labels when opening a
	// follow-up ticket (e.g. "out-of-scope", "enhancement"). Nil is
	// fine — the beads client treats it as "no labels".
	DeferLabels []string
}

// Triager classifies a PR comment and drafts the response the agent
// should take. Implementations wrap an LLM; tests pass a fake whose
// Triage method returns deterministic verdicts.
type Triager interface {
	Triage(ctx context.Context, req TriageRequest) (TriageVerdict, error)
}

// PRCommentReplier posts a reply to a PR comment thread on GitHub.
// Narrow consumer-side contract so the comment agent can be tested
// without a real gh binary. Production callers pass *github.Client.
type PRCommentReplier interface {
	// AddReply posts a comment to PR `number`. When
	// `inReplyToCommentID` is non-zero, the reply is attached as a
	// threaded response to the referenced inline review comment via
	// GitHub's documented `POST /repos/{o}/{r}/pulls/{n}/comments/
	// {comment_id}/replies` endpoint; the value is the legacy numeric
	// REST id of the review comment (NOT the GraphQL node-ID — see
	// hc-4ni.17 review feedback). A zero `inReplyToCommentID` means a
	// top-level issue-style comment on the PR.
	AddReply(ctx context.Context, number int, inReplyToCommentID int64, body string) error
}

// TicketCreator opens a follow-up issue in the ticket tracker. Used
// when the Triager decides a comment is worth tracking but out of
// scope for the current PR. Narrow consumer-side interface so the
// comment agent doesn't pull in the whole beads client surface.
type TicketCreator interface {
	// Create opens a new ticket and returns its ID. The parentID
	// (when non-empty) is recorded as a `discovered-from:<id>`
	// dependency so operators can trace which PR surfaced the work.
	Create(ctx context.Context, req TicketCreateRequest) (string, error)
}

// TicketCreateRequest is the payload for TicketCreator.Create. Kept
// minimal so every tracker adapter can implement it; additional
// fields (priority, type) can be added without breaking callers.
type TicketCreateRequest struct {
	Title    string
	Body     string
	Labels   []string
	ParentID string
}

// CodeFixer runs a subagent that edits the worktree in response to a
// feedback prompt, then commits and pushes the changes. Returns the
// commit SHA on success. A real implementation shells out to
// `hc agent` against an NNTP assignment article; tests pass a fake
// that records the prompt and stages a dummy commit.
//
// Splitting this from the agent itself keeps the comment-agent loop
// deterministic and testable — the actual subagent process lives
// behind a one-method contract, and the worktree/git plumbing
// becomes a plugin point rather than hard-coded into the event loop.
type CodeFixer interface {
	// Fix runs the subagent against the given branch/worktree with
	// the Triager's FixPrompt. The implementation is responsible for
	// committing its changes and pushing them to the remote. Return
	// ("", nil) when the subagent ran but made no changes (that is
	// not an error — the agent posts a reply explaining why no fix
	// was applied).
	Fix(ctx context.Context, req CodeFixRequest) (CodeFixResult, error)
}

// CodeFixRequest is the payload handed to CodeFixer.Fix. A single
// Fix invocation may carry one OR many FixContext entries — the
// PRCommentsAgent's APPLY-batching flush coalesces every APPLY
// triage verdict surfaced during a single PR poller tick into a
// single subagent invocation, producing one git commit and one push
// for the whole batch.
//
// Fixes must be non-empty. Per-fix anchor metadata (CommentPath /
// CommentLine) lets the runner ground its prompt against the right
// file without searching the repo; empty Path on any element means
// "decide for yourself".
type CodeFixRequest struct {
	RunID    string
	TicketID string
	Branch   string
	// Fixes is the ordered list of comment-driven instructions the
	// runner must apply atomically. The agent buffers these per
	// (run, PR) and flushes on the EventPRPollerTick boundary; the
	// SubagentCodeFixer hands the whole slice to the runner so the
	// LLM sees every instruction in one prompt.
	Fixes []FixContext
}

// FixContext is the per-comment payload bundled into a CodeFixRequest.
// Originally per-comment (one CodeFixRequest carried one FixContext);
// the batch flush groups these by (RunID, PRNumber) so the subagent
// can apply N fixes in a single invocation.
type FixContext struct {
	// CommentID is the GraphQL node-ID of the originating comment /
	// review thread root. The agent uses it to (a) mark the comment
	// as seen via AppendSeenCommentIDs once the batch lands, (b)
	// reply individually to each comment with the batch commit SHA,
	// and (c) bump CommentIterations under the right loop-guard key.
	CommentID string
	// FixPrompt is the Triager-drafted instruction the subagent
	// executes. Carries reviewer-supplied snippets verbatim — log
	// at DEBUG, never INFO.
	FixPrompt string
	// CommentPath / CommentLine anchor the fix at a specific file +
	// line when present. Empty path means the prompt is self-
	// contained or refers to a non-file concern (e.g. a top-level
	// PR comment about overall design).
	CommentPath string
	CommentLine int
	// ReplyInReplyToCommentID is the legacy numeric REST `comment_id`
	// the agent passes to PRCommentReplier.AddReply when posting the
	// batch's per-comment confirmation. Mirrors the field on
	// TriageRequest with the same wire-only / loop-guard split:
	// ThreadRoot (GraphQL) is the dedup key, this int is the REST id
	// the v3 replies endpoint accepts. Zero for issue-style comments
	// and review summaries.
	ReplyInReplyToCommentID int64
}

// CodeFixResult is CodeFixer.Fix's outcome. CommitSHA is the SHA of
// the new commit the subagent pushed; empty means "nothing to
// commit". NoChange is true when the subagent explicitly decided the
// request was already satisfied (distinct from "tool failed"). When
// NoChange is true the agent posts ReplyBody (or a default) rather
// than silently dropping the feedback.
type CodeFixResult struct {
	CommitSHA string
	NoChange  bool
	// ReplyBody lets the subagent override the default "Applied
	// your suggestion" confirmation with a more detailed message
	// (e.g. "Applied the fix; rationale: ..."). Empty means use the
	// agent's default phrasing.
	ReplyBody string
}

// PRCommentsAgent listens for pr_commented / pr_reviewed events,
// triages each via an LLM, and routes the decision to one of three
// handlers (apply, reply, defer). Wired via an Observer the same
// way PRAutoOpener is — no direct broker coupling — and idempotent
// per (runID, commentID): a comment the agent has already processed
// is skipped, and a thread that has hit the iteration ceiling is
// also skipped with an audit-log entry.
//
// Failure mode: any handler error emits a diagnostic log, and the
// event is NOT marked processed for dedup purposes — so the next
// poller tick picks up the same event and retries naturally. This
// is the symmetric complement of the "mark processed on success"
// rule in handleEvent; together they guarantee at-least-once
// dispatch semantics without a persistent queue. No event is
// emitted onto the broker observer stream — the agent is read-only
// from the broker's event perspective. A follow-up design could add
// an EventPRCommentHandled event, but the initial pass keeps the
// surface minimal.
type PRCommentsAgent struct {
	observer *Observer
	store    RunStore
	fetcher  NNTPFetcher
	triager  Triager
	replier  PRCommentReplier
	tickets  TicketCreator
	fixer    CodeFixer
	emit     func(BrokerEvent)

	repo string

	// selfLogin is the GitHub login of the gh CLI's authenticated user
	// — i.e. the identity the agent itself posts under. Used by
	// selfAuthorGate to drop events the agent generated, preventing
	// self-loops where its own reply re-fires the comment pipeline.
	// Empty when identity resolution failed at startup; in that case
	// the gate is omitted from the chain, the agent runs without
	// self-author filtering, and a WARN is logged at boot. Trim and
	// equality compare are case-sensitive because GitHub treats
	// logins as case-preserving identifiers (canonical form is what
	// the API returns).
	selfLogin string

	// processStartTime is the agent's wall-clock instant of
	// construction (or the WithPRCommentsClock-supplied "now" at
	// construction). The baseline-cutoff gate compares it against
	// each cohort event's Timestamp to decide whether the activity
	// predates the agent's process by more than baselineCutoff. A
	// process restart resets this, which is the intended posture —
	// each new agent lifetime gets a fresh "what's recent" frame so
	// long-offline daemons catch up against their actual restart
	// time, not the prior process's start. See hc-4ni.20.
	processStartTime time.Time

	// baselineCutoff is the maximum age (relative to processStartTime)
	// a BaselineResetCohort event may carry before the cutoff gate
	// drops it. Zero disables the gate entirely so an operator can
	// opt cohort events back into full processing. Negative values
	// are coerced to zero by WithPRCommentsBaselineCutoffWindow.
	baselineCutoff time.Duration

	// nowFunc lets tests inject a deterministic clock for capturing
	// processStartTime at construction; production uses time.Now.
	// Same posture as Translator.now — a single clock source per
	// agent so the gate's age math is internally consistent. The
	// cutoff gate and the gate-drop log line both compute event age
	// against processStartTime (not nowFunc()), so the audit log and
	// the gate decision can never disagree about how old an event was.
	nowFunc func() time.Time

	// maxIterations is the per-thread ceiling on automated responses.
	// Defaults to defaultMaxCommentIterations.
	maxIterations int

	// gates is the ordered chain of intake filters run before the
	// triager. A gate that returns dropped=true short-circuits the
	// rest of the pipeline (triage, dispatch, iteration bump);
	// handleEvent still marks the event as seen in-memory and
	// persists it via markEventSeen so a future restart / baseline
	// reset does not re-emit it. Order matters: gates earlier in the
	// slice run first, so the cheapest / highest-precedence checks
	// (e.g. self-author) come before disk-touching ones (terminal
	// PR state lookup is performed after the RunRecord fetch and is
	// part of handleEvent's main flow rather than a gate, because
	// gates run on the BrokerEvent envelope alone).
	gates []CommentGate

	// processed tracks (runID, commentID) pairs the agent handled
	// in-memory this lifetime. A restart repopulates the dedup via
	// the RunStore's pr_state.seen_comment_ids (written by the
	// poller), so an in-memory miss does not cause a double-fire.
	mu        sync.Mutex
	processed map[string]bool
}

// CommentGate is a pre-triage filter that decides whether an event
// should be dropped before the agent does any context assembly /
// LLM work. Returning dropped=true with a non-empty reason logs an
// INFO line and marks the event seen so it does not re-fire after a
// restart; reason is included as a structured log field. A nil gate
// is a no-op and is safe to omit from the chain.
//
// Gates operate on the BrokerEvent envelope only — they do NOT see
// the RunRecord. Cross-record checks (e.g. terminal PR state) live
// in handleEvent after the store fetch, not in a gate, because the
// gate chain runs before any disk I/O. Keeping gates pure makes the
// chain cheap to evaluate and easy to test.
type CommentGate func(e BrokerEvent) (dropped bool, reason string)

// PRCommentsAgentOption configures a PRCommentsAgent.
type PRCommentsAgentOption func(*PRCommentsAgent)

// WithPRCommentsMaxIterations overrides the per-thread automated-
// response ceiling. Values below 1 are coerced to 1 so the agent
// is always willing to post at least one reply — setting it to 0
// would disable the agent entirely, which is what the absence of
// the feature's wiring is for.
func WithPRCommentsMaxIterations(n int) PRCommentsAgentOption {
	return func(a *PRCommentsAgent) {
		if n < 1 {
			n = 1
		}
		a.maxIterations = n
	}
}

// WithPRCommentsSelfLogin wires the GitHub login the agent itself
// posts under. When non-empty, the agent installs a self-author
// gate that drops any pr_commented / pr_reviewed event whose author
// matches login (case-sensitive — GitHub logins are
// case-preserving). Whitespace-only values are treated as unset so
// a misconfigured operator value does not silently match every
// comment whose author is empty.
//
// Empty / whitespace-only login disables the gate; the agent runs
// without self-author filtering. The pipeline wiring logs WARN at
// boot when identity resolution fails so operators can observe the
// degraded mode.
func WithPRCommentsSelfLogin(login string) PRCommentsAgentOption {
	return func(a *PRCommentsAgent) {
		login = strings.TrimSpace(login)
		if login == "" {
			return
		}
		a.selfLogin = login
		a.gates = append(a.gates, selfAuthorGate(login))
	}
}

// selfAuthorGate returns a CommentGate that drops any event whose
// author equals login. The gate compares against
// commentAuthorFor(e), which already centralises the
// PRCommentAuthor / PRReviewAuthor pick per event type — so adding
// a new event variant later only requires updating
// commentAuthorFor, not this gate. login is captured by value so
// the closure is safe to share across goroutines.
func selfAuthorGate(login string) CommentGate {
	return func(e BrokerEvent) (bool, string) {
		if commentAuthorFor(e) != login {
			return false, ""
		}
		return true, "self-authored event"
	}
}

// WithPRCommentsBaselineCutoffWindow installs the cohort-cutoff gate
// (hc-4ni.20). When window > 0 the gate drops any event whose
// `BaselineResetCohort` is true AND whose Timestamp predates the
// agent's process-start by more than window — i.e. activity the
// translator surfaced as part of a baseline-reset cohort that
// nonetheless predates the current agent lifetime by enough to
// suggest it has already been handled (or overtaken by subsequent
// commits) on a prior run. Non-cohort events flow through the gate
// unchanged so a genuinely-new comment that happens to land at the
// same poll cadence is never dropped.
//
// A zero or negative window disables the gate entirely; the agent
// processes every cohort event regardless of age. This is the
// "operator wants to catch up the full backlog" escape hatch.
func WithPRCommentsBaselineCutoffWindow(window time.Duration) PRCommentsAgentOption {
	return func(a *PRCommentsAgent) {
		if window <= 0 {
			a.baselineCutoff = 0
			return
		}
		a.baselineCutoff = window
	}
}

// WithPRCommentsClock injects a deterministic clock source for the
// agent's age math. Tests use this to pin processStartTime without
// sleeping; production callers should leave it at the default
// time.Now. The supplied function is called once at construction to
// capture processStartTime — both the cutoff gate and the gate-drop
// log line compute event age relative to that captured value, so
// later clock advances do not change what the gate or the log emits.
// A nil function is a no-op so the option can be conditionally
// applied without nil-guard ceremony.
func WithPRCommentsClock(now func() time.Time) PRCommentsAgentOption {
	return func(a *PRCommentsAgent) {
		if now == nil {
			return
		}
		a.nowFunc = now
	}
}

// baselineCutoffGate returns a CommentGate that drops cohort-flagged
// events whose Timestamp predates the agent's process-start by more
// than window. When window <= 0 the gate is a no-op so the option
// stays composable: WithPRCommentsBaselineCutoffWindow(0) installs
// no filtering. Non-cohort events always pass through. The gate
// reports the dropped reason with the event's age in seconds (rounded
// to a whole second) so the audit log carries operator-actionable
// context without needing a second log line.
func baselineCutoffGate(processStart time.Time, window time.Duration) CommentGate {
	return func(e BrokerEvent) (bool, string) {
		if window <= 0 {
			return false, ""
		}
		if !e.BaselineResetCohort {
			return false, ""
		}
		// processStart - event.Timestamp == "how much earlier the
		// activity is than the agent's lifetime". A negative or zero
		// value means the activity is at or after process start, so
		// the gate does NOT drop it — that's the "long-offline
		// restart catching up on activity it missed" case the spec
		// (hc-4ni.20) explicitly preserves.
		age := processStart.Sub(e.Timestamp)
		if age <= window {
			return false, ""
		}
		return true, fmt.Sprintf("baseline-reset cohort event older than cutoff (age=%ds, window=%ds)",
			int64(age/time.Second), int64(window/time.Second))
	}
}

// NewPRCommentsAgent wires the agent. All eight dependencies are
// required — a nil in any slot would silently degrade to a different
// failure mode at runtime (e.g. no triager → infinite loops, no
// replier → silent drops). Rejecting nil at construction surfaces
// the misconfiguration at setup rather than on the first real event.
func NewPRCommentsAgent(
	observer *Observer,
	store RunStore,
	fetcher NNTPFetcher,
	triager Triager,
	replier PRCommentReplier,
	tickets TicketCreator,
	fixer CodeFixer,
	emit func(BrokerEvent),
	repo string,
	opts ...PRCommentsAgentOption,
) (*PRCommentsAgent, error) {
	switch {
	case observer == nil:
		return nil, errors.New("prcomments: observer is required")
	case store == nil:
		return nil, errors.New("prcomments: store is required")
	case fetcher == nil:
		return nil, errors.New("prcomments: fetcher is required")
	case triager == nil:
		return nil, errors.New("prcomments: triager is required")
	case replier == nil:
		return nil, errors.New("prcomments: replier is required")
	case tickets == nil:
		return nil, errors.New("prcomments: tickets is required")
	case fixer == nil:
		return nil, errors.New("prcomments: fixer is required")
	case emit == nil:
		return nil, errors.New("prcomments: emit callback is required")
	case strings.TrimSpace(repo) == "":
		return nil, errors.New("prcomments: repo is required")
	}
	a := &PRCommentsAgent{
		observer:      observer,
		store:         store,
		fetcher:       fetcher,
		triager:       triager,
		replier:       replier,
		tickets:       tickets,
		fixer:         fixer,
		emit:          emit,
		repo:          repo,
		nowFunc:       time.Now,
		maxIterations: defaultMaxCommentIterations,
		processed:     make(map[string]bool),
	}
	for _, o := range opts {
		o(a)
	}
	// Capture process-start AFTER options have applied so a
	// WithPRCommentsClock injection takes effect for the gate's age
	// math. Installing the cutoff gate at construction (rather than
	// inside WithPRCommentsBaselineCutoffWindow) means the option
	// order doesn't matter — clock vs. window can be set in either
	// sequence and the gate still binds the right "now".
	a.processStartTime = a.nowFunc()
	if a.baselineCutoff > 0 {
		a.gates = append(a.gates, baselineCutoffGate(a.processStartTime, a.baselineCutoff))
	}
	return a, nil
}

// Run consumes observer events until ctx is cancelled or the channel
// closes. Events are handled synchronously — each triage invocation
// is on the order of a single LLM call, so serialising keeps the
// worktree-mutating branch from two concurrent events racing each
// other into a dirty tree. Returns ctx.Err() on cancellation and nil
// on channel close.
func (a *PRCommentsAgent) Run(ctx context.Context) error {
	logger := hclog.FromContext(ctx)
	logger.InfoContext(ctx, "pr comments agent starting",
		"repo", a.repo,
		"max_iterations", a.maxIterations,
		"baseline_cutoff_window_seconds", int64(a.baselineCutoff/time.Second),
	)
	defer logger.InfoContext(ctx, "pr comments agent stopped")

	events := a.observer.Events()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e, ok := <-events:
			if !ok {
				return nil
			}
			if !a.shouldHandle(e) {
				continue
			}
			a.handleEvent(ctx, e)
		}
	}
}

// shouldHandle filters to the two event types the agent responds to.
// pr_commented covers both issue and inline review comments (with
// PRCommentPath distinguishing them); pr_reviewed covers formal
// reviews (APPROVED / CHANGES_REQUESTED / COMMENTED / DISMISSED).
func (a *PRCommentsAgent) shouldHandle(e BrokerEvent) bool {
	if strings.TrimSpace(e.TaskID) == "" {
		return false
	}
	switch e.Type {
	case EventPRCommented:
		return e.PRCommentID != ""
	case EventPRReviewed:
		// Skip DISMISSED reviews: they carry no actionable payload
		// and firing the LLM against them would bill the triage
		// quota for nothing.
		return e.PRReviewID != "" && !strings.EqualFold(e.PRReviewState, "DISMISSED")
	default:
		return false
	}
}

// handleEvent runs the per-event pipeline: dedup check → loop guard
// → context assembly → triage → action dispatch → iteration bump.
// Every failure path logs and returns; the per-event dedup cache is
// updated only on successful handling so a transient failure
// (network blip, LLM timeout) retries on the next poller tick
// without double-replying.
func (a *PRCommentsAgent) handleEvent(ctx context.Context, e BrokerEvent) {
	logger := hclog.FromContext(ctx).With(
		hclog.KeyRunID, e.TaskID, hclog.KeyTicketID, e.TicketID,
		"event", string(e.Type),
	)

	// Select the event ID (comment vs review) for the dedup key.
	eventID := eventIDFor(e)
	if eventID == "" {
		logger.DebugContext(ctx, "pr comments: skipping event with empty id")
		return
	}
	key := dedupKey(e.TaskID, eventID)

	a.mu.Lock()
	alreadyProcessed := a.processed[key]
	a.mu.Unlock()
	if alreadyProcessed {
		logger.DebugContext(ctx, "pr comments: already processed", "event_id", eventID)
		return
	}

	// Run the gate chain on the BrokerEvent envelope before any
	// disk I/O. A gate that returns dropped=true marks the event
	// seen (in-memory + persisted via markEventSeen) and short-
	// circuits the rest of the pipeline. The most important
	// production gate is the self-author filter — without it, a
	// reply the agent posts under its own gh token would round-trip
	// through the poller and re-fire the comment loop. Gates emit
	// INFO with the event author and reason so operators can audit
	// drops without enabling DEBUG.
	//
	// Cohort drops add structured metadata required by hc-4ni.20:
	// run_id / ticket_id / pr_number / event_type are already
	// present, so we attach event_age_seconds and the cohort flag so
	// an operator scanning INFO logs can confirm exactly which
	// activity the gate dropped without having to cross-reference
	// the poller's snapshot dump.
	//
	// event_age_seconds is computed against processStartTime (NOT
	// nowFunc()) so the field reports the SAME age the cohort gate
	// used to make its drop decision — see baselineCutoffGate, which
	// gates on processStart.Sub(e.Timestamp). Using nowFunc() here
	// caused the audit log to disagree with the gate's reason string
	// after the agent had been up for any non-zero time (review
	// feedback on hc-4ni.20). Clamp negative values to 0 for
	// real-time events whose timestamps are after agent startup so the
	// operator-facing field remains a non-negative "age" while staying
	// consistent with the gate's processStartTime-based math.
	if dropped, reason := a.applyGates(e); dropped {
		eventAge := a.processStartTime.Sub(e.Timestamp)
		if eventAge < 0 {
			eventAge = 0
		}
		logger.InfoContext(ctx, "pr comments: gate dropped event",
			"event_id", eventID,
			"reason", reason,
			"author", commentAuthorFor(e),
			"pr_number", e.PRNumber,
			"baseline_reset_cohort", e.BaselineResetCohort,
			"event_age_seconds", int64(eventAge/time.Second),
		)
		a.mu.Lock()
		a.processed[key] = true
		a.mu.Unlock()
		if err := a.markEventSeen(ctx, e.TaskID, e.Type, eventID); err != nil {
			// markEventSeen already wraps the underlying error; log
			// at WARN so a missing RunRecord (ErrRunNotFound for a
			// pruned run, surfacing as the wrapped get error) is
			// observable but does not block the gate. The next
			// poller tick will see the same event, hit the in-memory
			// dedup, and skip silently.
			logger.WarnContext(ctx, "pr comments: persist seen-id failed",
				hclog.KeyError, err, "event_id", eventID)
		}
		return
	}

	// Fetch the run record for loop-guard state and branch/ticket
	// metadata. A pruned run (ErrRunNotFound) means the operator
	// cancelled mid-poll; silently ignore.
	record, err := a.store.Get(ctx, e.TaskID)
	if err != nil {
		if errors.Is(err, ErrRunNotFound) {
			logger.DebugContext(ctx, "pr comments: run not found, skipping")
			return
		}
		logger.WarnContext(ctx, "pr comments: fetch run record failed", hclog.KeyError, err)
		return
	}

	// Intake gate: skip events for PRs in terminal states (merged or
	// closed). The worktree may already have been reaped by the merge-
	// cleanup agent, so a triage that lands on APPLY would fail to
	// commit; even pure REPLY/DEFER actions burn LLM budget on a PR
	// that no longer accepts changes. Marking the event as seen — both
	// in-memory and via the persisted PRState dedup slices — keeps the
	// translator from re-emitting the same event after a restart or a
	// baseline reset.
	//
	// Casing is normalised because the constant set in
	// internal/ticket/github is lowercase ("merged"/"closed") but a
	// future serializer change or hand-edited row could reintroduce
	// upper-case; the gate must not silently ignore those.
	if isTerminalPRState(record.PRState.LastState) {
		lastState := strings.ToLower(strings.TrimSpace(record.PRState.LastState))
		logger.InfoContext(ctx, "pr comments: skipping terminal pr",
			"pr_number", record.PRState.PRNumber,
			"last_state", lastState,
			"event_id", eventID,
		)
		a.mu.Lock()
		a.processed[key] = true
		a.mu.Unlock()
		if err := a.markEventSeen(ctx, record.RunID, e.Type, eventID); err != nil {
			logger.WarnContext(ctx, "pr comments: persist seen-id failed",
				hclog.KeyError, err, "event_id", eventID)
		}
		return
	}

	threadRoot := threadRootFor(e)
	iterKey := threadRoot
	already := record.PRState.CommentIterations[iterKey]
	if already >= a.maxIterations {
		logger.InfoContext(ctx, "pr comments: loop guard reached, skipping",
			"thread_root", threadRoot, "iterations", already, "max", a.maxIterations)
		return
	}

	req, err := a.assembleContext(ctx, record, e)
	if err != nil {
		logger.WarnContext(ctx, "pr comments: assemble context failed", hclog.KeyError, err)
		return
	}
	req.ThreadRoot = threadRoot
	req.ReplyInReplyToCommentID = replyInReplyToFor(e)

	verdict, err := a.triager.Triage(ctx, req)
	if err != nil {
		logger.WarnContext(ctx, "pr comments: triage failed", hclog.KeyError, err)
		return
	}

	logger.InfoContext(ctx, "pr comments: triage verdict",
		"action", string(verdict.Action),
		"thread_root", threadRoot,
		"reason", verdict.Reason,
	)

	// Instrument triage verdict.
	a.emitEvent(e, EventTriageVerdict, func(ev *BrokerEvent) {
		ev.TriageAction = string(verdict.Action)
		ev.ThreadRoot = threadRoot
		ev.Reason = truncate(verdict.Reason, 200)
	})

	ref, err := a.dispatch(ctx, req, verdict)
	if err != nil {
		logger.WarnContext(ctx, "pr comments: dispatch failed",
			"action", string(verdict.Action), hclog.KeyError, err)

		// Instrument dispatch failure.
		a.emitEvent(e, EventDispatchFailed, func(ev *BrokerEvent) {
			ev.Action = strings.ToLower(string(verdict.Action))
			ev.Error = truncate(err.Error(), 200)
			ev.Recoverable = false
		})
		return
	}

	// Instrument dispatch success.
	a.emitEvent(e, EventDispatchSucceeded, func(ev *BrokerEvent) {
		ev.Action = strings.ToLower(string(verdict.Action))
		ev.ArtifactRef = ref
	})

	// Mark processed BEFORE persisting the iteration bump so a
	// partial failure (iteration-bump succeeds, Upsert fails) still
	// deduplicates in-memory. The cost is a re-queried thread on
	// restart; the alternative (dedup only after successful
	// persist) risks double-firing on transient Dolt errors.
	a.mu.Lock()
	a.processed[key] = true
	a.mu.Unlock()

	if err := a.bumpIteration(ctx, record, iterKey); err != nil {
		logger.WarnContext(ctx, "pr comments: bump iteration failed", hclog.KeyError, err)
	}
}

// dispatch routes the verdict to the right handler. Each handler is
// responsible for emitting its own operational events (e.g. the
// reply posted, the ticket opened) and returning any error that
// should surface to the caller.
func (a *PRCommentsAgent) dispatch(ctx context.Context, req TriageRequest, v TriageVerdict) (string, error) {
	switch v.Action {
	case TriageApply:
		return a.handleApply(ctx, req, v)
	case TriageReply:
		return a.handleReply(ctx, req, v)
	case TriageDefer:
		return a.handleDefer(ctx, req, v)
	default:
		return "", fmt.Errorf("prcomments: unknown triage action %q", v.Action)
	}
}

// handleApply drives the CodeFixer for a single APPLY verdict and
// posts a confirmation reply. Phase 4 wires the agent's per-tick
// batching path on top of CodeFixer.Fix so a flush of N buffered
// APPLY verdicts produces a single commit + push; this single-fix
// helper remains as the inline path when the agent has not been
// configured to coalesce on the tick boundary.
func (a *PRCommentsAgent) handleApply(ctx context.Context, req TriageRequest, v TriageVerdict) (string, error) {
	if strings.TrimSpace(v.FixPrompt) == "" {
		return "", errors.New("apply: fix prompt is empty")
	}
	fixReq := CodeFixRequest{
		RunID:    req.RunID,
		TicketID: req.TicketID,
		Branch:   req.Branch,
		Fixes: []FixContext{{
			CommentID:               req.ThreadRoot,
			FixPrompt:               v.FixPrompt,
			CommentPath:             req.CommentPath,
			CommentLine:             req.CommentLine,
			ReplyInReplyToCommentID: req.ReplyInReplyToCommentID,
		}},
	}
	result, err := a.fixer.Fix(ctx, fixReq)
	if err != nil {
		return "", fmt.Errorf("apply: %w", err)
	}

	body := applyReplyBody(v, result)
	if err := a.replier.AddReply(ctx, req.PRNumber, req.ReplyInReplyToCommentID, body); err != nil {
		return "", fmt.Errorf("apply: post confirmation: %w", err)
	}
	return result.CommitSHA, nil
}

// handleReply posts the Triager-drafted body verbatim.
func (a *PRCommentsAgent) handleReply(ctx context.Context, req TriageRequest, v TriageVerdict) (string, error) {
	if strings.TrimSpace(v.ReplyBody) == "" {
		return "", errors.New("reply: body is empty")
	}
	if err := a.replier.AddReply(ctx, req.PRNumber, req.ReplyInReplyToCommentID, v.ReplyBody); err != nil {
		return "", fmt.Errorf("reply: %w", err)
	}
	return "", nil
}

// handleDefer opens a follow-up ticket and posts an acknowledging
// reply that references it. The reply is posted after the ticket is
// created so the linked ID in the reply body is always valid; a
// failure to create the ticket aborts before the reply fires.
func (a *PRCommentsAgent) handleDefer(ctx context.Context, req TriageRequest, v TriageVerdict) (string, error) {
	if strings.TrimSpace(v.DeferTitle) == "" {
		return "", errors.New("defer: title is empty")
	}
	if strings.TrimSpace(v.ReplyBody) == "" {
		return "", errors.New("defer: reply body is empty")
	}
	ticketID, err := a.tickets.Create(ctx, TicketCreateRequest{
		Title:    v.DeferTitle,
		Body:     deferBodyFromVerdict(req, v),
		Labels:   v.DeferLabels,
		ParentID: req.TicketID,
	})
	if err != nil {
		return "", fmt.Errorf("defer: create ticket: %w", err)
	}
	body := v.ReplyBody
	if strings.TrimSpace(ticketID) != "" {
		body = strings.TrimRight(body, "\n") + fmt.Sprintf("\n\nTracking as %s.", ticketID)
	}
	if err := a.replier.AddReply(ctx, req.PRNumber, req.ReplyInReplyToCommentID, body); err != nil {
		return "", fmt.Errorf("defer: post reply: %w", err)
	}
	return ticketID, nil
}

// isTerminalPRState reports whether a PRState.LastState string indicates
// the PR can no longer accept changes ("merged" or "closed"). Matching
// is case-insensitive and trim-tolerant: the production PR poller writes
// lowercase values from internal/ticket/github's PRState constants, but
// the gate must not silently ignore an upper-case row left by a hand-
// edit or a future serializer change.
func isTerminalPRState(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "merged", "closed":
		return true
	default:
		return false
	}
}

// applyGates runs the configured CommentGate chain over e in
// declaration order, returning the first gate that drops the event.
// A nil gate is skipped so a partially-configured agent still runs.
// An empty chain reports dropped=false unconditionally.
func (a *PRCommentsAgent) applyGates(e BrokerEvent) (bool, string) {
	for _, g := range a.gates {
		if g == nil {
			continue
		}
		if dropped, reason := g(e); dropped {
			return true, reason
		}
	}
	return false, ""
}

// markEventSeen appends eventID to PRState.SeenCommentIDs (for comment
// events) or PRState.SeenReviewIDs (for review events) when it isn't
// already present, then persists the record. Uses a fresh Get for the
// same reason bumpIteration does — concurrent writes from the poller
// carry orthogonal PRState fields in the same JSON blob, so a stale
// record cache would risk rolling back the poller's dedup slice.
//
// The slice is kept sorted to match the format the poller writes via
// sortedStringKeys; without that, the translator's diff against this
// agent's writes would still work (it builds a set), but the on-disk
// JSON would flip-flop between sorted and append-order on every poll,
// muddying the diff in operator-facing tooling.
func (a *PRCommentsAgent) markEventSeen(ctx context.Context, runID string, evType BrokerEventType, eventID string) error {
	fresh, err := a.store.Get(ctx, runID)
	if err != nil {
		return fmt.Errorf("mark seen: get: %w", err)
	}
	var slicePtr *[]string
	switch evType {
	case EventPRCommented:
		slicePtr = &fresh.PRState.SeenCommentIDs
	case EventPRReviewed:
		slicePtr = &fresh.PRState.SeenReviewIDs
	default:
		// Caller already filtered to the two event types via
		// shouldHandle; treat anything else as a no-op rather than an
		// error so a future event addition doesn't silently break the
		// terminal-state path.
		return nil
	}
	if slices.Contains(*slicePtr, eventID) {
		return nil
	}
	*slicePtr = append(*slicePtr, eventID)
	slices.Sort(*slicePtr)
	fresh.UpdatedAt = time.Now()
	if err := a.store.Upsert(ctx, fresh); err != nil {
		return fmt.Errorf("mark seen: upsert: %w", err)
	}
	return nil
}

// bumpIteration persists the CommentIterations counter increment via
// a read-modify-write Upsert. Uses a fresh Get so concurrent
// poller/agent writes don't clobber each other — the poller's
// snapshot carries different fields in the same JSON blob, and a
// stale record cache would risk rolling back its dedup slice.
func (a *PRCommentsAgent) bumpIteration(ctx context.Context, record RunRecord, key string) error {
	fresh, err := a.store.Get(ctx, record.RunID)
	if err != nil {
		return fmt.Errorf("bump iteration: get: %w", err)
	}
	if fresh.PRState.CommentIterations == nil {
		fresh.PRState.CommentIterations = make(map[string]int)
	}
	fresh.PRState.CommentIterations[key]++
	fresh.UpdatedAt = time.Now()
	if err := a.store.Upsert(ctx, fresh); err != nil {
		return fmt.Errorf("bump iteration: upsert: %w", err)
	}
	return nil
}

// assembleContext builds the TriageRequest for an event, looking up
// recent stage articles so the Triager has implementation context to
// ground its response. Article fetches that fail are logged at DEBUG
// and dropped from the request — a Triager with less context will
// default to REPLY/DEFER more often, which is the safe degradation.
func (a *PRCommentsAgent) assembleContext(ctx context.Context, record RunRecord, e BrokerEvent) (TriageRequest, error) {
	logger := hclog.FromContext(ctx)

	req := TriageRequest{
		RunID:    record.RunID,
		TicketID: record.TicketID,
		PRNumber: e.PRNumber,
		// CommentID carries the GitHub activity ID regardless of
		// whether the event is an issue-style comment or a formal
		// review. e.PRCommentID is zero on EventPRReviewed (the
		// review ID lives in e.PRReviewID), so using it directly
		// would lose the stable identifier for every review event.
		// eventIDFor picks the right field for the event type.
		CommentID:     eventIDFor(e),
		CommentAuthor: commentAuthorFor(e),
		CommentBody:   commentBodyFor(e),
		CommentPath:   e.PRCommentPath,
		CommentLine:   e.PRCommentLine,
		Branch:        branchForRun(record.RunID),
	}
	if req.PRNumber == 0 {
		req.PRNumber = record.PRState.PRNumber
	}

	// Fetch the most recent successful article per stage to bound
	// the Triager's context window. Walking StageHistory once and
	// picking the newest success per stage avoids N fetches per
	// retry-heavy run.
	records, err := a.store.StageHistory(ctx, record.RunID)
	if err != nil {
		logger.DebugContext(ctx, "pr comments: stage history unavailable",
			hclog.KeyError, err, hclog.KeyRunID, record.RunID)
		return req, nil
	}
	seen := make(map[protocol.Stage]bool)
	stagesOfInterest := []protocol.Stage{
		protocol.StageImplement,
		protocol.StageAnalyze,
		protocol.StageRefine,
		protocol.StageReview,
	}
	wanted := make(map[protocol.Stage]bool, len(stagesOfInterest))
	for _, s := range stagesOfInterest {
		wanted[s] = true
	}

	var msgIDs []string
	for _, rec := range records {
		if !wanted[rec.Stage] {
			continue
		}
		if seen[rec.Stage] {
			continue
		}
		if rec.ExitCode != 0 {
			continue
		}
		if strings.TrimSpace(rec.ResultMessageID) == "" {
			continue
		}
		seen[rec.Stage] = true
		msgIDs = append(msgIDs, rec.ResultMessageID)
	}

	for _, msgID := range msgIDs {
		fetchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		art, err := a.fetcher.Fetch(fetchCtx, msgID)
		cancel()
		if err != nil {
			logger.DebugContext(ctx, "pr comments: fetch article failed",
				"message_id", msgID, hclog.KeyError, err)
			continue
		}
		req.Articles = append(req.Articles, art)
	}

	return req, nil
}

// eventIDFor returns the GitHub activity ID (comment or review)
// associated with an event, or "" when neither applies. Centralising
// the pick here keeps the event-type switches at call sites short.
func eventIDFor(e BrokerEvent) string {
	switch e.Type {
	case EventPRCommented:
		return e.PRCommentID
	case EventPRReviewed:
		return e.PRReviewID
	default:
		return ""
	}
}

// threadRootFor returns the thread-root ID used as the loop-guard
// key. For inline review comments with a non-empty InReplyTo, the
// parent is the root; otherwise the comment/review's own ID is the
// root. Keeping the root stable across a thread lets the agent
// count responses PER THREAD rather than per individual comment.
func threadRootFor(e BrokerEvent) string {
	if e.Type == EventPRCommented && e.PRCommentInReplyTo != "" {
		return e.PRCommentInReplyTo
	}
	return eventIDFor(e)
}

// replyInReplyToFor returns the integer REST `comment_id` the agent
// passes to PRCommentReplier.AddReply for GitHub's documented
// `POST /repos/{o}/{r}/pulls/{n}/comments/{comment_id}/replies`
// endpoint. The endpoint only accepts the legacy numeric REST id of
// an inline review comment; passing a review id, an issue-style
// comment id, or a GraphQL node id 404s / 422s the call. So the ID
// space is narrower than threadRootFor's:
//
//   - EventPRCommented with a file anchor (PRCommentPath != "")
//     is an inline review comment. Thread the reply under its
//     parent's REST id (PRCommentInReplyToRESTID) when this comment
//     continues a thread, or under the comment's own REST id
//     (PRCommentRESTID) when it is the thread root.
//   - EventPRCommented without a file anchor is an issue-style
//     PR comment. Return 0 so AddReply falls back to
//     `gh pr comment` — the review-comments endpoint does not
//     accept issue-comment ids as `comment_id`.
//   - EventPRReviewed carries a review ID, not a review-comment
//     ID. Return 0 so the reply surfaces as a top-level PR
//     comment. Threading a response under the review itself is
//     not supported by the REST API the agent uses.
func replyInReplyToFor(e BrokerEvent) int64 {
	if e.Type == EventPRCommented && strings.TrimSpace(e.PRCommentPath) != "" {
		if e.PRCommentInReplyToRESTID != 0 {
			return e.PRCommentInReplyToRESTID
		}
		return e.PRCommentRESTID
	}
	return 0
}

// dedupKey combines runID + eventID into the in-memory dedup key.
// The "#" separator is unambiguous because GraphQL node IDs use
// alphanumerics + underscore; a "#" cannot appear inside either
// half so two distinct (runID, eventID) pairs cannot collide on
// concatenation.
func dedupKey(runID string, eventID string) string {
	return runID + "#" + eventID
}

// commentAuthorFor / commentBodyFor return the best-available author
// and body text from the event envelope. The translator enriches
// EventPRCommented with PRCommentAuthor / PRCommentBody (filled from
// gh's comments[*].author.login and comments[*].body) and
// EventPRReviewed with PRReviewAuthor / PRReviewBody (same for
// reviews[*]). Returning the correct pair per event type means the
// LLM-backed triager sees the reviewer's actual text instead of
// classifying an empty body — which is the regression reviewers
// spotted when these helpers returned "" unconditionally.
//
// The body may legitimately be empty for a COMMENTED review whose
// signal lives entirely in attached inline comments; the triager's
// fallback (DeferTriager) handles the empty-body case conservatively.
func commentAuthorFor(e BrokerEvent) string {
	switch e.Type {
	case EventPRCommented:
		return e.PRCommentAuthor
	case EventPRReviewed:
		return e.PRReviewAuthor
	default:
		return ""
	}
}

func commentBodyFor(e BrokerEvent) string {
	switch e.Type {
	case EventPRCommented:
		return e.PRCommentBody
	case EventPRReviewed:
		return e.PRReviewBody
	default:
		return ""
	}
}

// applyReplyBody formats the confirmation reply for an APPLY action.
// The subagent's own ReplyBody overrides the default when set; the
// default mentions the commit SHA (or a "no changes" note) so the
// reviewer sees what happened without clicking into the PR.
func applyReplyBody(v TriageVerdict, result CodeFixResult) string {
	if strings.TrimSpace(result.ReplyBody) != "" {
		return result.ReplyBody
	}
	if strings.TrimSpace(v.ReplyBody) != "" {
		return v.ReplyBody
	}
	if result.NoChange {
		return "Reviewed; no changes needed — the request is already satisfied on this branch."
	}
	if strings.TrimSpace(result.CommitSHA) != "" {
		return fmt.Sprintf("Applied in %s.", shortSHA(result.CommitSHA))
	}
	return "Applied your suggestion."
}

// deferBodyFromVerdict formats the follow-up ticket body so the new
// issue carries enough context (PR number, originating comment) for
// an operator to pick it up later without spelunking the PR thread.
func deferBodyFromVerdict(req TriageRequest, v TriageVerdict) string {
	var sb strings.Builder
	sb.WriteString("## Context\n\n")
	fmt.Fprintf(&sb, "Discovered via PR #%d on ticket `%s`.\n\n", req.PRNumber, req.TicketID)
	// TrimSpace before the "empty" branch so a whitespace-only path
	// doesn't render as `Anchor: \`   \`` in the ticket body —
	// replyInReplyToFor normalises the same way, and DeferTriager's
	// title formatter applies the same trim, so anchor rendering
	// stays consistent across the agent.
	commentPath := strings.TrimSpace(req.CommentPath)
	if commentPath != "" {
		// Drop the `:%d` suffix when the line is zero — file-level
		// review comments or non-inline cases legitimately carry
		// CommentPath without a line anchor, and `file.go:0` reads
		// as a bug in the follow-up ticket body.
		if req.CommentLine > 0 {
			fmt.Fprintf(&sb, "Anchor: `%s:%d`\n\n", commentPath, req.CommentLine)
		} else {
			fmt.Fprintf(&sb, "Anchor: `%s`\n\n", commentPath)
		}
	}
	if strings.TrimSpace(v.Reason) != "" {
		sb.WriteString("## Rationale\n\n")
		sb.WriteString(v.Reason)
		sb.WriteString("\n\n")
	}
	if strings.TrimSpace(req.CommentBody) != "" {
		sb.WriteString("## Original comment\n\n")
		for line := range strings.SplitSeq(req.CommentBody, "\n") {
			sb.WriteString("> ")
			sb.WriteString(line)
			sb.WriteString("\n")
		}
	}
	return sb.String()
}

// emitEvent fires a BrokerEvent with the common envelope populated from base.
func (a *PRCommentsAgent) emitEvent(base BrokerEvent, etype BrokerEventType, mutator func(*BrokerEvent)) {
	e := BrokerEvent{
		Type:      etype,
		TaskID:    base.TaskID,
		RunID:     base.TaskID,
		TicketID:  base.TicketID,
		Stage:     base.Stage,
		State:     base.State,
		PRNumber:  base.PRNumber,
		Timestamp: time.Now(),
	}
	if mutator != nil {
		mutator(&e)
	}
	a.emit(e)
}

// truncate returns s clipped to at most maxRunes, adding an ellipsis if
// truncated. Slicing is done on rune boundaries to ensure valid UTF-8.
func truncate(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	if maxRunes <= 0 {
		return ""
	}
	return string(runes[:maxRunes-1]) + "…"
}

// shortSHA returns the first 7 characters of a commit SHA, or the
// whole string if shorter. Used in reply bodies so the operator sees
// a human-friendly reference.
func shortSHA(sha string) string {
	sha = strings.TrimSpace(sha)
	if len(sha) <= 7 {
		return sha
	}
	return sha[:7]
}
