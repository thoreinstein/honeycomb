package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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

// defaultApplyBatchSize is the default maximum number of APPLY
// triage verdicts the agent coalesces into a single subagent
// invocation when WithPRCommentsApplyBatching is enabled without
// an explicit ceiling. Chosen as a balance: large enough that a
// reviewer leaving a cluster of nits on a single PR collapses to
// one commit, small enough that the LLM's context window still
// holds every instruction plus its referenced files comfortably.
// Operators tune via the option's maxBatchSize argument; values
// below 1 are coerced upward by the option.
const defaultApplyBatchSize = 10

// defaultTriageBatchTimeout bounds how long the agent will hold a
// pending triage batch before flushing it without a poller tick.
// Five seconds is the safety net: in normal operation the GitHub PR
// poller fires EventPRPollerTick every poll cycle (default 30 s) and
// every triage batch flushes there; the timer only matters when the
// poller is stalled or a single comment trickled in between polls.
// Operators tune via WithPRCommentsTriageBatchTimeout (tests use a
// short value to keep wall-clock waits out of CI).
const defaultTriageBatchTimeout = 5 * time.Second

// defaultTriageBatchSize is the default maximum number of comments
// the agent coalesces into a single TriageBatch LLM call. Mirrors
// defaultApplyBatchSize: large enough that a reviewer's nit cluster
// triages in one prompt, small enough that the LLM's context window
// stays comfortable when articles + comment bodies are appended.
// Overflow entries roll over to the NEXT flush, so a 25-comment
// burst on a 10-cap batch produces three sequential LLM calls
// instead of one over-large prompt.
const defaultTriageBatchSize = 10

// Per-external-call timeout shields. Each external call the agent
// makes during dispatch is wrapped in a context derived from
// context.WithoutCancel(ctx) plus one of these timeouts so the
// pipeline's Cleanup — which cancels the agent's Run ctx the moment
// the broker's main loop exits — cannot SIGKILL an in-flight bd / gh
// / claude-CLI subprocess. Same convention prautoopener.go uses; see
// the comment at prautoopener.go:271 for the rationale.
const (
	commentTriagerTimeout = 3 * time.Minute
	commentReplierTimeout = 30 * time.Second
	commentTicketsTimeout = 30 * time.Second
	commentFixerTimeout   = 20 * time.Minute
)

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
	// TriageDrop indicates the comment is non-actionable or purely
	// informational (e.g. an acknowledgement, a bot's PR overview, a
	// reviewer summary that needs no response). The agent records the
	// comment as seen so it doesn't re-fire on restart, but takes no
	// further action — no reply, no ticket, no fix. Picking DROP for a
	// genuinely actionable comment silently strands reviewer feedback,
	// so the prompts steer the LLM to prefer DEFER over DROP whenever
	// there is doubt.
	TriageDrop TriageAction = "DROP"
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

// Triager classifies a batch of PR comments and drafts the response
// the agent should take for each. Implementations wrap an LLM; tests
// pass a fake whose TriageBatch method returns deterministic verdicts.
//
// The interface takes a batch (rather than a single comment) so the
// PR Comments Agent can coalesce N comments on the same PR into a
// single LLM call per poll tick (or after a 5 s safety timeout). For
// realistic clusters of nits a reviewer leaves on one PR this collapses
// O(N) LLM calls to O(1), without changing the per-comment dispatch
// semantics — the returned slice is in input order, length == len(reqs),
// and each verdict applies to the request at the same index.
//
// Implementations must return exactly len(reqs) verdicts on success.
// On any failure mode that prevents an LLM-grounded answer (parse
// error, count mismatch, upstream 5xx), an LLM-backed implementation
// is expected to fall back to N conservative DEFER verdicts so the
// agent can still open follow-up tickets — matching the per-comment
// fail-conservative posture of the prior interface.
type Triager interface {
	TriageBatch(ctx context.Context, reqs []TriageRequest) ([]TriageVerdict, error)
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

	// locker, when non-nil, serialises every CodeFixer.Fix invocation
	// keyed by RunID. PRCheckFixAgent shares the same locker so the
	// two agents cannot interleave their `git commit` / `git push`
	// pairs against a single run's worktree — which would otherwise
	// race claudeCodeFixRunner's `git status --porcelain` invariant
	// (one agent's mid-flight edits look like a dirty worktree to
	// the other). A nil locker disables serialisation; tests that
	// drive a single agent inline can omit the option.
	locker *KeyedLocker

	// applyBatching, applyMaxBatch, and applyBatches together drive
	// the tick-boundary coalescing path enabled by
	// WithPRCommentsApplyBatching. When applyBatching is true,
	// handleEvent buffers TriageApply verdicts into applyBatches
	// keyed by (runID, prNumber) and defers dispatch until the next
	// EventPRPollerTick — coalescing N comments on one PR into a
	// single subagent invocation, one git commit, and one push.
	// REPLY / DEFER verdicts are always dispatched inline because
	// they have no commit + push step and so don't benefit from
	// batching. applyMaxBatch caps the per-flush size so a review
	// with dozens of nits can't push the LLM past its context
	// window — the leftover entries roll over to the next tick.
	applyBatching bool
	applyMaxBatch int
	applyMu       sync.Mutex
	applyBatches  map[string]*applyBatch

	// triageBatchTimeout, triageMaxBatch, triageMu and triageBatches
	// drive the triage-side coalescing layer. Every accepted comment
	// (after gates, dedup, loop-guard, terminal-state, and context
	// assembly) is appended to a triageBatch keyed by (runID,
	// prNumber); the batch flushes either when an EventPRPollerTick
	// arrives or when the oldest entry has been waiting longer than
	// triageBatchTimeout. On flush the agent calls triager.TriageBatch
	// once per buffer, then dispatches each returned verdict via the
	// existing per-verdict handlers — collapsing N LLM calls into 1
	// per (run, PR) per tick.
	//
	// Iteration bumps and seen-mark persistence happen per entry on
	// successful dispatch (mirroring the inline path's "mark on
	// success" rule), so a transient dispatch failure on one entry
	// does not block the rest of the batch and the failed entry
	// retries naturally on the next poller tick.
	triageBatchTimeout time.Duration
	triageMaxBatch     int
	triageMu           sync.Mutex
	triageBatches      map[string]*triageBatch

	// pendingPersist holds seen-id writes whose AppendSeenCommentIDs /
	// AppendSeenReviewIDs call failed after a dispatch had already
	// produced an irreversible side effect (a partial-success APPLY's
	// landed commit, or a flushed apply-batch's landed commit). Each
	// tick (poller or safety-net timeout) drains this queue BEFORE
	// running new triage so a transient store outage that recovers
	// gets the persist applied while the agent is still alive.
	//
	// Closing the duplicate-commit risk: without this queue, a persist
	// failure left the agent's in-memory `processed` map as the only
	// dedup line. A process restart would clear that map and the next
	// poll would re-fire the same APPLY → CodeFixer.Fix runs again →
	// duplicate commit on the same review comment. Draining
	// pendingPersist on every tick eliminates the in-process window;
	// for the (much narrower) cross-restart window the agent emits a
	// non-recoverable EventDispatchFailed with action="persist_drift"
	// so operators see the residual risk before any restart.
	//
	// The queue is a single slice across all runs (rather than a per-
	// run map) because draining is O(N) regardless and the typical
	// pending count is in the single digits — keeping the structure
	// flat avoids a second locking layer when the apply-batch path
	// shares the same enqueue helper.
	pendingPersistMu sync.Mutex
	pendingPersist   []pendingPersistEntry
}

// pendingPersistEntry is a deferred AppendSeenCommentIDs /
// AppendSeenReviewIDs write that the dispatch path could not land
// inline. The PRCommentsAgent retries each entry on every tick until
// the underlying RunStore accepts it. firstFailure / lastAttempt let
// the operator-facing log line surface how long an entry has been
// stuck, which is the load-bearing signal that the cross-restart
// duplicate-commit risk is open.
type pendingPersistEntry struct {
	runID        string
	eventType    BrokerEventType
	eventID      string
	ticketID     string
	prNumber     int
	firstFailure time.Time
	lastAttempt  time.Time
	attempts     int
}

// applyBatch is the per-(run, PR) buffer of pending APPLY verdicts.
// All entries on the same PR share runID / ticketID / branch /
// prNumber so the runner can dispatch them in a single CodeFixRequest.
type applyBatch struct {
	runID    string
	ticketID string
	branch   string
	prNumber int
	entries  []applyBatchEntry
}

// applyBatchEntry is one buffered APPLY verdict awaiting flush. It
// carries everything the post-flush per-comment cleanup needs:
//
//   - fix     — the FixContext handed to the runner.
//   - verdict — preserved so applyReplyBody can compose the reply.
//   - iterKey — the loop-guard thread-root key used to bump
//     CommentIterations on success.
//   - eventType / eventID — used to mark the originating event as
//     seen via AppendSeenCommentIDs once the batch lands. The
//     eventID is the actual emitted activity ID (PRCommentID or
//     PRReviewID), NOT the thread root — those can differ for
//     inline replies, and the persisted seen-set keys off the
//     activity ID.
//   - prNumber — needed for AddReply, but kept on the entry so a
//     defensive caller doesn't need to assume the parent batch's
//     prNumber matches.
//   - replyInReplyToID — the integer REST id passed to AddReply.
type applyBatchEntry struct {
	fix              FixContext
	verdict          TriageVerdict
	iterKey          string
	eventType        BrokerEventType
	eventID          string
	prNumber         int
	replyInReplyToID int64
}

// triageBatch is the per-(run, PR) buffer of comments awaiting
// batched triage. All entries on the same PR share runID / ticketID /
// branch / prNumber so the LLM can see them as a single related set;
// `createdAt` carries the wall-clock instant of the FIRST entry and
// the Run loop uses it to compute the per-batch flush deadline. The
// agent does not refresh createdAt as later entries arrive — that
// would let a steady drip of comments hold a batch open indefinitely;
// pinning to first-arrival keeps the safety-net timeout meaningful.
type triageBatch struct {
	runID     string
	ticketID  string
	branch    string
	prNumber  int
	createdAt time.Time
	entries   []triageBatchEntry
}

// triageBatchEntry is one buffered comment awaiting batched triage.
// It carries everything the post-flush dispatch path needs to route
// the verdict, mark the originating event seen, bump the per-thread
// iteration counter, and (for APPLY) hand the fix off to the
// configured CodeFixer.
type triageBatchEntry struct {
	// req is the fully-assembled TriageRequest the agent will pass
	// to triager.TriageBatch alongside the rest of the batch.
	req TriageRequest
	// dedupKey is the in-memory dedup key (runID#eventID) used to
	// flip `processed` on successful dispatch. Computed once at
	// buffer time so the flush helper does not have to re-derive
	// it from the event.
	dedupKey string
	// iterKey is the loop-guard thread-root key the agent uses to
	// bump CommentIterations on success. Captured at buffer time
	// because threadRootFor reads from the BrokerEvent envelope,
	// which the flush helper doesn't see directly.
	iterKey string
	// eventType / eventID identify the originating activity so the
	// flush helper can persist the seen-mark via markEventSeen using
	// the right namespace (comment vs. review).
	eventType BrokerEventType
	eventID   string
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

// WithPRCommentsApplyBatching enables tick-boundary coalescing of
// APPLY triage verdicts. When set, every TriageApply verdict is
// buffered per (runID, prNumber) and held until the next
// EventPRPollerTick fires; the agent then flushes each buffer as a
// single CodeFixer.Fix invocation, producing one git commit and one
// push for the whole batch. REPLY / DEFER verdicts are still
// dispatched inline.
//
// maxBatchSize is the per-flush cap. The default
// (defaultApplyBatchSize, 10) keeps every fix instruction inside
// the LLM's context window for every realistic batch shape;
// larger values rely on the model's ability to apply many edits
// in one session. Pass 0 to use the default; values below 0 are
// coerced to 1 so a typo doesn't silently degrade to "buffer
// everything, never flush". Without this option the agent
// dispatches every APPLY inline (legacy behaviour), which exists
// to preserve the existing test surface and for operators who
// explicitly opt out of batching.
func WithPRCommentsApplyBatching(maxBatchSize int) PRCommentsAgentOption {
	return func(a *PRCommentsAgent) {
		switch {
		case maxBatchSize == 0:
			maxBatchSize = defaultApplyBatchSize
		case maxBatchSize < 1:
			maxBatchSize = 1
		}
		a.applyBatching = true
		a.applyMaxBatch = maxBatchSize
	}
}

// WithPRCommentsTriageBatchTimeout overrides the per-batch safety
// timeout the agent uses to flush triage batches when no
// EventPRPollerTick has fired. Values <= 0 are coerced to the
// package default (defaultTriageBatchTimeout, 5 s). The agent
// always applies SOME timeout — disabling it entirely would allow
// a single comment trickled in between polls to sit in the buffer
// indefinitely, which is the regression the safety net exists to
// prevent.
//
// Tests pass a short value (a few tens of milliseconds) so the
// "no poller tick" path can be exercised without sleeping in CI;
// production wiring leaves this at the default.
func WithPRCommentsTriageBatchTimeout(d time.Duration) PRCommentsAgentOption {
	return func(a *PRCommentsAgent) {
		if d <= 0 {
			d = defaultTriageBatchTimeout
		}
		a.triageBatchTimeout = d
	}
}

// WithPRCommentsTriageBatchSize overrides the per-flush ceiling on
// the number of comments the agent batches into a single TriageBatch
// LLM call. Values <= 0 are coerced to the package default
// (defaultTriageBatchSize, 10). Overflow entries roll over to the
// NEXT flush so a 25-comment burst on a 10-cap batch produces three
// sequential LLM calls — strictly better than one over-large prompt
// the LLM might truncate or refuse.
func WithPRCommentsTriageBatchSize(n int) PRCommentsAgentOption {
	return func(a *PRCommentsAgent) {
		if n <= 0 {
			n = defaultTriageBatchSize
		}
		a.triageMaxBatch = n
	}
}

// WithPRCommentsLocker installs the *KeyedLocker the agent uses to
// serialise its CodeFixer.Fix calls per RunID. Production callers
// share the same *KeyedLocker between PRCommentsAgent and
// PRCheckFixAgent so the two agents cannot interleave commits in
// the same worktree. A nil locker is a no-op so the option can be
// applied conditionally without nil-guard ceremony.
func WithPRCommentsLocker(lk *KeyedLocker) PRCommentsAgentOption {
	return func(a *PRCommentsAgent) {
		a.locker = lk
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
		observer:           observer,
		store:              store,
		fetcher:            fetcher,
		triager:            triager,
		replier:            replier,
		tickets:            tickets,
		fixer:              fixer,
		emit:               emit,
		repo:               repo,
		nowFunc:            time.Now,
		maxIterations:      defaultMaxCommentIterations,
		processed:          make(map[string]bool),
		applyBatches:       make(map[string]*applyBatch),
		triageBatchTimeout: defaultTriageBatchTimeout,
		triageMaxBatch:     defaultTriageBatchSize,
		triageBatches:      make(map[string]*triageBatch),
		// applyMaxBatch is set by WithPRCommentsApplyBatching when
		// it's invoked; left at 0 here so the unset path stays
		// identifiable as "batching disabled" via applyBatching.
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
//
// EventPRPollerTick is the flush boundary for both the triage- and
// APPLY-batching paths. It carries no per-run identifiers, so
// shouldHandle would reject it; route it through the flushers
// instead. The triage flush runs FIRST so any APPLY verdicts it
// surfaces land in the apply buffer in time for the same tick's
// apply flush.
//
// A per-iteration timer fires the triage flush even when no poller
// tick arrives, bounding how long a comment can sit in the buffer
// to triageBatchTimeout (default 5 s). Without the timer, a single
// comment trickled in between polls could wait the full poll cadence
// for triage; the safety net keeps human-perceived latency bounded.
func (a *PRCommentsAgent) Run(ctx context.Context) error {
	logger := hclog.FromContext(ctx)
	logger.InfoContext(ctx, "pr comments agent starting",
		"repo", a.repo,
		"max_iterations", a.maxIterations,
		"baseline_cutoff_window_seconds", int64(a.baselineCutoff/time.Second),
		"apply_batching", a.applyBatching,
		"apply_max_batch", a.applyMaxBatch,
		"triage_batch_timeout_ms", a.triageBatchTimeout.Milliseconds(),
		"triage_max_batch", a.triageMaxBatch,
	)
	defer logger.InfoContext(ctx, "pr comments agent stopped")

	events := a.observer.Events()
	for {
		// Compute the next triage-flush deadline so the select can
		// wake even when no event arrives. The deadline is the oldest
		// batch's createdAt + triageBatchTimeout; an empty buffer
		// returns ok=false and leaves flushC nil so the select blocks
		// only on ctx / events.
		//
		// The delay is computed against a.nowFunc() rather than
		// time.Now / time.Until so the agent stays in a single clock
		// domain: createdAt was stamped with a.nowFunc() in
		// bufferTriage / flushTriageBatches's rollover path, so
		// subtracting a.nowFunc() yields a delay consistent with that
		// stamp. Using time.Until() here would mix wall-clock against
		// the (possibly injected) batch clock, breaking
		// WithPRCommentsClock's deterministic-clock contract — under a
		// frozen clock pointing into the past, time.Until would return
		// a large positive value and the timer would oversleep; under
		// a clock pointing into the future, it would return a
		// negative and fire immediately. The actual time.NewTimer
		// still ticks on the real wall clock — production callers
		// leave nowFunc at time.Now so wall and batch clock are
		// identical, and tests that inject a frozen clock drive
		// timeouts via real-wall-clock waits with a small
		// triageBatchTimeout so the timer remains observable.
		var flushC <-chan time.Time
		var flushTimer *time.Timer
		if dl, ok := a.earliestTriageDeadline(); ok {
			delay := dl.Sub(a.nowFunc())
			if delay < 0 {
				delay = 0
			}
			flushTimer = time.NewTimer(delay)
			flushC = flushTimer.C
		}
		select {
		case <-ctx.Done():
			if flushTimer != nil {
				flushTimer.Stop()
			}
			return ctx.Err()
		case <-flushC:
			// Safety-net timer fires when the poller has stalled
			// past triageBatchTimeout. Drain pendingPersist FIRST so
			// a partial-success APPLY's seen-id is durable before any
			// new triage work re-enters the dispatch path, then flush
			// triage AND any apply verdicts the triage pass surfaces —
			// without the follow-on apply flush, an APPLY comment
			// would sit in the apply buffer until the poller resumes,
			// defeating the safety-net contract. The timer only
			// re-arms when triage has pending entries (see
			// earliestTriageDeadline), so a fully-idle poller still
			// does not multiply pushes: no triage backlog → no timer
			// → no apply flush.
			a.drainPendingPersist(ctx)
			a.flushTriageBatches(ctx, "timeout")
			if a.applyBatching {
				a.flushBatches(ctx)
			}
		case e, ok := <-events:
			if flushTimer != nil {
				flushTimer.Stop()
			}
			if !ok {
				return nil
			}
			if e.Type == EventPRPollerTick {
				// Drain pendingPersist FIRST so any persist that
				// failed last tick (partial-success APPLY, batched
				// apply) gets retried before new triage work runs.
				// Without this ordering, a flapping store could leave
				// the dedup state behind for an unbounded number of
				// ticks and the cross-restart duplicate-commit window
				// would stay wider than necessary.
				a.drainPendingPersist(ctx)
				a.flushTriageBatches(ctx, "poller_tick")
				if a.applyBatching {
					a.flushBatches(ctx)
				}
				continue
			}
			if !a.shouldHandle(e) {
				continue
			}
			a.handleEvent(ctx, e)
		}
	}
}

// earliestTriageDeadline returns the wall-clock deadline at which
// the oldest pending triage batch should flush, plus a flag
// indicating whether any batch is pending. Returns (zero, false)
// when the buffer is empty so the Run loop can leave its flush
// channel nil and block only on real events.
func (a *PRCommentsAgent) earliestTriageDeadline() (time.Time, bool) {
	a.triageMu.Lock()
	defer a.triageMu.Unlock()
	if len(a.triageBatches) == 0 {
		return time.Time{}, false
	}
	var earliest time.Time
	for _, b := range a.triageBatches {
		if len(b.entries) == 0 {
			continue
		}
		if earliest.IsZero() || b.createdAt.Before(earliest) {
			earliest = b.createdAt
		}
	}
	if earliest.IsZero() {
		return time.Time{}, false
	}
	return earliest.Add(a.triageBatchTimeout), true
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

	// Buffer for batched triage. The actual LLM call, dispatch,
	// iteration bump, seen-mark, and emit happen in flushOneTriage
	// when the next EventPRPollerTick arrives or the safety-net
	// timer fires (whichever comes first). Buffering does NOT mark
	// the event processed in-memory — flushOneTriage flips that on
	// the dispatch-success path, mirroring the inline path's
	// "mark on success" rule.
	a.bufferTriage(req, key, iterKey, e.Type, eventID)
}

// bufferTriage enqueues a fully-validated TriageRequest for the next
// flush. The buffer is keyed by (runID, prNumber); the first entry
// in a fresh slot stamps createdAt with the current wall-clock so
// the Run loop's safety-net timer can compute the correct deadline.
// Subsequent entries do NOT bump createdAt — letting the deadline
// slide every time a new comment lands would let a steady drip hold
// the buffer open indefinitely. Pinning to first-arrival keeps the
// timeout meaningful.
//
// Duplicate entries (same eventID within a single batch) are
// dropped silently. The translator can re-emit the same activity
// during a baseline-reset window or when its own dedup slice is
// rotating, and we want at most one slot per comment per flush.
func (a *PRCommentsAgent) bufferTriage(
	req TriageRequest,
	key string,
	iterKey string,
	eventType BrokerEventType,
	eventID string,
) {
	a.triageMu.Lock()
	defer a.triageMu.Unlock()

	bkey := triageBatchKey(req.RunID, req.PRNumber)
	batch, ok := a.triageBatches[bkey]
	if !ok {
		batch = &triageBatch{
			runID:     req.RunID,
			ticketID:  req.TicketID,
			branch:    req.Branch,
			prNumber:  req.PRNumber,
			createdAt: a.nowFunc(),
		}
		a.triageBatches[bkey] = batch
	}
	for _, existing := range batch.entries {
		if existing.eventID == eventID {
			return
		}
	}
	batch.entries = append(batch.entries, triageBatchEntry{
		req:       req,
		dedupKey:  key,
		iterKey:   iterKey,
		eventType: eventType,
		eventID:   eventID,
	})
}

// triageBatchKey returns the map key for the buffered triage entries
// belonging to a single (run, PR) pair. Coalescing on this key —
// rather than per-run — keeps comments for two parallel PRs on the
// same run from being merged into a single LLM call against the
// wrong context (run / branch model doesn't forbid a second open PR
// today, and a future operator might split a complex change across
// two PRs on one run).
func triageBatchKey(runID string, prNumber int) string {
	return fmt.Sprintf("%s#%d", runID, prNumber)
}

// flushTriageBatches drains every per-(run, PR) triage buffer and
// dispatches each as a single triager.TriageBatch call. Iteration is
// sequential so a slow LLM on one PR can't push the broker's tick
// cadence by holding other batches; each call is on the order of one
// LLM round-trip, same posture as the prior inline path.
//
// Batches that exceed triageMaxBatch are sliced: only the first
// triageMaxBatch entries triage this flush; the rest stay buffered
// and triage on the NEXT flush. The slice keeps insertion order so
// a reviewer leaving 25 comments sees the first 10 triage on flush
// N, the next 10 on flush N+1, and the last 5 on flush N+2.
//
// trigger is a short label ("poller_tick" or "timeout") emitted in
// the per-batch INFO log so operators can audit which path drove
// each flush.
func (a *PRCommentsAgent) flushTriageBatches(ctx context.Context, trigger string) {
	a.triageMu.Lock()
	if len(a.triageBatches) == 0 {
		a.triageMu.Unlock()
		return
	}
	var pendings []*triageBatch
	for key, b := range a.triageBatches {
		take, leftover := splitTriageEntries(b.entries, a.triageMaxBatch)
		if len(take) == 0 {
			continue
		}
		pendings = append(pendings, &triageBatch{
			runID:     b.runID,
			ticketID:  b.ticketID,
			branch:    b.branch,
			prNumber:  b.prNumber,
			createdAt: b.createdAt,
			entries:   take,
		})
		if len(leftover) == 0 {
			delete(a.triageBatches, key)
			continue
		}
		// Reset createdAt on the leftover so the safety-net timer
		// re-arms from the moment the partial flush completed.
		// Without this, the original createdAt would have already
		// expired, causing the next iteration to flush immediately
		// and bypass any chance of additional comments joining.
		b.entries = leftover
		b.createdAt = a.nowFunc()
	}
	a.triageMu.Unlock()

	logger := hclog.FromContext(ctx)
	for _, b := range pendings {
		a.flushOneTriage(ctx, logger, b, trigger)
	}
}

// splitTriageEntries returns the first cap entries plus the remaining
// tail. A non-positive cap is treated as "no limit" defensively,
// though WithPRCommentsTriageBatchSize coerces the option to >= 1.
func splitTriageEntries(entries []triageBatchEntry, cap int) (take, leftover []triageBatchEntry) {
	if cap <= 0 || len(entries) <= cap {
		return entries, nil
	}
	return entries[:cap], entries[cap:]
}

// requeueTriageBatch puts a failed flush's entries back into
// a.triageBatches so the next poller tick (or safety-net timer)
// retries them. Required because the upstream poller / translator
// dedups by snapshot ID, so a comment whose triage failed will NOT
// be re-emitted through handleEvent on its own — without this
// re-queue, a transient upstream error would silently drop reviewer
// feedback.
//
// Backoff semantics: createdAt on the requeued (or merged) batch is
// stamped with a.nowFunc() rather than the original arrival time.
// Without this re-stamp, a batch that aged past triageBatchTimeout
// before failing would re-arm the safety-net timer with a delay
// clamped to zero (see Run loop's earliestTriageDeadline / delay
// computation), causing the same persistent failure to spin through
// repeated LLM / GitHub / beads calls every loop iteration with no
// pause between attempts. Re-stamping injects a fresh
// triageBatchTimeout window between retries — a small added latency
// for fresh comments that happened to be in the merged buffer is the
// price of avoiding an unbounded hot-loop while triage is unhealthy.
//
// Merge semantics: if a parallel batch was created by handleEvent
// while the failed flush was in flight (e.g. a new comment arrived
// between the flush dequeue and the LLM error), the failed entries
// are spliced back in at the FRONT (oldest-first), and any new
// arrivals stay at their original positions. eventID dedup prevents
// double-buffering when the translator happened to re-emit the
// same comment in the meantime.
func (a *PRCommentsAgent) requeueTriageBatch(batch *triageBatch) {
	if batch == nil || len(batch.entries) == 0 {
		return
	}
	a.triageMu.Lock()
	defer a.triageMu.Unlock()
	bkey := triageBatchKey(batch.runID, batch.prNumber)
	now := a.nowFunc()
	existing, ok := a.triageBatches[bkey]
	if !ok {
		// No parallel batch: restore wholesale. createdAt is
		// stamped with a.nowFunc() (not batch.createdAt) so the
		// safety-net timer waits another full triageBatchTimeout
		// before re-firing — this is the backoff that prevents
		// an aged-past-timeout batch from hot-looping on a
		// persistent failure.
		a.triageBatches[bkey] = &triageBatch{
			runID:     batch.runID,
			ticketID:  batch.ticketID,
			branch:    batch.branch,
			prNumber:  batch.prNumber,
			createdAt: now,
			entries:   append([]triageBatchEntry(nil), batch.entries...),
		}
		return
	}
	seen := make(map[string]struct{}, len(existing.entries))
	for _, e := range existing.entries {
		seen[e.eventID] = struct{}{}
	}
	merged := make([]triageBatchEntry, 0, len(batch.entries)+len(existing.entries))
	for _, e := range batch.entries {
		if _, dup := seen[e.eventID]; dup {
			continue
		}
		seen[e.eventID] = struct{}{}
		merged = append(merged, e)
	}
	merged = append(merged, existing.entries...)
	existing.entries = merged
	// Re-stamp the merged batch's createdAt to a.nowFunc() so the
	// safety-net timer applies the backoff window after a failure
	// even when a parallel batch was already in flight. Without
	// this, the existing.createdAt (typically older than now) would
	// leave the deadline already expired and the next loop pass
	// would clamp delay to 0 → instant re-fire. The fresh-comment
	// latency cost is bounded by triageBatchTimeout (default 5 s).
	existing.createdAt = now
}

// flushOneTriage dispatches a single triage batch via the configured
// Triager.TriageBatch, then routes each verdict to the appropriate
// dispatch helper (handleApply / handleReply / handleDefer or the
// APPLY-batching buffer when enabled). On success per entry the
// agent bumps the per-thread iteration counter, marks the comment
// dedupKey in the in-memory `processed` map, AND persists the
// originating eventID into the matching SeenCommentIDs /
// SeenReviewIDs slice on PRState so a process restart or baseline
// reset cannot re-fire the just-handled verdict. APPLY verdicts
// routed to the apply buffer (applyBatching=true) skip the persist
// here because flushOneBatch owns that path's persist call.
//
// A TriageBatch error or an unexpected verdict count must NOT drop
// comments: the translator dedups by snapshot ID and the poller
// short-circuits unchanged PR snapshots, so a failed flush will not
// be re-emitted "naturally" on the next tick. Instead the agent
// re-buffers the failed batch via requeueTriageBatch so the next
// poller tick (or safety-net timer) drives the retry. This is the
// at-least-once contract: a transient LLM 5xx, parse failure, or
// upstream timeout cannot silently swallow reviewer feedback.
//
// Per-entry dispatch failures (handleApply / handleReply / handleDefer
// returning err) follow the SAME at-least-once contract: the failed
// entry is logged + emitted via EventDispatchFailed AND re-buffered
// via requeueTriageBatch so the next poller tick / safety-net timer
// re-triages and re-dispatches it. The translator's seen-set is
// persisted by the poller on the same pass that emitted the comment
// (prpoller.go: Notify upserts `next` after emit), so handleEvent
// will NOT re-fire the same comment naturally — without the in-agent
// re-queue, a transient reply-post or ticket-open failure on the
// batched path would silently drop reviewer feedback. Re-triaging on
// retry is acceptable: the verdict is idempotent for our routing,
// and skipping the LLM round-trip would require a parallel pending-
// dispatch queue with its own restart durability story.
func (a *PRCommentsAgent) flushOneTriage(ctx context.Context, logger *slog.Logger, batch *triageBatch, trigger string) {
	if batch == nil || len(batch.entries) == 0 {
		return
	}
	logger = logger.With(
		hclog.KeyRunID, batch.runID,
		hclog.KeyTicketID, batch.ticketID,
		"pr_number", batch.prNumber,
		"batch_size", len(batch.entries),
		"trigger", trigger,
	)
	logger.InfoContext(ctx, "pr comments: dispatching triage batch")

	reqs := make([]TriageRequest, 0, len(batch.entries))
	for _, e := range batch.entries {
		reqs = append(reqs, e.req)
	}
	// Detach from the Run ctx so cleanup can't SIGKILL an in-flight
	// LLM call. See prautoopener.go for the convention.
	triagerCtx, cancelTriager := context.WithTimeout(context.WithoutCancel(ctx), commentTriagerTimeout)
	verdicts, err := a.triager.TriageBatch(triagerCtx, reqs)
	cancelTriager()
	if err != nil {
		logger.WarnContext(ctx, "pr comments: triage batch failed; re-queueing entries for retry on next tick",
			hclog.KeyError, err)
		a.requeueTriageBatch(batch)
		return
	}
	if len(verdicts) != len(reqs) {
		logger.WarnContext(ctx, "pr comments: triage batch returned wrong verdict count; re-queueing entries for retry on next tick",
			"expected", len(reqs),
			"got", len(verdicts))
		a.requeueTriageBatch(batch)
		return
	}

	// failedEntries collects entries whose per-entry dispatch
	// (handleApply / handleReply / handleDefer) returned an error so
	// they can be re-buffered after the loop. The translator dedups
	// by snapshot ID and the poller short-circuits unchanged
	// snapshots, so without this re-queue a transient dispatch
	// failure (e.g. gh API timeout posting a reply) would silently
	// strand the entry. APPLY entries routed to a.bufferApply do NOT
	// land here — flushOneBatch owns their failure recovery. Pre-
	// allocate to len(batch.entries) so the slice doesn't grow under
	// a worst-case all-fail batch.
	var failedEntries []triageBatchEntry

	// Look up the run record once per batch — every entry shares
	// (RunID), so a single Get covers them all. We re-fetch per
	// entry inside bumpIteration anyway (read-modify-write through
	// PRState.CommentIterations), so this single fetch is purely for
	// the dispatch-side metadata that doesn't get persisted back.
	for i, entry := range batch.entries {
		v := verdicts[i]
		// Synthesise a BrokerEvent envelope for the per-verdict
		// emit / dispatch helpers from the entry metadata. The
		// helpers consume only the fields the original handleEvent
		// would have populated for the same comment, which we
		// captured at buffer time.
		eventEnvelope := BrokerEvent{
			Type:     entry.eventType,
			TaskID:   entry.req.RunID,
			RunID:    entry.req.RunID,
			TicketID: entry.req.TicketID,
			PRNumber: entry.req.PRNumber,
		}

		logger.InfoContext(ctx, "pr comments: triage verdict",
			"action", string(v.Action),
			"thread_root", entry.req.ThreadRoot,
			"reason", v.Reason,
		)

		// Instrument triage verdict so the Events Log surfaces
		// each per-comment decision alongside the batch wrapper
		// log line.
		a.emitEvent(eventEnvelope, EventTriageVerdict, func(ev *BrokerEvent) {
			ev.TriageAction = string(v.Action)
			ev.ThreadRoot = entry.req.ThreadRoot
			ev.Reason = truncate(v.Reason, 200)
		})

		// APPLY-batching fork: when enabled, the apply buffer
		// holds the verdict for the next poller tick's flushBatches
		// pass so multiple APPLY verdicts on the same PR land in a
		// single CodeFixer.Fix invocation. REPLY / DEFER stay
		// inline because they have no commit + push step.
		//
		// Empty-FixPrompt fallback: an APPLY verdict with no fix
		// instruction can't be coalesced into a CodeFixer.Fix call
		// (the runner has nothing to do), but silently dropping it
		// would strand the reviewer's comment — the upstream
		// snapshot dedup advances when the translator emits the
		// event, so this code is the only chance to act on it.
		// Synthesize a DEFER verdict so the comment opens a follow-
		// up ticket and gets an in-thread acknowledgement, then
		// fall through to the inline dispatch path below.
		if v.Action == TriageApply && a.applyBatching {
			if strings.TrimSpace(v.FixPrompt) == "" {
				logger.WarnContext(ctx, "pr comments: APPLY verdict has empty fix prompt; falling back to DEFER so the comment opens a follow-up ticket instead of being dropped",
					"comment_id", entry.eventID,
					"thread_root", entry.req.ThreadRoot,
				)
				v = deferFallbackForEmptyApply(entry.req, v)
				// Re-emit the triage verdict so the Events Log
				// surfaces the fallback decision — operators
				// auditing why a "DEFER" appeared on an APPLY
				// comment can correlate with this second
				// EventTriageVerdict line.
				a.emitEvent(eventEnvelope, EventTriageVerdict, func(ev *BrokerEvent) {
					ev.TriageAction = string(v.Action)
					ev.ThreadRoot = entry.req.ThreadRoot
					ev.Reason = truncate(v.Reason, 200)
				})
				// Fall through to dispatch (handleDefer) below;
				// the DEFER path has no commit/push step so it is
				// safe to dispatch inline regardless of the
				// applyBatching flag.
			} else {
				a.bufferApply(eventEnvelope, entry.req, v, entry.iterKey, entry.eventID)
				continue
			}
		}

		ref, err := a.dispatch(ctx, entry.req, v)
		if err != nil {
			// Partial-success APPLY: the fix commit landed but
			// the confirmation reply failed. Re-queueing would
			// re-run CodeFixer.Fix and produce a duplicate
			// commit, so route this shape through the
			// success-side accounting (mark seen, persist,
			// bump iteration) and emit a non-recoverable
			// dispatch-failed event so operators can post the
			// missing reply manually. See applyReplyError doc.
			var partial *applyReplyError
			if errors.As(err, &partial) {
				logger.WarnContext(ctx, "pr comments: apply commit landed but confirmation reply failed; marking seen to avoid duplicate fix on retry",
					"action", string(v.Action),
					"comment_id", entry.eventID,
					"commit_sha", partial.commitSHA,
					hclog.KeyError, partial.err)
				a.emitEvent(eventEnvelope, EventDispatchFailed, func(ev *BrokerEvent) {
					ev.Action = strings.ToLower(string(v.Action))
					ev.ArtifactRef = partial.commitSHA
					ev.Error = truncate(partial.err.Error(), 200)
					// Recoverable=false because re-running APPLY
					// would duplicate the already-landed commit.
					// Operators must post the missing reply
					// manually; the fix itself is durable.
					ev.Recoverable = false
				})
				ref = partial.commitSHA
				// Fall through to the success-side accounting
				// (persist seen-id + bump iteration) so the
				// translator's seen-set advances and the next
				// poll does not re-fire this comment.
			} else {
				logger.WarnContext(ctx, "pr comments: dispatch failed; re-queueing entry for retry on next tick",
					"action", string(v.Action),
					"comment_id", entry.eventID,
					hclog.KeyError, err)
				a.emitEvent(eventEnvelope, EventDispatchFailed, func(ev *BrokerEvent) {
					ev.Action = strings.ToLower(string(v.Action))
					ev.Error = truncate(err.Error(), 200)
					// Recoverable=true because the entry is re-buffered
					// for retry on the next poller tick / safety-net
					// timer; the in-agent re-queue is the only thing
					// that prevents the upstream snapshot dedup from
					// stranding this comment forever.
					ev.Recoverable = true
				})
				failedEntries = append(failedEntries, entry)
				continue
			}
		} else {
			a.emitEvent(eventEnvelope, EventDispatchSucceeded, func(ev *BrokerEvent) {
				ev.Action = strings.ToLower(string(v.Action))
				ev.ArtifactRef = ref
			})
		}

		a.mu.Lock()
		a.processed[entry.dedupKey] = true
		a.mu.Unlock()

		// Persistent seen-mark for the dispatched entry. Split by
		// originating event type so EventPRCommented IDs land in
		// SeenCommentIDs and EventPRReviewed IDs land in
		// SeenReviewIDs — the translator's per-namespace dedup keys
		// on the right slice only when each setter writes to its
		// matching column. Without this persist step a process
		// restart or baseline reset would re-fire the just-handled
		// REPLY / DEFER (and inline-dispatched APPLY) verdict because
		// the in-memory `processed` map is process-local, just like
		// the APPLY-batch path persists seen IDs in flushOneBatch.
		// The applyBatching APPLY branch above SKIPS this section
		// (continue) so flushOneBatch keeps owning that path's
		// persist call exclusively.
		a.persistSeenForDispatch(ctx, logger, entry)

		// Re-fetch the run record per entry so concurrent poller
		// writes against PRState are not clobbered. Same posture
		// as the prior inline path's per-entry bumpIteration.
		fresh, err := a.store.Get(ctx, entry.req.RunID)
		if err != nil {
			if errors.Is(err, ErrRunNotFound) {
				continue
			}
			logger.WarnContext(ctx, "pr comments: triage flush fetch run record failed",
				hclog.KeyError, err, "comment_id", entry.eventID)
			continue
		}
		if err := a.bumpIteration(ctx, fresh, entry.iterKey); err != nil {
			logger.WarnContext(ctx, "pr comments: bump iteration failed",
				hclog.KeyError, err, "comment_id", entry.eventID)
		}
	}

	// Re-buffer dispatch-failed entries so the next poller tick (or
	// safety-net timer) retries them. requeueTriageBatch handles the
	// merge with any parallel batch handleEvent may have created
	// while this flush was in flight, so a transient gh / ticket-
	// creator error cannot strand reviewer feedback once the
	// translator has marked the originating ID as seen.
	if len(failedEntries) > 0 {
		retry := &triageBatch{
			runID:     batch.runID,
			ticketID:  batch.ticketID,
			branch:    batch.branch,
			prNumber:  batch.prNumber,
			createdAt: batch.createdAt,
			entries:   failedEntries,
		}
		a.requeueTriageBatch(retry)
	}
}

// persistSeenForDispatch writes the entry's eventID into the
// per-namespace seen slice on PRState (SeenCommentIDs for
// EventPRCommented, SeenReviewIDs for EventPRReviewed). Called from
// the triage-flush success path to make non-batched APPLY, REPLY and
// DEFER verdicts durable across restarts — without this, a process
// restart between dispatch and the next poll would re-fire the
// already-handled comment because in-memory dedup is reset.
//
// On persist failure the entry is enqueued onto a.pendingPersist so
// the next tick (poller or safety-net timer) retries the write. This
// is load-bearing for the partial-success APPLY path: the commit has
// already landed on the remote, and re-running CodeFixer.Fix would
// duplicate it. The in-memory `processed` map prevents same-process
// re-dispatch; the pendingPersist drain closes the cross-tick window
// before any restart could clear that map. Operators are notified
// via a non-recoverable EventDispatchFailed (action="persist_drift")
// so the residual cross-restart risk stays observable.
func (a *PRCommentsAgent) persistSeenForDispatch(ctx context.Context, logger *slog.Logger, entry triageBatchEntry) {
	err := a.persistSeenOnce(ctx, entry.req.RunID, entry.eventType, entry.eventID)
	if err == nil {
		return
	}
	logger.WarnContext(ctx, "pr comments: triage flush persist seen-id failed; queued for retry on next tick",
		hclog.KeyError, err,
		"event_id", entry.eventID,
		"event_type", string(entry.eventType),
	)
	a.enqueuePendingPersist(pendingPersistEntry{
		runID:     entry.req.RunID,
		eventType: entry.eventType,
		eventID:   entry.eventID,
		ticketID:  entry.req.TicketID,
		prNumber:  entry.req.PRNumber,
	})
	a.emitEvent(BrokerEvent{
		TaskID:   entry.req.RunID,
		RunID:    entry.req.RunID,
		TicketID: entry.req.TicketID,
		PRNumber: entry.req.PRNumber,
	}, EventDispatchFailed, func(ev *BrokerEvent) {
		ev.Action = "persist_drift"
		ev.Error = truncate(err.Error(), 200)
		// Recoverable=false because the dispatch side effect (commit
		// or reply) has already landed; the only remaining risk is
		// a process restart before the pendingPersist drain succeeds.
		// Surface the non-recoverable shape so the operator-facing TUI
		// flags it for action rather than treating it as a routine
		// retry.
		ev.Recoverable = false
	})
}

// persistSeenOnce attempts a single AppendSeen* write and returns the
// underlying RunStore error. Split out so persistSeenForDispatch and
// drainPendingPersist share the same per-namespace dispatch — keeping
// the namespace switch in one place prevents EventPRCommented IDs
// from leaking into the SeenReviewIDs column on a future event-type
// addition.
func (a *PRCommentsAgent) persistSeenOnce(ctx context.Context, runID string, eventType BrokerEventType, eventID string) error {
	switch eventType {
	case EventPRCommented:
		return a.store.AppendSeenCommentIDs(ctx, runID, []string{eventID})
	case EventPRReviewed:
		return a.store.AppendSeenReviewIDs(ctx, runID, []string{eventID})
	default:
		// Unknown event type — treat as a no-op rather than a hard
		// error so a future event addition cannot crash the agent's
		// dispatch loop. The seen-id will simply not be persisted,
		// matching the prior behaviour for unhandled event types.
		return nil
	}
}

// enqueuePendingPersist adds an entry to the pendingPersist queue,
// deduping against existing entries so a flapping store does not
// grow the queue past one slot per (runID, eventType, eventID).
// firstFailure is preserved across requeues so the operator-facing
// log line surfaces the true age of the stuck entry.
func (a *PRCommentsAgent) enqueuePendingPersist(entry pendingPersistEntry) {
	a.pendingPersistMu.Lock()
	defer a.pendingPersistMu.Unlock()
	for _, existing := range a.pendingPersist {
		if existing.runID == entry.runID &&
			existing.eventType == entry.eventType &&
			existing.eventID == entry.eventID {
			// Already queued — leave the existing entry in place so
			// firstFailure / attempts continue to accumulate.
			return
		}
	}
	now := a.nowFunc()
	if entry.firstFailure.IsZero() {
		entry.firstFailure = now
	}
	a.pendingPersist = append(a.pendingPersist, entry)
}

// drainPendingPersist retries every queued AppendSeen* write. Called
// at the top of every tick handler (poller_tick and safety-net
// timeout) so a transient store outage that recovers gets the
// persist applied while the agent is still alive — closing the
// in-process duplicate-commit window for partial-success APPLY and
// batched APPLY whose persist had failed on a previous tick.
//
// Entries that still fail are re-queued; firstFailure is preserved
// so the next drain's WARN log can surface how long the entry has
// been stuck. The drain takes a snapshot under the lock, releases
// it, then re-acquires only if any entry needs requeueing — keeping
// the lock window narrow so a slow store doesn't block enqueue
// callers from the dispatch path.
func (a *PRCommentsAgent) drainPendingPersist(ctx context.Context) {
	a.pendingPersistMu.Lock()
	if len(a.pendingPersist) == 0 {
		a.pendingPersistMu.Unlock()
		return
	}
	pending := a.pendingPersist
	a.pendingPersist = nil
	a.pendingPersistMu.Unlock()

	logger := hclog.FromContext(ctx)
	now := a.nowFunc()
	var stillFailing []pendingPersistEntry
	for _, p := range pending {
		p.attempts++
		p.lastAttempt = now
		err := a.persistSeenOnce(ctx, p.runID, p.eventType, p.eventID)
		if err == nil {
			logger.InfoContext(ctx, "pr comments: pending persist drained",
				hclog.KeyRunID, p.runID,
				"event_id", p.eventID,
				"event_type", string(p.eventType),
				"attempts", p.attempts,
				"queued_for", now.Sub(p.firstFailure).String(),
			)
			continue
		}
		logger.WarnContext(ctx, "pr comments: pending persist still failing; will retry on next tick",
			hclog.KeyError, err,
			hclog.KeyRunID, p.runID,
			"event_id", p.eventID,
			"event_type", string(p.eventType),
			"attempts", p.attempts,
			"queued_for", now.Sub(p.firstFailure).String(),
		)
		stillFailing = append(stillFailing, p)
	}
	if len(stillFailing) == 0 {
		return
	}
	a.pendingPersistMu.Lock()
	defer a.pendingPersistMu.Unlock()
	// Prepend stillFailing so the oldest entries stay at the front of
	// the queue even if a parallel persist failure (from a triage
	// flush running between drain release and reacquire) added new
	// tail entries. Dedup against the new tail so a parallel enqueue
	// of the SAME (runID, eventType, eventID) does not double the
	// slot count.
	tail := a.pendingPersist
	merged := make([]pendingPersistEntry, 0, len(stillFailing)+len(tail))
	seen := make(map[string]struct{}, len(stillFailing))
	for _, p := range stillFailing {
		key := pendingPersistKey(p.runID, p.eventType, p.eventID)
		seen[key] = struct{}{}
		merged = append(merged, p)
	}
	for _, p := range tail {
		key := pendingPersistKey(p.runID, p.eventType, p.eventID)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		merged = append(merged, p)
	}
	a.pendingPersist = merged
}

// pendingPersistKey builds the dedup key used by enqueuePendingPersist
// and drainPendingPersist's merge step. Collapsing to a single string
// keeps the dedup hash trivially comparable without sacrificing the
// per-namespace separation between SeenCommentIDs and SeenReviewIDs.
func pendingPersistKey(runID string, eventType BrokerEventType, eventID string) string {
	return fmt.Sprintf("%s#%s#%s", runID, string(eventType), eventID)
}

// enqueuePendingPersistForBatch queues every eventID in ids onto
// pendingPersist under the given event type, then emits a single
// non-recoverable EventDispatchFailed (action="persist_drift") so
// the operator-facing TUI surfaces the cross-restart risk for the
// whole batch in one event. Used by flushOneBatch when the
// AppendSeen* call after a successful CodeFixer.Fix fails — the
// commit has already landed on the remote, so re-running Fix would
// duplicate it; the queue + drain closes the in-process window.
func (a *PRCommentsAgent) enqueuePendingPersistForBatch(batch *applyBatch, eventType BrokerEventType, ids []string, persistErr error) {
	if len(ids) == 0 {
		return
	}
	for _, id := range ids {
		a.enqueuePendingPersist(pendingPersistEntry{
			runID:     batch.runID,
			eventType: eventType,
			eventID:   id,
			ticketID:  batch.ticketID,
			prNumber:  batch.prNumber,
		})
	}
	a.emitEvent(BrokerEvent{
		TaskID:   batch.runID,
		RunID:    batch.runID,
		TicketID: batch.ticketID,
		PRNumber: batch.prNumber,
	}, EventDispatchFailed, func(ev *BrokerEvent) {
		ev.Action = "persist_drift"
		ev.Error = truncate(persistErr.Error(), 200)
		// Recoverable=false because the apply commit has already
		// landed on the remote — the residual risk is a process
		// restart before the pendingPersist drain succeeds, not a
		// retry of the dispatch itself.
		ev.Recoverable = false
		ev.BatchCount = len(ids)
		ev.BatchCommentIDs = append([]string(nil), ids...)
	})
}

// deferFallbackForEmptyApply synthesizes a DEFER verdict from an
// APPLY verdict whose FixPrompt the LLM left empty. The reviewer's
// feedback is captured in a follow-up ticket (so it isn't stranded)
// and acknowledged in-thread (so the reviewer knows the bot saw the
// comment but couldn't auto-apply). The original Reason is preserved
// in the ticket body so an operator picking up the ticket sees what
// the classifier was trying to do.
//
// Without this fallback the batched APPLY path silently dropped any
// APPLY verdict with an empty FixPrompt — the upstream snapshot
// dedup would have advanced past the comment, so it could never be
// surfaced again. Routing through DEFER keeps the at-least-once
// dispatch contract intact for the malformed-verdict edge case.
func deferFallbackForEmptyApply(req TriageRequest, original TriageVerdict) TriageVerdict {
	title := fmt.Sprintf("Manual review needed: PR #%d comment", req.PRNumber)
	if path := strings.TrimSpace(req.CommentPath); path != "" {
		if req.CommentLine > 0 {
			title = fmt.Sprintf("Manual review needed: %s:%d", path, req.CommentLine)
		} else {
			title = fmt.Sprintf("Manual review needed: %s", path)
		}
	}
	reason := strings.TrimSpace(original.Reason)
	if reason == "" {
		reason = "Triage classifier returned APPLY but no FixPrompt; the comment cannot be auto-applied without a concrete instruction."
	} else {
		reason = fmt.Sprintf("Triage classifier returned APPLY but no FixPrompt (classifier reason: %q); the comment cannot be auto-applied without a concrete instruction.", reason)
	}
	reply := "I couldn't auto-apply this suggestion (the triage classifier didn't produce a fix instruction). I've opened a follow-up ticket so a human can take a look."
	return TriageVerdict{
		Action:      TriageDefer,
		Reason:      reason,
		ReplyBody:   reply,
		DeferTitle:  title,
		DeferLabels: []string{"pr-comment-fallback", "needs-triage"},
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
	case TriageDrop:
		return a.handleDrop(ctx, req, v)
	default:
		return "", fmt.Errorf("prcomments: unknown triage action %q", v.Action)
	}
}

// applyBatchKey returns the map key for the buffered APPLY entries
// belonging to a single (run, PR) pair. Coalescing on this key —
// rather than per-run — keeps fixes for two parallel PRs on the same
// run (rare today, but the run / branch model doesn't forbid it)
// from being merged into a single subagent invocation against the
// wrong worktree.
func applyBatchKey(runID string, prNumber int) string {
	return fmt.Sprintf("%s#%d", runID, prNumber)
}

// bufferApply enqueues an APPLY verdict for the next flush. The
// per-batch buffer dedupes against the eventID so a duplicate event
// (re-emit during a baseline-reset window, repeated tick cohort)
// doesn't double-apply the same fix. When the buffer reaches the
// configured ceiling, the leftover entries roll over to the next
// tick — bufferApply still records them, but flushOneBatch will
// only consume up to applyMaxBatch entries per tick and re-buffer
// the remainder.
func (a *PRCommentsAgent) bufferApply(
	e BrokerEvent,
	req TriageRequest,
	v TriageVerdict,
	iterKey string,
	eventID string,
) {
	a.applyMu.Lock()
	defer a.applyMu.Unlock()

	key := applyBatchKey(req.RunID, req.PRNumber)
	batch, ok := a.applyBatches[key]
	if !ok {
		batch = &applyBatch{
			runID:    req.RunID,
			ticketID: req.TicketID,
			branch:   req.Branch,
			prNumber: req.PRNumber,
		}
		a.applyBatches[key] = batch
	}
	// Dedupe against the existing buffer: a single comment must not
	// be applied twice in one batch, but a comment reapplied across
	// ticks (the failed-flush retry case) is expected and handled
	// by AppendSeenCommentIDs running only on success.
	for _, existing := range batch.entries {
		if existing.eventID == eventID {
			return
		}
	}
	batch.entries = append(batch.entries, applyBatchEntry{
		fix: FixContext{
			CommentID:               req.ThreadRoot,
			FixPrompt:               v.FixPrompt,
			CommentPath:             req.CommentPath,
			CommentLine:             req.CommentLine,
			ReplyInReplyToCommentID: req.ReplyInReplyToCommentID,
		},
		verdict:          v,
		iterKey:          iterKey,
		eventType:        e.Type,
		eventID:          eventID,
		prNumber:         req.PRNumber,
		replyInReplyToID: req.ReplyInReplyToCommentID,
	})
}

// flushBatches drains every per-(run, PR) buffer and dispatches each
// as a single CodeFixer.Fix call. Iteration is sequential so a slow
// subagent on one PR can't push the broker's tick cadence by holding
// other batches; each Fix invocation is on the order of a single LLM
// call, same posture as the inline handleApply path.
//
// Batches that exceed applyMaxBatch are sliced: only the first
// applyMaxBatch entries dispatch this tick; the rest stay buffered
// and flush on the NEXT tick. The slice keeps insertion order so a
// reviewer who left ten nits sees the first ten apply on tick N and
// the eleventh apply on tick N+1.
func (a *PRCommentsAgent) flushBatches(ctx context.Context) {
	a.applyMu.Lock()
	if len(a.applyBatches) == 0 {
		a.applyMu.Unlock()
		return
	}
	// Snapshot every batch's pending entries up to the per-flush cap.
	// Re-buffered overflow entries stay in a.applyBatches so the next
	// tick sees them; consumed entries leave the map only when the
	// batch is fully drained.
	var pendings []*applyBatch
	for key, b := range a.applyBatches {
		take, leftover := splitBatchEntries(b.entries, a.applyMaxBatch)
		if len(take) == 0 {
			continue
		}
		pendings = append(pendings, &applyBatch{
			runID:    b.runID,
			ticketID: b.ticketID,
			branch:   b.branch,
			prNumber: b.prNumber,
			entries:  take,
		})
		if len(leftover) == 0 {
			delete(a.applyBatches, key)
			continue
		}
		b.entries = leftover
	}
	a.applyMu.Unlock()

	logger := hclog.FromContext(ctx)
	for _, b := range pendings {
		a.flushOneBatch(ctx, logger, b)
	}
}

// splitBatchEntries returns the first `cap` entries plus the
// remaining tail. A non-positive cap is treated as "no limit" so a
// misconfigured option doesn't silently drop work; the option
// applies its own coercion to >= 1, but defensive splitting keeps
// the behaviour safe regardless.
func splitBatchEntries(entries []applyBatchEntry, cap int) (take, leftover []applyBatchEntry) {
	if cap <= 0 || len(entries) <= cap {
		return entries, nil
	}
	return entries[:cap], entries[cap:]
}

// flushOneBatch dispatches a single batch via CodeFixer.Fix, posts
// a per-comment reply for every entry, marks the batch persistently
// seen via the per-namespace AppendSeen* setters, and bumps the
// per-thread iteration counter.
//
// Failure-mode contract: when CodeFixer.Fix returns an error the
// flush helper RE-BUFFERS the batch entries via requeueBatch so the
// NEXT EventPRPollerTick retries them. Without the re-buffer, a
// transient subagent failure would lose the entries permanently —
// the GitHub poller short-circuits its tick when no new PR activity
// has landed (poller.go's "skip if updatedAt and terminal check
// names are unchanged" path), so the dropped batch would never be
// rediscovered without an unrelated poll-triggering event. The
// per-comment in-memory `processed` map is also untouched on
// failure for the same reason — see bufferApply's contract.
func (a *PRCommentsAgent) flushOneBatch(ctx context.Context, logger *slog.Logger, batch *applyBatch) {
	if batch == nil || len(batch.entries) == 0 {
		return
	}
	logger = logger.With(
		hclog.KeyRunID, batch.runID,
		hclog.KeyTicketID, batch.ticketID,
		"pr_number", batch.prNumber,
		"batch_size", len(batch.entries),
	)
	logger.InfoContext(ctx, "pr comments: dispatching apply batch")

	fixes := make([]FixContext, 0, len(batch.entries))
	for _, e := range batch.entries {
		fixes = append(fixes, e.fix)
	}
	result, err := a.runFix(ctx, CodeFixRequest{
		RunID:    batch.runID,
		TicketID: batch.ticketID,
		Branch:   batch.branch,
		Fixes:    fixes,
	})
	if err != nil {
		logger.WarnContext(ctx, "pr comments: apply batch dispatch failed", hclog.KeyError, err)
		// Re-buffer the failed entries so the next EventPRPollerTick
		// retries them. The poller's tick gate skips polls when the
		// PR shows no new activity, so without this re-queue a
		// transient subagent failure would drop the entries
		// permanently.
		a.requeueBatch(batch)
		// EventDispatchFailed for the batch as a whole — every entry
		// shares the failure, so emit one event rather than N. The
		// agent does NOT mark any comment seen / processed; the
		// re-buffered entries plus the next tick drive the retry.
		a.emitEvent(BrokerEvent{
			TaskID: batch.runID, RunID: batch.runID, TicketID: batch.ticketID,
			PRNumber: batch.prNumber,
		}, EventDispatchFailed, func(ev *BrokerEvent) {
			ev.Action = "apply"
			ev.Error = truncate(err.Error(), 200)
			ev.Recoverable = true
			ev.BatchCount = len(batch.entries)
			ev.BatchCommentIDs = batchEntryIDs(batch.entries)
		})
		return
	}

	// Per-comment reply pass. A single reply failure is logged but
	// does NOT abort the rest of the batch — the commit has already
	// landed on the remote, so the reviewer needs to see SOMETHING
	// in the thread; partial coverage beats no coverage.
	for _, entry := range batch.entries {
		body := applyReplyBody(entry.verdict, result)
		// Detach from the Run ctx so cleanup can't SIGKILL an
		// in-flight gh subprocess. See prautoopener.go.
		replyCtx, cancelReply := context.WithTimeout(context.WithoutCancel(ctx), commentReplierTimeout)
		err := a.replier.AddReply(replyCtx, batch.prNumber, entry.replyInReplyToID, body)
		cancelReply()
		if err != nil {
			logger.WarnContext(ctx, "pr comments: apply batch reply failed",
				hclog.KeyError, err, "comment_id", entry.eventID)
			// Continue posting replies for the rest of the batch.
		}
	}

	// Persistent seen-mark for every entry in the batch. Split by
	// originating event type so EventPRCommented IDs land in
	// SeenCommentIDs and EventPRReviewed IDs land in SeenReviewIDs —
	// the translator's per-namespace dedup keys on the right slice
	// only when each setter writes to its matching column. Mixing
	// the two namespaces leaves review activity unmarked and
	// re-fires it on every poll. See review feedback on the
	// previous attempt.
	//
	// Persist failures route through enqueuePendingPersistForBatch so
	// the next tick's drainPendingPersist retries the writes. Without
	// the queue, a transient store outage at this point would leave
	// the in-memory `processed` map as the only dedup line — and a
	// process restart before the next successful poll would clear
	// that map, re-fire the same APPLY entries, and produce a
	// duplicate commit (the apply commit is already on the remote at
	// this point because CodeFixer.Fix has returned successfully).
	ids := batchEntryIDs(batch.entries)
	commentIDs, reviewIDs := splitBatchIDsByEvent(batch.entries)
	if err := a.store.AppendSeenCommentIDs(ctx, batch.runID, commentIDs); err != nil {
		logger.WarnContext(ctx, "pr comments: apply batch persist seen-comment-ids failed; queued for retry on next tick",
			hclog.KeyError, err, "comment_ids", commentIDs)
		a.enqueuePendingPersistForBatch(batch, EventPRCommented, commentIDs, err)
	}
	if err := a.store.AppendSeenReviewIDs(ctx, batch.runID, reviewIDs); err != nil {
		logger.WarnContext(ctx, "pr comments: apply batch persist seen-review-ids failed; queued for retry on next tick",
			hclog.KeyError, err, "review_ids", reviewIDs)
		a.enqueuePendingPersistForBatch(batch, EventPRReviewed, reviewIDs, err)
	}

	// Per-entry iteration bump and in-memory dedup. The fresh Get
	// inside bumpIteration handles concurrent poller writes; the
	// in-memory map keeps duplicates within the current lifetime
	// from racing into a second buffer slot before the poller's
	// next tick.
	a.mu.Lock()
	for _, entry := range batch.entries {
		a.processed[dedupKey(batch.runID, entry.eventID)] = true
	}
	a.mu.Unlock()
	for _, entry := range batch.entries {
		// Read the latest record per entry so a multi-entry batch's
		// CommentIterations bumps stack correctly across the keys.
		record, err := a.store.Get(ctx, batch.runID)
		if err != nil {
			if errors.Is(err, ErrRunNotFound) {
				continue
			}
			logger.WarnContext(ctx, "pr comments: apply batch fetch run record failed",
				hclog.KeyError, err)
			continue
		}
		if err := a.bumpIteration(ctx, record, entry.iterKey); err != nil {
			logger.WarnContext(ctx, "pr comments: apply batch bump iteration failed",
				hclog.KeyError, err, "iter_key", entry.iterKey)
		}
	}

	logger.InfoContext(ctx, "pr comments: apply batch dispatched",
		"commit_sha", result.CommitSHA, "no_change", result.NoChange)
	a.emitEvent(BrokerEvent{
		TaskID: batch.runID, RunID: batch.runID, TicketID: batch.ticketID,
		PRNumber: batch.prNumber,
	}, EventApplyBatchDispatched, func(ev *BrokerEvent) {
		ev.Action = "apply"
		ev.ArtifactRef = result.CommitSHA
		ev.BatchCount = len(batch.entries)
		ev.BatchCommentIDs = ids
	})
}

// batchEntryIDs returns the eventIDs from a batch entry slice in
// insertion order. Used as the BatchCommentIDs field on
// EventApplyBatchDispatched / EventDispatchFailed so the operator-
// facing event lists every comment in the dispatched batch
// regardless of its originating event type.
func batchEntryIDs(entries []applyBatchEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.eventID)
	}
	return out
}

// splitBatchIDsByEvent partitions a batch's entry IDs into the two
// dedup namespaces the persistent PRState tracks. EventPRCommented
// IDs go to SeenCommentIDs (used by the poller's per-comment dedup
// loop); EventPRReviewed IDs go to SeenReviewIDs (used by the
// review dedup loop). Any other event type is intentionally
// dropped — shouldHandle filters bufferApply's intake to those
// two types, but defensive partitioning means a future event
// addition can't silently land in the wrong namespace.
func splitBatchIDsByEvent(entries []applyBatchEntry) (commentIDs, reviewIDs []string) {
	for _, e := range entries {
		switch e.eventType {
		case EventPRCommented:
			commentIDs = append(commentIDs, e.eventID)
		case EventPRReviewed:
			reviewIDs = append(reviewIDs, e.eventID)
		}
	}
	return commentIDs, reviewIDs
}

// requeueBatch puts a failed flush's entries back into the per-PR
// buffer so the next EventPRPollerTick will retry them. Two cases
// matter:
//
//  1. No buffer entry exists for (run, PR) — the simple case;
//     reinstall the original batch.
//  2. The buffer was repopulated while the failed flush was in
//     flight (a fresh poller tick surfaced new APPLY verdicts on
//     the same PR). Prepend the failed entries onto the existing
//     buffer so the retry order matches the original arrival
//     order, and dedupe by eventID so the new arrivals don't
//     clobber an earlier failed entry's verdict / iteration key.
//
// The eventID dedup is the same posture bufferApply uses on the
// intake side: a single comment must not occupy two buffer slots,
// because both would dispatch on the next flush and the second
// would post a duplicate reply.
func (a *PRCommentsAgent) requeueBatch(batch *applyBatch) {
	if batch == nil || len(batch.entries) == 0 {
		return
	}
	a.applyMu.Lock()
	defer a.applyMu.Unlock()
	key := applyBatchKey(batch.runID, batch.prNumber)
	existing, ok := a.applyBatches[key]
	if !ok {
		// Reinstall the original batch verbatim; no merge needed.
		a.applyBatches[key] = &applyBatch{
			runID:    batch.runID,
			ticketID: batch.ticketID,
			branch:   batch.branch,
			prNumber: batch.prNumber,
			entries:  append([]applyBatchEntry(nil), batch.entries...),
		}
		return
	}
	// Merge: failed entries first (preserve original arrival
	// order), then the new arrivals, deduped by eventID.
	seen := make(map[string]struct{}, len(batch.entries)+len(existing.entries))
	merged := make([]applyBatchEntry, 0, len(batch.entries)+len(existing.entries))
	for _, e := range batch.entries {
		if _, dup := seen[e.eventID]; dup {
			continue
		}
		seen[e.eventID] = struct{}{}
		merged = append(merged, e)
	}
	for _, e := range existing.entries {
		if _, dup := seen[e.eventID]; dup {
			continue
		}
		seen[e.eventID] = struct{}{}
		merged = append(merged, e)
	}
	existing.entries = merged
}

// applyReplyError signals a partial-success APPLY: the underlying
// CodeFixer.Fix call landed (and the commit is durable on the remote)
// but the follow-on confirmation reply could not be posted. The
// dispatch loop in flushOneTriage uses errors.As to detect this
// shape and AVOID re-queueing the entry — re-queueing would re-run
// CodeFixer.Fix on the next tick and produce a duplicate commit for
// the same review comment, since CodeFixer is not idempotent at the
// commit level (each invocation is a fresh subagent run that pushes
// whatever it produces).
//
// The reply gap is observable via EventDispatchFailed (Recoverable=
// false, ArtifactRef=commitSHA) so operators can post the missing
// confirmation manually when the gh API recovers; the fix itself is
// already in the reviewer's branch. This mirrors the apply-batching
// path's contract in flushOneBatch: a per-comment reply failure
// after a successful Fix is logged-and-continued, not retried.
type applyReplyError struct {
	commitSHA string
	err       error
}

func (e *applyReplyError) Error() string {
	return fmt.Sprintf("apply: fix landed at %s but confirmation reply failed: %v",
		e.commitSHA, e.err)
}

func (e *applyReplyError) Unwrap() error { return e.err }

// handleApply drives the CodeFixer for a single APPLY verdict and
// posts a confirmation reply. Phase 4 wires the agent's per-tick
// batching path on top of CodeFixer.Fix so a flush of N buffered
// APPLY verdicts produces a single commit + push; this single-fix
// helper remains as the inline path when the agent has not been
// configured to coalesce on the tick boundary.
//
// Failure splits into two shapes:
//
//  1. CodeFixer.Fix returns an error — the commit never landed; the
//     caller may retry the whole APPLY safely.
//  2. CodeFixer.Fix succeeds but AddReply fails — the commit IS
//     already on the remote. Returning a plain wrapped error from
//     here would route the entry through requeueTriageBatch and
//     re-trigger CodeFixer.Fix on the next tick, producing a SECOND
//     commit for the same review comment. To prevent that, the
//     reply failure is wrapped in *applyReplyError so flushOneTriage
//     can detect the partial-success shape via errors.As and route
//     it to the "log + mark seen + emit dispatch-failed (non-
//     recoverable)" branch instead of the requeue branch.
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
	result, err := a.runFix(ctx, fixReq)
	if err != nil {
		return "", fmt.Errorf("apply: %w", err)
	}

	body := applyReplyBody(v, result)
	// Detach from the Run ctx so cleanup can't SIGKILL an in-flight
	// gh subprocess. See prautoopener.go.
	replyCtx, cancelReply := context.WithTimeout(context.WithoutCancel(ctx), commentReplierTimeout)
	err = a.replier.AddReply(replyCtx, req.PRNumber, req.ReplyInReplyToCommentID, body)
	cancelReply()
	if err != nil {
		// Wrap in *applyReplyError, NOT fmt.Errorf, so flushOneTriage
		// can errors.As-detect the partial-success shape and skip the
		// requeue. A plain wrapped error here would silently produce
		// a duplicate commit on the next retry tick.
		return result.CommitSHA, &applyReplyError{commitSHA: result.CommitSHA, err: err}
	}
	return result.CommitSHA, nil
}

// handleReply posts the Triager-drafted body verbatim.
func (a *PRCommentsAgent) handleReply(ctx context.Context, req TriageRequest, v TriageVerdict) (string, error) {
	if strings.TrimSpace(v.ReplyBody) == "" {
		return "", errors.New("reply: body is empty")
	}
	// Detach from the Run ctx so cleanup can't SIGKILL an in-flight
	// gh subprocess. See prautoopener.go.
	replyCtx, cancelReply := context.WithTimeout(context.WithoutCancel(ctx), commentReplierTimeout)
	err := a.replier.AddReply(replyCtx, req.PRNumber, req.ReplyInReplyToCommentID, v.ReplyBody)
	cancelReply()
	if err != nil {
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
	// Detach from the Run ctx so cleanup can't SIGKILL an in-flight
	// bd-create subprocess. See prautoopener.go.
	ticketsCtx, cancelTickets := context.WithTimeout(context.WithoutCancel(ctx), commentTicketsTimeout)
	ticketID, err := a.tickets.Create(ticketsCtx, TicketCreateRequest{
		Title:    v.DeferTitle,
		Body:     deferBodyFromVerdict(req, v),
		Labels:   v.DeferLabels,
		ParentID: req.TicketID,
	})
	cancelTickets()
	if err != nil {
		return "", fmt.Errorf("defer: create ticket: %w", err)
	}
	body := v.ReplyBody
	if strings.TrimSpace(ticketID) != "" {
		body = strings.TrimRight(body, "\n") + fmt.Sprintf("\n\nTracking as %s.", ticketID)
	}
	// Detach the reply call too — same shutdown race surface.
	replyCtx, cancelReply := context.WithTimeout(context.WithoutCancel(ctx), commentReplierTimeout)
	err = a.replier.AddReply(replyCtx, req.PRNumber, req.ReplyInReplyToCommentID, body)
	cancelReply()
	if err != nil {
		return "", fmt.Errorf("defer: post reply: %w", err)
	}
	return ticketID, nil
}

// handleDrop is the no-op dispatch path for TriageDrop verdicts. It
// emits an EventTriageDropped so the Events Log surfaces the drop —
// without that, an operator scanning the log would see the
// preceding EventTriageVerdict and then silence, which reads as the
// agent silently swallowing the comment. The returned ArtifactRef
// is empty (no commit, no ticket) and the error is always nil; the
// caller's success-path accounting (mark seen in-memory + persist
// SeenCommentIDs / SeenReviewIDs) handles the bookkeeping that
// keeps the comment from re-firing on restart, so this helper has
// nothing else to do.
//
// Returning (string, error) keeps the signature symmetric with
// handleApply / handleReply / handleDefer so the dispatch switch
// stays uniform and a future handler addition is a one-line edit.
func (a *PRCommentsAgent) handleDrop(_ context.Context, req TriageRequest, v TriageVerdict) (string, error) {
	a.emitEvent(BrokerEvent{
		TaskID:   req.RunID,
		TicketID: req.TicketID,
		PRNumber: req.PRNumber,
	}, EventTriageDropped, func(ev *BrokerEvent) {
		ev.ThreadRoot = req.ThreadRoot
		ev.Reason = truncate(v.Reason, 200)
	})
	return "", nil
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
// events) or PRState.SeenReviewIDs (for review events) via the narrow
// store setters AppendSeenCommentIDs / AppendSeenReviewIDs.
//
// The narrow setters are atomic at the SQL layer: they rewrite only the
// targeted seen_*_ids JSON path while preserving every other PRState
// key (and merge_cleanup_state) by construction. Compared with the
// previous Get→mutate→Upsert path, this eliminates the clobber risk
// against a concurrent poller Upsert that races between our read and
// our write — the setter never reads the sibling fields into Go
// memory, so there is nothing stale to write back.
//
// Empty / nil ID inputs are a no-op inside the store contract, but
// callers reach this function with a non-empty eventID by construction
// (BrokerEvent dispatch already filtered on Type and the activity ID
// is sourced from the GitHub poller snapshot), so the empty path is
// guarded purely defensively.
func (a *PRCommentsAgent) markEventSeen(ctx context.Context, runID string, evType BrokerEventType, eventID string) error {
	if eventID == "" {
		return nil
	}
	switch evType {
	case EventPRCommented:
		if err := a.store.AppendSeenCommentIDs(ctx, runID, []string{eventID}); err != nil {
			return fmt.Errorf("mark seen: append comment id: %w", err)
		}
		return nil
	case EventPRReviewed:
		if err := a.store.AppendSeenReviewIDs(ctx, runID, []string{eventID}); err != nil {
			return fmt.Errorf("mark seen: append review id: %w", err)
		}
		return nil
	default:
		// Caller already filtered to the two event types via
		// shouldHandle; treat anything else as a no-op rather than an
		// error so a future event addition doesn't silently break the
		// terminal-state path.
		return nil
	}
}

// runFix is the single CodeFixer.Fix dispatch point for both the
// inline and the batched APPLY paths. Wrapping the call here lets
// the per-RunID *KeyedLocker (when configured via
// WithPRCommentsLocker) hold across the runner+commit+push without
// each call site re-implementing the lock dance — and makes it
// impossible for a future caller to bypass the serialisation by
// invoking a.fixer.Fix directly.
//
// A nil locker disables the wrapping; the call is identical to the
// pre-locker behaviour. An empty RunID is treated as a shared
// "anonymous" lock bucket — defensive, since CodeFixRequest carries
// the run id from validated upstream sources, but a future regression
// that drops the field would still serialise rather than open a
// race.
func (a *PRCommentsAgent) runFix(ctx context.Context, req CodeFixRequest) (CodeFixResult, error) {
	if a.locker != nil {
		a.locker.Lock(req.RunID)
		defer a.locker.Unlock(req.RunID)
	}
	// Detach from the Run ctx so cleanup can't SIGKILL an in-flight
	// claude-CLI subprocess mid-fix. See prautoopener.go for the
	// convention.
	fixerCtx, cancelFixer := context.WithTimeout(context.WithoutCancel(ctx), commentFixerTimeout)
	defer cancelFixer()
	return a.fixer.Fix(fixerCtx, req)
}

// bumpIteration persists the CommentIterations counter increment via
// the narrow store setter BumpCommentIteration. The setter performs
// an atomic increment whose lost-update protection is provided by the
// store implementation (single-statement JSON_SET combined with a
// process-local per-key mutex in DoltStore), so callers don't need to
// do read-modify-write. It rewrites only the comment_iterations JSON
// path while preserving every other PRState key (and
// merge_cleanup_state) by construction, eliminating the clobber risk
// the previous Get→mutate→Upsert path had against concurrent poller
// Upserts.
//
// The record argument is retained for the call signature's run-id
// lookup but its in-memory CommentIterations are no longer mutated
// here; callers that need the post-bump count must re-Get from the
// store.
func (a *PRCommentsAgent) bumpIteration(ctx context.Context, record RunRecord, key string) error {
	if err := a.store.BumpCommentIteration(ctx, record.RunID, key); err != nil {
		return fmt.Errorf("bump iteration: %w", err)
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
