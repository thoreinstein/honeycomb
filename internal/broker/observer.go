package broker

import (
	"time"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// BrokerEventType identifies the kind of state transition.
type BrokerEventType string

const (
	EventStageStarted   BrokerEventType = "stage_started"
	EventStageCompleted BrokerEventType = "stage_completed"
	EventStageFailed    BrokerEventType = "stage_failed"
	EventGateStarted    BrokerEventType = "gate_started"
	EventGateApproved   BrokerEventType = "gate_approved"
	EventGateRejected   BrokerEventType = "gate_rejected"
	EventTaskCompleted  BrokerEventType = "task_completed"
	EventTaskFailed     BrokerEventType = "task_failed"
	EventTaskCancelled  BrokerEventType = "task_cancelled"
	EventRouting        BrokerEventType = "routing"
	EventRouteDecided   BrokerEventType = "route_decided"

	// EventPRPushed fires when PRAutoOpener has successfully pushed a
	// run's branch to the remote, BEFORE it issues `gh pr create`. It
	// gives operators visibility into the gap between "implementation
	// complete" and "PR opened" on slow networks or when the gh call
	// stalls — without it, the only signal is silence followed by
	// either EventPROpened or EventPRCreationFailed many seconds later.
	// Branch is populated; PRNumber/PRURL are zero-valued because no PR
	// exists yet at this point in the sequence.
	EventPRPushed BrokerEventType = "pr_pushed"
	// EventPROpened fires on the first observation of a PR for a run.
	// Subsequent observations of the same PR do not re-emit.
	EventPROpened BrokerEventType = "pr_opened"
	// EventPRMerged fires on the OPEN -> MERGED transition. The broker
	// uses this as the trigger for downstream cleanup (worktree reap,
	// run completion); see hc-4ni.5.
	EventPRMerged BrokerEventType = "pr_merged"
	// EventPRClosed fires on the OPEN -> CLOSED (un-merged) transition.
	EventPRClosed BrokerEventType = "pr_closed"
	// EventPRReopened fires on the CLOSED -> OPEN transition. GitHub
	// has no merged -> open arc so we don't model one.
	EventPRReopened BrokerEventType = "pr_reopened"
	// EventPRCommented fires once per new PR issue-comment ID.
	EventPRCommented BrokerEventType = "pr_commented"
	// EventPRReviewed fires once per new PR review ID.
	EventPRReviewed BrokerEventType = "pr_reviewed"
	// EventPRStatusCheck fires once per check-name transition to a
	// terminal Conclusion (gh `statusCheckRollup`). A re-run resets
	// the dedup so a fresh terminal conclusion fires the event again.
	EventPRStatusCheck BrokerEventType = "pr_status_check"
	// EventPRCreationFailed fires when PRAutoOpener attempted to open
	// a PR after a successful compound stage but the push or gh call
	// failed (e.g. missing auth, offline, gh not on PATH). Observers
	// surface it as a toast/log so the operator can open the PR
	// manually; the run is NOT marked failed since the code shipped
	// successfully.
	EventPRCreationFailed BrokerEventType = "pr_creation_failed"
	// EventRunComplete fires once the MergeCleanupAgent has finished
	// all post-merge cleanup steps (ticket closed, knowledge persisted,
	// worktree reaped, main synced) for a run. Downstream observers use
	// this as the terminal "lifecycle done" signal — distinct from
	// EventTaskCompleted which fires when the pipeline's final stage
	// exits cleanly. Emitted exactly once per run per agent lifetime:
	// the agent persists MergeCleanupState with terminal value
	// CleanupStateComplete in the run store so a broker restart that
	// re-observes the same EventPRMerged does not double-emit.
	EventRunComplete BrokerEventType = "run_complete"
	// EventTicketClosed fires after the MergeCleanupAgent's Phase 1
	// (ticket closure) completes successfully — i.e. the configured
	// TicketCloser returned without error and the agent has persisted
	// CleanupStateTicketClosed. The accompanying NNTP article in
	// honeycomb.<repo>.pipeline.cleanup carries the durable record.
	EventTicketClosed BrokerEventType = "ticket_closed"
	// EventKnowledgePersisted fires after Phase 2 (knowledge persist)
	// completes, whether the agent verified the compound article was
	// already in the knowledge newsgroup or reposted it via the
	// configured poster.
	EventKnowledgePersisted BrokerEventType = "knowledge_persisted"
	// EventWorktreeReaped fires after Phase 3 (worktree reap) completes.
	// The run's worktree directory has been removed and its branch
	// deleted (or both were already gone, which the agent treats as
	// success).
	EventWorktreeReaped BrokerEventType = "worktree_reaped"
	// EventMainSynced fires after Phase 4 (host main fast-forward)
	// completes — either the host repository's main branch was
	// successfully fast-forwarded against origin or no origin remote
	// was configured (local-only development mode).
	EventMainSynced BrokerEventType = "main_synced"

	// EventTriageVerdict fires when PRCommentsAgent triager returns a verdict.
	EventTriageVerdict BrokerEventType = "triage_verdict"
	// EventDispatchSucceeded fires when PRCommentsAgent successfully dispatches an action.
	EventDispatchSucceeded BrokerEventType = "dispatch_succeeded"
	// EventDispatchFailed fires when PRCommentsAgent fails to dispatch an action.
	EventDispatchFailed BrokerEventType = "dispatch_failed"
	// EventTriageDropped fires when the PRCommentsAgent dispatches a
	// TriageDrop verdict — a successful no-op that records the comment
	// as seen without posting a reply, opening a ticket, or invoking
	// the fixer. Surfacing it as its own event (instead of folding it
	// into EventDispatchSucceeded with Action="drop") keeps the Events
	// Log readable: an operator scanning for "what did the agent do
	// about this comment?" can distinguish a deliberate drop from a
	// real reply or commit at a glance. ThreadRoot identifies the
	// dropped comment; Reason carries the truncated triage rationale
	// so the operator can audit the LLM's call.
	EventTriageDropped BrokerEventType = "triage_dropped"

	// EventPRPollerTick fires once per completed PR poller cycle,
	// after Poll(ctx) returns. The PRCommentsAgent uses it as the
	// flush boundary for its APPLY-batching buffer: every triage
	// verdict surfaced during the same poll tick is held until this
	// event arrives, then flushed as a single subagent invocation.
	// TaskID/RunID are intentionally empty — the tick is a global
	// signal, not a per-run one — and observers that key off TaskID
	// can ignore it without filtering. Emitted regardless of whether
	// the underlying Poll succeeded; a failed tick still bounds the
	// triage cohort so a transient gh outage does not stall
	// pending APPLY batches indefinitely.
	EventPRPollerTick BrokerEventType = "pr_poller_tick"

	// EventApplyBatchDispatched fires once per APPLY batch the
	// PRCommentsAgent flushes. RunID/TicketID/PRNumber identify the
	// batch's PR; ArtifactRef carries the resulting commit SHA (empty
	// when the subagent reported no changes). The batch's Count and
	// CommentIDs populate the corresponding event fields so a TUI can
	// render "applied N comments in <sha>" without re-deriving the
	// list from the dispatch trail.
	EventApplyBatchDispatched BrokerEventType = "apply_batch_dispatched"

	// EventTriagerFallback fires when an LLM-backed Triager (today,
	// GenkitTriager) errors out and the wrapper delegates to its
	// configured fallback Triager. Surfaces the upstream failure to
	// observers so an operator can distinguish a deliberate
	// "DeferTriager configured" deployment (no event) from an LLM
	// path that is silently broken (event per failed Triage call).
	// FallbackReason carries the human-readable explanation,
	// FallbackError the truncated underlying error string, and
	// FallbackType the concrete Go type of the delegate the wrapper
	// fell back to.
	EventTriagerFallback BrokerEventType = "triager_fallback"

	// EventRunResurrected fires when AdoptRunByID re-attaches a
	// terminal-failed run from the persistent RunStore back into the
	// broker's in-memory cohort. Surfaces the rehydration to observers
	// (TUI / Events Log) so an operator can see that a previously
	// closed-out run is once again under active management — the
	// alternative is silent reuse, where the next stage event would
	// appear out of nowhere with no operator-visible explanation.
	// Emitted exactly once per AdoptRunByID call; the caller (e.g.
	// RetryStage's resurrection branch) follows up with EventRouteDecided
	// once the task transitions back to Queued.
	EventRunResurrected BrokerEventType = "run_resurrected"
)

// BrokerEvent is a snapshot emitted on every meaningful state transition.
type BrokerEvent struct {
	Type   BrokerEventType
	TaskID string
	// RunID mirrors TaskID. Triage/dispatch events reference the run by
	// the canonical name used in plans, articles, and logs. Keeping both
	// fields lets observers that already key off TaskID stay unchanged
	// while triage/dispatch consumers can read RunID without aliasing.
	RunID     string
	TicketID  string
	State     task.State
	Stage     protocol.Stage
	FromStage protocol.Stage // set on routing events
	// GateIndex is the 0-based current gate index for the task within its
	// stage's serial gate sequence. It may also be set on non-gate events
	// like EventTaskCancelled when a task is cancelled mid gate-chain.
	GateIndex     int
	ExitCode      int
	RetryCount    int
	GateMode      string // "manual" or empty (default)
	GateResult    string // "approved", "rejected", "auto-approved"
	MessageID     string // NNTP message-ID of the stage result article
	GateMessageID string // NNTP message-ID of the gate review article
	// Branch is the local git branch associated with the run (e.g.
	// "honeycomb/run-abc123"). Populated on EventPRPushed and on every
	// PR lifecycle event the poller emits, so the TUI can render
	// human-readable lines like "branch pushed: honeycomb/run-abc123"
	// without re-deriving the branch from TaskID.
	Branch string
	// PR fields populate on EventPR* events. PRNumber and PRURL are set
	// on every PR event so observers can deep-link without another
	// lookup; PRCommentID / PRReviewID are populated only on the
	// corresponding activity events. The activity-ID fields are
	// GraphQL node-ID strings (e.g. "IC_kwDO...", "PRR_kwDO...") to
	// match gh's `--json` output; see hc-4ni.17 for the production
	// parse failure that motivated the int64 → string flip.
	PRNumber    int
	PRURL       string
	PRCommentID string
	PRReviewID  string
	// PRCommentPath, PRCommentLine, PRCommentInReplyTo populate on
	// EventPRCommented when the underlying comment is an inline review
	// comment anchored to a file diff. PRCommentPath is the file path;
	// PRCommentLine is the 1-indexed head-sha line number; and
	// PRCommentInReplyTo is the parent comment's node-ID (empty string
	// for a top-level, thread-starting comment). All three are
	// zero-valued for issue-style comments, so observers can filter on
	// "PRCommentPath != ''" to route inline comments to a file-aware
	// handler.
	//
	// PRCommentRESTID and PRCommentInReplyToRESTID carry the numeric
	// REST identifiers (`id` / `in_reply_to_id`) GitHub returns from
	// `GET /repos/{o}/{r}/pulls/{n}/comments`. They are populated only
	// for inline review comments — issue-style PR comments live in a
	// different REST namespace (`/issues/{n}/comments`) whose IDs are
	// not valid for the review-comment reply endpoint, and review IDs
	// (EventPRReviewed) are not valid `comment_id`s either. The
	// PRCommentsAgent uses PRCommentInReplyToRESTID (when non-zero,
	// the parent's id) or PRCommentRESTID (when this comment is the
	// thread root) as the integer `comment_id` in the documented
	// `POST /repos/.../pulls/{n}/comments/{comment_id}/replies` reply
	// endpoint. The string PRCommentID / PRCommentInReplyTo node IDs
	// remain the dedup / loop-guard keys; the int64s are write-side only.
	PRCommentPath            string
	PRCommentLine            int
	PRCommentInReplyTo       string
	PRCommentRESTID          int64
	PRCommentInReplyToRESTID int64
	// PRCommentAuthor / PRCommentBody carry the reviewer's GitHub
	// login and the comment text on EventPRCommented. The PR Comments
	// Agent's LLM-backed triager needs the body text to classify the
	// feedback — an empty body forces the triager to guess. The
	// translator fills these from gh's `comments[*].author.login` and
	// `comments[*].body` fields; they are empty on every non-comment
	// event so observers that only care about IDs can ignore them.
	//
	// INFO-level logs must NOT render the body verbatim (it can carry
	// reviewer-provided snippets an operator hasn't chosen to expose
	// in a structured log); DEBUG logs can include a preview. See the
	// sensitive-payload guidance in CLAUDE.md.
	PRCommentAuthor string
	PRCommentBody   string
	// PRReviewState carries the gh review state (APPROVED,
	// CHANGES_REQUESTED, COMMENTED, DISMISSED) on EventPRReviewed so
	// observers can gate routing on a review's verdict without
	// re-fetching the PR. Empty on every non-review event.
	PRReviewState string
	// PRReviewAuthor / PRReviewBody carry the reviewer's GitHub login
	// and the review summary body on EventPRReviewed. Same posture as
	// the comment equivalents — the triager needs the text to
	// classify, and the translator fills them from gh's
	// `reviews[*].author.login` and `reviews[*].body` fields. Empty
	// on every non-review event. Note that a review with state
	// COMMENTED frequently has an empty summary body (the signal is
	// the inline comments the reviewer attached), which is why the
	// triager falls back to a DEFER when both body and summary are
	// blank rather than hallucinating content.
	PRReviewAuthor string
	PRReviewBody   string
	// PRMergeCommitOID is populated on EventPRMerged with the SHA gh
	// reported in the PR's `mergeCommit` field. Empty on every other
	// event so observers can distinguish "no merge yet" from "merged
	// at this commit".
	PRMergeCommitOID string
	// PRCheckName, PRCheckConclusion, PRCheckDetailsURL populate on
	// EventPRStatusCheck. PRCheckName is the dedup key (gh's
	// `statusCheckRollup.name` or legacy `context`); Conclusion is
	// the terminal value gh reported (SUCCESS, FAILURE, …).
	PRCheckName       string
	PRCheckConclusion string
	PRCheckDetailsURL string
	// PRFailureReason populates on EventPRCreationFailed with a
	// short human-readable diagnostic (e.g. "push: auth failed",
	// "create: gh exit 1: already merged"). Kept separate from
	// PRURL so observers can treat PRURL as an actual URL on every
	// event without sniffing for "http" prefixes to disambiguate
	// failure reasons. Empty on every non-failure event.
	PRFailureReason string

	// Triage and Dispatch fields for PRCommentsAgent instrumentation.
	// Populated on EventTriageVerdict, EventDispatchSucceeded, and
	// EventDispatchFailed.
	TriageAction string // APPLY, REPLY, DEFER
	ThreadRoot   string // GraphQL node-ID of the comment/review thread root
	Reason       string // truncated reason for the triage verdict
	Action       string // dispatched action (apply, reply, defer)
	ArtifactRef  string // Commit SHA (APPLY) or Ticket ID (DEFER)
	Error        string // truncated error message on dispatch failure
	Recoverable  bool   // true if the dispatch failure is considered retryable

	// BatchCount and BatchCommentIDs populate on
	// EventApplyBatchDispatched and EventDispatchFailed. BatchCount
	// is the number of comments included in the dispatched batch;
	// BatchCommentIDs lists their activity IDs (PRCommentID /
	// PRReviewID) in the order they were buffered, not the
	// thread-root IDs. Both fields are zero/nil on every other event
	// so an observer can filter on BatchCount > 0 without consulting
	// the event type.
	BatchCount      int
	BatchCommentIDs []string

	// FallbackReason, FallbackError, FallbackType populate on
	// EventTriagerFallback when an LLM-backed Triager delegates to
	// its configured fallback. FallbackReason is a short
	// human-readable category (e.g. "llm error"); FallbackError is
	// the truncated underlying error string (capped at
	// triagerFallbackErrorMax characters with an ellipsis suffix to
	// keep the Events Log readable); FallbackType is the
	// fmt.Sprintf("%T", ...) of the concrete delegate the wrapper
	// fell back to. All three are empty on every non-fallback event.
	//
	// FallbackStdoutTail carries the trailing bytes of the LLM
	// process's raw stdout when FallbackReason is "parse error" or
	// "count mismatch" — the two failure modes where the underlying
	// error string alone ("triage cli batch parse: …") doesn't tell
	// the operator what the model actually emitted. Capped at
	// triagerFallbackStdoutTailMax runes with an ellipsis prefix so
	// log readers can tell the value is the trailing fragment of a
	// larger payload. Empty on every other failure mode and on every
	// non-fallback event.
	FallbackReason     string
	FallbackError      string
	FallbackType       string
	FallbackStdoutTail string

	// CleanupPhase carries the human-readable name of the phase that
	// just completed on the post-merge cleanup events
	// (EventTicketClosed, EventKnowledgePersisted, EventWorktreeReaped,
	// EventMainSynced). Distinct from the event Type (which is fixed
	// per phase) because a TUI / log observer that buckets all four
	// cleanup events under a single "cleanup" lane needs the phase
	// name to render. Empty on every non-cleanup event.
	//
	// CleanupDuration carries the wall-clock elapsed time the phase
	// took to complete, measured from the moment the agent entered the
	// phase block to the moment its state-write returned successfully.
	// Always non-negative; zero on every non-cleanup event.
	CleanupPhase    string
	CleanupDuration time.Duration

	// BaselineResetCohort marks an event the translator emitted while
	// `baselineReset == true` — the cold-start, PR-retarget, or
	// LegacyIDFormat path where the SeenCommentIDs / SeenReviewIDs sets
	// are empty (or about to be replaced) and every snapshot ID looks
	// "new". Without this flag, hc-4ni.17's gh-id parser fix would
	// silently re-emit every historical comment / review on the first
	// successful poll after a restart, flooding the agent with weeks of
	// already-handled feedback.
	//
	// The flag is purely a routing hint: it travels on the in-process
	// BrokerEvent envelope and is never persisted to NNTP, Dolt, or any
	// downstream observer's snapshot. The PRCommentsAgent's baseline-
	// cutoff gate combines it with the event's Timestamp (the comment's
	// CreatedAt / review's SubmittedAt) and the agent's process-start
	// time to drop events older than the configured
	// BaselineCutoffWindow while letting genuinely-new activity that
	// happened to land during the same poll through. See hc-4ni.20.
	BaselineResetCohort bool

	Timestamp time.Time
}

// Observer receives BrokerEvent notifications via a buffered channel.
// Events are delivered non-blocking — if the channel is full, the event
// is dropped rather than blocking the broker's event loop.
type Observer struct {
	ch chan BrokerEvent
}

// NewObserver creates an Observer with a channel buffered to bufSize events.
// Values below 1 are coerced to 1 to avoid negative-capacity panics and
// ensure non-blocking sends in emit() have at least one slot.
func NewObserver(bufSize int) *Observer {
	if bufSize < 1 {
		bufSize = 1
	}
	return &Observer{ch: make(chan BrokerEvent, bufSize)}
}

// Events returns the read-only channel of broker events.
func (o *Observer) Events() <-chan BrokerEvent {
	return o.ch
}
