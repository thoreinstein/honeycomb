package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// ErrRunNotFound is returned by RunStore.Get when no run matches.
// Callers should compare with errors.Is.
var ErrRunNotFound = errors.New("run not found")

// ErrVerdictNotFound is returned by RunStore.GateVerdict when no
// verdict has been recorded for the given (RunID, Stage, GateIndex).
var ErrVerdictNotFound = errors.New("verdict not found")

// CleanupState is the persisted progress marker for the
// MergeCleanupAgent's 5-phase post-merge cleanup. Each value
// represents the LAST phase that completed successfully, so a restart
// can resume from the next unfinished phase rather than repeating
// work. The phases run in this fixed order:
//
//  1. CleanupStateTicketClosed       — ticket closed via TicketCloser.
//  2. CleanupStateKnowledgePersisted — compound knowledge article
//     verified present in (or copied to) the knowledge newsgroup.
//  3. CleanupStateWorktreeReaped     — run worktree removed and its
//     branch deleted.
//  4. CleanupStateMainSynced         — host repository's main branch
//     fast-forwarded against origin (or short-circuited when no origin
//     is configured).
//  5. CleanupStateComplete           — terminal: every cleanup side
//     effect has landed and EventRunComplete has been emitted.
//
// The empty string is the zero value (CleanupStatePending) and means
// "cleanup has not started" — it is also what existing rows hold
// before the 0005 migration backfills the column. CleanupStateComplete
// is the terminal marker; once a run reaches it the agent ignores any
// further EventPRMerged emissions for that run so a poller re-emit
// does not redo the work.
type CleanupState string

const (
	// CleanupStatePending is the zero value: no cleanup step has
	// completed yet for this run.
	CleanupStatePending CleanupState = ""
	// CleanupStateTicketClosed marks Phase 1 done — the ticket has
	// been closed via the configured TicketCloser. The agent moves on
	// to knowledge persistence on the next observation.
	CleanupStateTicketClosed CleanupState = "ticket_closed"
	// CleanupStateKnowledgePersisted marks Phase 2 done — the compound
	// stage's knowledge article has been verified present in (or
	// copied to) honeycomb.<repo>.knowledge.
	CleanupStateKnowledgePersisted CleanupState = "knowledge_persisted"
	// CleanupStateWorktreeReaped marks Phase 3 done — the run's
	// worktree has been removed and its branch deleted. The agent
	// next refreshes the host repository's main branch (Phase 4).
	CleanupStateWorktreeReaped CleanupState = "worktree_reaped"
	// CleanupStateMainSynced marks Phase 4 done — the host repository's
	// main branch has been fast-forwarded against origin (or the sync
	// short-circuited when no origin is configured). The agent then
	// flips to CleanupStateComplete and emits EventRunComplete.
	CleanupStateMainSynced CleanupState = "main_synced"
	// CleanupStateComplete marks Phase 5 done — every cleanup side
	// effect has landed and EventRunComplete has been emitted.
	// Terminal: the agent ignores the run from then on.
	CleanupStateComplete CleanupState = "complete"
)

// PRState is the persisted snapshot of the last-observed GitHub PR
// state for a run. The GitHub Poller writes it after every successful
// poll and reads it back to decide which events to emit on the next
// tick — a merged PR stays merged, but a new comment ID not in
// SeenCommentIDs is a new PR_COMMENTED event to emit once.
//
// Empty (zero-valued) PRState means "no PR observed yet"; the first
// observed PR becomes the baseline and no transition events are
// emitted on that initial observation. This is the idempotency anchor
// for cold-starts — a broker that restarts mid-run picks up from the
// last persisted snapshot rather than re-announcing every historical
// comment.
//
// PRNumber is zero until a PR is discovered for the run's branch.
// SeenCommentIDs / SeenReviewIDs are the set of IDs the poller has
// already emitted events for; a sorted slice (not a map) so the JSON
// encoding is stable and diffable by operators. IDs are GraphQL
// node-ID strings (see PRComment doc comment); PRState carries a
// flexible UnmarshalJSON to read legacy rows that persisted them as
// JSON numbers.
//
// CompletedCheckNames mirrors the poller's status-check dedup set —
// names of checks already reported with a terminal Conclusion. A
// re-run that flips a check back to in-flight drops out of the set,
// so a fresh terminal conclusion fires the event again.
//
// CommentIterations counts how many automated responses the PR
// Comments Agent has already issued for a given thread-root ID. The
// thread root is picked by threadRootFor(e):
//   - inline review-comment reply → the top-level comment ID
//     (PRCommentInReplyTo) of the thread the reply lives in;
//   - top-level inline or issue-style comment → the comment's own ID;
//   - formal review (EventPRReviewed) → the review ID (PRReviewID).
//
// Used as the loop guard: once a thread hits the configured ceiling,
// further comments on that same thread are ignored so a bot replying
// to our fixes can't run the agent in circles. Keys are thread-root
// IDs (comment IDs or review IDs) used verbatim — JSON renders map
// keys as strings anyway, and the zero-count-absent invariant holds.
//
// LegacyIDFormat is a transient, in-memory flag set by UnmarshalJSON
// when the persisted JSON carried at least one legacy-shape ID in
// seen_comment_ids or seen_review_ids. "Legacy-shape" covers BOTH
// pre-hc-4ni.17 numeric IDs (`[101, 102]`) AND stringified-numeric
// IDs (`["101","102"]`) written by an intermediate shim version
// that converted the legacy ints to strings without raising the
// baseline-reset signal. Either way the values are stale REST IDs
// that can never match a future GraphQL node ID (`IC_kwDO_...`),
// so dedup against them is poisoned until the next poll resets
// the baseline.
//
// It is NOT persisted (json:"-") — it only signals to the
// Translator that the dedup namespace is mid-migration and the
// next poll must reset its baseline against the new GraphQL
// node-ID snapshot. After the first post-upgrade poll the row is
// rewritten as a clean GraphQL-id string array and the flag stays
// false forever afterwards. Without this signal, a row holding
// `[101, 102]` or `["101","102"]` would never match a snapshot
// carrying `"IC_kwDO_..."` and the broker would re-emit every
// historical comment / review event on the next poll.
type PRState struct {
	PRNumber            int            `json:"pr_number,omitempty"`
	LastState           string         `json:"last_state,omitempty"`
	LastObservedUpdAt   time.Time      `json:"last_observed_updated_at,omitzero"`
	SeenCommentIDs      []string       `json:"seen_comment_ids,omitempty"`
	SeenReviewIDs       []string       `json:"seen_review_ids,omitempty"`
	CompletedCheckNames []string       `json:"completed_check_names,omitempty"`
	CommentIterations   map[string]int `json:"comment_iterations,omitempty"`
	// CheckFixIterations counts how many automated remediation attempts
	// the PRCheckFixAgent has made for a given check name. Used as the
	// agent's per-check loop guard: once a check name reaches the
	// configured ceiling (default 3), further terminal-failure events
	// for the same name are ignored so a perpetually-broken CI step
	// can't drive the agent through unbounded retry cycles. Keys are
	// the gh `statusCheckRollup.name` strings used verbatim — JSON
	// renders map keys as strings anyway, and the zero-count-absent
	// invariant matches CommentIterations.
	CheckFixIterations map[string]int `json:"check_fix_iterations,omitempty"`
	// LegacyIDFormat is set by UnmarshalJSON when a legacy numeric ID
	// was decoded; never serialized. See struct doc comment.
	LegacyIDFormat bool `json:"-"`
}

// IsZero reports whether this PRState has never been populated (i.e.,
// no PR has been observed for the run yet). Centralising the check
// here avoids each caller having to reason about which field is the
// discriminator — currently it's PRNumber, but that could change.
func (p PRState) IsZero() bool {
	return p.PRNumber == 0 && p.LastState == "" && p.LastObservedUpdAt.IsZero() &&
		len(p.SeenCommentIDs) == 0 && len(p.SeenReviewIDs) == 0 &&
		len(p.CompletedCheckNames) == 0 && len(p.CommentIterations) == 0 &&
		len(p.CheckFixIterations) == 0
}

// UnmarshalJSON decodes a pr_state JSON blob, accepting both the
// current string-encoded SeenCommentIDs / SeenReviewIDs arrays and
// the legacy numeric encoding used before hc-4ni.17 flipped activity
// IDs from int64 to GraphQL node-IDs. Existing Dolt rows hold
// `[1234, 5678]`; the new encoding is `["IC_kwDO...", "PRR_kwDO..."]`.
//
// Without this shim, every legacy row would fail to decode after
// upgrade. But just stringifying the legacy values is not enough on
// its own: the post-flip translator dedups against GraphQL node-ID
// strings like "IC_kwDO_..." and a stringified "1234" can never match
// a future snapshot ID, so the broker would still re-emit every
// historical comment / review event on the next poll. To avoid that,
// the decoder raises LegacyIDFormat whenever any item is shape-legacy
// — either decoded from a JSON number, OR decoded from a JSON string
// whose contents are purely decimal digits (the residue of an
// intermediate shim version that stringified legacy ints without
// flagging them). The Translator treats that as a baseline-reset
// trigger so the first post-upgrade poll captures the snapshot's
// node-IDs as the new dedup baseline rather than re-firing history.
// After that single poll, the row is rewritten in pure GraphQL-id
// form and the flag stays false forever afterwards.
//
// The decode follows the standard "alias-with-flexible-arrays"
// pattern: define an alias type that suppresses the receiver method
// (otherwise we'd recurse), decode the static fields via the alias,
// and decode the two flexible arrays into []json.RawMessage so each
// item can be probed for its underlying type. Anything that isn't a
// JSON number or string is rejected with a clear error rather than
// silently dropped — corruption should surface, not propagate.
func (p *PRState) UnmarshalJSON(data []byte) error {
	type alias struct {
		PRNumber            int               `json:"pr_number,omitempty"`
		LastState           string            `json:"last_state,omitempty"`
		LastObservedUpdAt   time.Time         `json:"last_observed_updated_at,omitzero"`
		SeenCommentIDs      []json.RawMessage `json:"seen_comment_ids,omitempty"`
		SeenReviewIDs       []json.RawMessage `json:"seen_review_ids,omitempty"`
		CompletedCheckNames []string          `json:"completed_check_names,omitempty"`
		CommentIterations   map[string]int    `json:"comment_iterations,omitempty"`
		CheckFixIterations  map[string]int    `json:"check_fix_iterations,omitempty"`
	}
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	commentIDs, commentLegacy, err := decodeFlexibleIDArray(a.SeenCommentIDs, "seen_comment_ids")
	if err != nil {
		return err
	}
	reviewIDs, reviewLegacy, err := decodeFlexibleIDArray(a.SeenReviewIDs, "seen_review_ids")
	if err != nil {
		return err
	}
	*p = PRState{
		PRNumber:            a.PRNumber,
		LastState:           a.LastState,
		LastObservedUpdAt:   a.LastObservedUpdAt,
		SeenCommentIDs:      commentIDs,
		SeenReviewIDs:       reviewIDs,
		CompletedCheckNames: a.CompletedCheckNames,
		CommentIterations:   a.CommentIterations,
		CheckFixIterations:  a.CheckFixIterations,
		LegacyIDFormat:      commentLegacy || reviewLegacy,
	}
	return nil
}

// decodeFlexibleIDArray converts a JSON array whose items may be
// either numeric (legacy) or string (current) into a []string in
// declaration order. The bool return is true iff at least one item
// was numeric, signalling to the caller that the persisted row was
// written by the pre-hc-4ni.17 int64-keyed translator and the dedup
// namespace needs a baseline reset on the next poll. `field` is
// included in error messages so a malformed row points the operator
// straight at the offending key.
//
// Returns nil (not an empty slice) for an absent / empty array so
// the resulting PRState round-trips through omitempty without
// growing an empty-array literal in the JSON output.
func decodeFlexibleIDArray(raw []json.RawMessage, field string) ([]string, bool, error) {
	if len(raw) == 0 {
		return nil, false, nil
	}
	sawNumeric := false
	out := make([]string, 0, len(raw))
	for i, item := range raw {
		s, wasNumeric, err := decodeFlexibleID(item)
		if err != nil {
			return nil, false, fmt.Errorf("%s[%d]: %w", field, i, err)
		}
		if wasNumeric {
			sawNumeric = true
		}
		out = append(out, s)
	}
	return out, sawNumeric, nil
}

// decodeFlexibleID accepts a single JSON value that is either a
// number or a string and returns the canonical string form along
// with a bool indicating whether the input was a legacy-shape ID.
// "Legacy" covers two on-disk shapes:
//
//  1. Pre-hc-4ni.17 rows that persisted IDs as JSON numbers
//     (e.g. `[101, 102]`). Numbers are formatted via FormatInt to
//     keep parity with the int64-keyed translator's historical
//     output.
//  2. Rows written by an intermediate shim version that stringified
//     the same legacy numeric IDs without raising the baseline-reset
//     signal (e.g. `["101","102"]`). On the wire these look modern,
//     but the values are stale REST IDs that can never match a
//     GraphQL node ID like `IC_kwDORxlSE8...` on a future snapshot.
//     Without flagging them, dedup stays poisoned and every
//     historical comment / review re-fires forever.
//
// GitHub's GraphQL node IDs always carry an alphabetic type prefix
// (`IC_`, `PRR_`, `PRRC_`, …) followed by an underscore, so a
// purely-decimal string is unambiguously the stringified-legacy
// case — see isLegacyNumericString. Either path returns true so
// the array decoder can roll the flag up to LegacyIDFormat and the
// Translator resets its baseline on the next poll.
//
// Any other JSON type (null, bool, object, array) is an error —
// silently coercing them would mask data corruption.
func decodeFlexibleID(raw json.RawMessage) (string, bool, error) {
	if len(raw) == 0 {
		return "", false, errors.New("empty value")
	}
	// Strings are the common path on a freshly-written row, but a
	// purely-decimal string is the intermediate-shim shape — flag it.
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return "", false, fmt.Errorf("decode string id: %w", err)
		}
		return s, isLegacyNumericString(s), nil
	}
	// Numbers are the legacy path. Use json.Number to accept both
	// integer and float-like inputs without falling into floating-
	// point precision drift on >= 2^53 IDs (REST IDs reach into the
	// billions; not 2^53 yet but close enough that float64 round-
	// trips would be lossy).
	var n json.Number
	if err := json.Unmarshal(raw, &n); err != nil {
		return "", false, fmt.Errorf("decode numeric id: %w", err)
	}
	// Prefer Int64 → FormatInt to drop any trailing ".0" that a
	// JSON float-encoder might have introduced.
	if i, err := n.Int64(); err == nil {
		return strconv.FormatInt(i, 10), true, nil
	}
	// Fall back to the raw textual form. This catches IDs outside
	// int64 range (theoretical — GitHub doesn't issue them) without
	// dropping data.
	return n.String(), true, nil
}

// isLegacyNumericString reports whether s is a non-empty,
// purely-decimal string — the on-disk shape an intermediate shim
// version of hc-4ni.17 left behind when it stringified legacy REST
// IDs without raising LegacyIDFormat. GraphQL node IDs from the
// GitHub API always carry an alphabetic type prefix (`IC_`, `PRR_`,
// `PRRC_`, …) followed by an underscore and a base64-shaped
// payload, so a string composed entirely of `[0-9]` cannot be a
// node ID and is always a legacy artifact whose dedup namespace
// needs a baseline reset on the next poll.
//
// Empty strings return false: an empty ID is malformed input that
// the array-decoder rejects elsewhere, and treating it as "legacy"
// would needlessly trigger baseline resets on otherwise-clean data.
func isLegacyNumericString(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// RunRecord is a snapshot of a pipeline run's current state.
type RunRecord struct {
	RunID    string
	TicketID string
	State    task.State
	Stage    protocol.Stage
	// GateIndex records which gate in the stage's serial sequence is
	// currently executing (0 = first gate, or no gate yet dispatched).
	// Persisted so a broker restart can resume a multi-gate stage at the
	// right position rather than restarting from gate 0.
	GateIndex  int
	RetryCount int
	// CurrentStageResultID holds the pre-generated NNTP Message-ID slot the
	// active stage agent will post its result to. Empty when no stage is
	// in flight (terminal or pre-dispatch). Persisted so reviewers and
	// resumed brokers can locate the stage output without re-running.
	CurrentStageResultID string
	// CurrentGateResultID holds the pre-generated NNTP Message-ID slot the
	// active gate review will post its verdict to. Populated only while
	// the task is in StateGated (i.e., a gate review is actively in
	// flight); cleared by the broker's approve/reject paths so snapshots
	// taken after a gate resolves do not advertise a stale gate slot as
	// "current". Persisted alongside CurrentStageResultID for the same
	// resumability reason.
	CurrentGateResultID string
	// PRState is the last observed PR snapshot for this run; see PRState
	// doc-comment. Zero-valued until the poller records a PR for the
	// run's branch. Persisted as JSON in the pipeline_runs.pr_state
	// column.
	PRState PRState
	// MergeCleanupState tracks the MergeCleanupAgent's progress for
	// this run. Empty (CleanupStatePending) until the first EventPRMerged
	// is observed and the agent begins Phase 1. Persisted in the
	// pipeline_runs.merge_cleanup_state column so a broker restart can
	// resume cleanup from the next unfinished phase.
	MergeCleanupState CleanupState
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

// RunFilter narrows a List query. Zero-valued fields are ignored, so the
// empty filter returns every run. Multiple fields are combined with AND.
type RunFilter struct {
	// TicketID restricts results to runs for a single ticket.
	TicketID string
	// States restricts results to runs whose State matches one of the
	// listed values. Empty means any state.
	States []task.State
	// Stage restricts results to runs currently parked on a specific stage.
	Stage protocol.Stage
	// SinceUpdated, when non-zero, restricts results to runs whose
	// updated_at is at or after the given timestamp.
	SinceUpdated time.Time
	// Limit caps the number of returned rows. Zero means no cap.
	Limit int
}

// StageRecord captures the timing and outcome of a single stage execution
// (one entry per dispatch). Multiple entries can exist for the same
// (RunID, Stage) pair when retries or re-routes cause re-dispatch.
type StageRecord struct {
	RunID     string
	Stage     protocol.Stage
	GateIndex int
	// ResultMessageID is the pre-generated NNTP slot the stage posted to.
	// May be empty for stages that did not post (pre-NNTP error path).
	ResultMessageID string
	// ExitCode is the process exit status. -1 indicates the stage did not
	// run to completion (e.g., still in-flight, or never started).
	ExitCode  int
	StartedAt time.Time
	// EndedAt is zero for stages still in flight; set on process exit.
	EndedAt time.Time
}

// Verdict is the structured outcome of a gate review. It mirrors the
// VERDICT: PASS|FAIL line in the gate's NNTP article body, augmented
// with optional rationale text.
type Verdict struct {
	RunID           string
	Stage           protocol.Stage
	GateIndex       int
	ResultMessageID string
	// Result is "PASS", "FAIL", or "" (no verdict found in the body).
	Result string
	// Rationale is free-form operator text explaining the decision.
	// May be empty when the gate ran automatically without commentary.
	Rationale  string
	RecordedAt time.Time
}

// RunStore persists pipeline run state. Implementations must be safe
// for concurrent use from the broker event loop.
type RunStore interface {
	// Upsert creates or updates a run record.
	Upsert(ctx context.Context, record RunRecord) error

	// Active returns all runs not in a terminal state (completed/failed/cancelled).
	Active(ctx context.Context) ([]RunRecord, error)

	// Get returns the run record for a given run ID. Returns an error
	// matching ErrRunNotFound (via errors.Is) when the run does not exist.
	Get(ctx context.Context, runID string) (RunRecord, error)

	// List returns runs matching the filter, ordered by updated_at DESC.
	// An empty filter returns every run.
	List(ctx context.Context, filter RunFilter) ([]RunRecord, error)

	// RecordStage appends a stage execution record. Multiple records can
	// exist for the same (RunID, Stage) pair across retries; ordering is
	// preserved by StartedAt.
	RecordStage(ctx context.Context, record StageRecord) error

	// StageHistory returns every recorded stage execution for a run,
	// ordered by StartedAt descending (most recent first).
	StageHistory(ctx context.Context, runID string) ([]StageRecord, error)

	// RecordVerdict appends a gate verdict. Re-dispatched gates produce
	// multiple verdicts for the same (RunID, Stage, GateIndex) tuple.
	RecordVerdict(ctx context.Context, verdict Verdict) error

	// GateVerdict returns the most recently recorded verdict for the
	// given (RunID, Stage, GateIndex). Returns an error matching
	// ErrVerdictNotFound (via errors.Is) when no verdict exists.
	GateVerdict(ctx context.Context, runID string, stage protocol.Stage, gateIndex int) (Verdict, error)

	// RunVerdicts returns every recorded verdict for a run, ordered by
	// RecordedAt ascending (oldest first). Re-dispatched gates surface
	// multiple rows for the same (Stage, GateIndex) tuple so callers
	// can bind each verdict to the dispatch that produced it; use
	// GateVerdict when only the latest per-tuple state is needed.
	//
	// An empty result is not an error — runs that never resolved a
	// gate simply return nil. Errors are wrapped with context so
	// callers can distinguish "no verdicts" from a store failure.
	RunVerdicts(ctx context.Context, runID string) ([]Verdict, error)

	// SetMergeCleanupState updates just the merge_cleanup_state column
	// for a run. Kept as a narrow setter (rather than piggy-backing on
	// Upsert) because the MergeCleanupAgent runs concurrently with the
	// broker's stage/gate writes and the PR poller's snapshot writes —
	// a full Upsert round-trip would require reading every field back
	// first to avoid clobbering the other agents' in-flight work.
	// Implementations must be idempotent: writing the same state
	// twice is not an error, and writing to a missing run returns
	// an error matching ErrRunNotFound.
	SetMergeCleanupState(ctx context.Context, runID string, state CleanupState) error

	// SetPRState updates just the PRNumber and LastState fields within
	// the pr_state JSON blob for a run. Kept as a narrow setter for the
	// same reason as SetMergeCleanupState: the PRAutoOpener's one-shot
	// write at PR-creation time races both the MergeCleanupAgent's
	// progress advances and the PRPoller's per-tick snapshot writes.
	// A full Get→Upsert round-trip would read back merge_cleanup_state
	// and then write it back verbatim, regressing any in-flight cleanup
	// progress the agent advanced between our read and our write.
	// Writing only the pr_state + updated_at columns means we never
	// even read merge_cleanup_state, so no staleness can leak into it.
	//
	// Other PRState fields owned by the poller (SeenCommentIDs,
	// SeenReviewIDs, CompletedCheckNames, CommentIterations,
	// LastObservedUpdAt) MUST be preserved across the write. An empty
	// `state` string means "leave LastState untouched" — this lets the
	// auto-opener's re-discovery branch pass through a zero value
	// without downgrading an already-recorded LastState. Writing to a
	// missing run returns an error matching ErrRunNotFound so callers
	// can distinguish a pruned run from a store failure.
	//
	// Implementations must NOT touch merge_cleanup_state, state, stage,
	// retry_count, or the gate/result-id columns on the way through —
	// those are owned by the event loop and broker's Upsert path.
	//
	// Concurrency contract: implementations must guarantee that a
	// concurrent Upsert from the PRPoller on the same row CANNOT cause
	// any poller-owned PRState field to be reverted to a stale value
	// this setter had read. A plain SELECT-then-UPDATE inside a
	// transaction is NOT sufficient — MySQL REPEATABLE READ will let a
	// competing writer commit between the SELECT and the UPDATE, and
	// the setter's subsequent write will land with the stale poller
	// fields from its own read. Acceptable implementations include:
	// (a) a single-statement atomic UPDATE that mutates only the two
	// target JSON keys server-side (the production DoltStore path),
	// (b) SELECT ... FOR UPDATE + narrow UPDATE inside one transaction,
	// or (c) an optimistic CAS with a version column. The
	// DoltStore.SetPRState doc comment describes the authoritative
	// mechanism and the race the production implementation closes.
	SetPRState(ctx context.Context, runID string, number int, state string) error

	// AppendSeenCommentIDs appends the given comment IDs to
	// PRState.SeenCommentIDs in a single atomic write. Used by the
	// PRCommentsAgent's batch flush to mark every EventPRCommented
	// activity in a successfully-applied APPLY batch as seen — the
	// per-comment markEventSeen path is too granular for a 10-entry
	// batch and risks losing IDs if the broker is killed between
	// individual upserts.
	//
	// IMPORTANT: this method updates the COMMENT namespace only.
	// Formal-review activity IDs (EventPRReviewed) MUST be persisted
	// via AppendSeenReviewIDs so the translator's per-namespace
	// dedup loop on the next poll matches the right slice. Mixing
	// the two namespaces leaves review activity unmarked and would
	// re-fire on the next baseline reset. The PRCommentsAgent splits
	// its batch entries by event type before calling these methods.
	//
	// The write is idempotent: IDs already present in the persisted
	// slice are dropped before the union is written back. The
	// resulting slice is sorted to match the on-disk shape every
	// other PRState writer produces, so operator diffs over the
	// pipeline_runs.pr_state column stay readable. An empty / nil
	// commentIDs slice is a successful no-op.
	//
	// Implementations must NOT touch any other PRState field
	// (SeenReviewIDs, CompletedCheckNames, CommentIterations, etc.)
	// or any other column on the pipeline_runs row. The same
	// concurrency contract that applies to SetPRState applies here:
	// a concurrent poller Upsert on the same row MUST NOT cause any
	// poller-owned PRState field to be reverted. The DoltStore
	// implementation uses a serialisation-retry loop around a
	// single-row read-then-update so a serialisation conflict with
	// the poller is recovered automatically.
	//
	// Writing to a missing run returns an error matching
	// ErrRunNotFound (via errors.Is) so callers can distinguish a
	// pruned run from a transient store failure.
	AppendSeenCommentIDs(ctx context.Context, runID string, commentIDs []string) error

	// AppendSeenReviewIDs is the EventPRReviewed counterpart to
	// AppendSeenCommentIDs: it appends the given review activity IDs
	// to PRState.SeenReviewIDs in a single atomic write, with the
	// same idempotency, sort, concurrency, and ErrRunNotFound
	// contract documented on AppendSeenCommentIDs. Implementations
	// must NOT touch any other PRState field or any other column on
	// the pipeline_runs row.
	//
	// Routing rationale: SeenReviewIDs is the dedup namespace the
	// poller / translator probes for EventPRReviewed events. Without
	// a separate review-namespace setter, batch-flushed APPLY
	// verdicts originating from a formal review would land in
	// SeenCommentIDs and never satisfy the translator's
	// SeenReviewIDs check, re-firing the same review on every
	// poll / baseline reset.
	//
	// An empty / nil reviewIDs slice is a successful no-op.
	AppendSeenReviewIDs(ctx context.Context, runID string, reviewIDs []string) error

	// BumpCommentIteration atomically increments
	// PRState.CommentIterations[threadRoot] by one for the given run.
	// Used by the PRCommentsAgent's loop guard to record that the agent
	// has issued one more automated response on a thread; the agent
	// reads the resulting count to decide whether further comments on
	// the same thread should be ignored. Initialises the map lazily
	// when the first key is bumped.
	//
	// Concurrency contract:
	//   - Concurrent calls on the same (runID, threadRoot) MUST NOT
	//     lose increments — N successful calls produce a final count
	//     of N. Implementations are responsible for serialising
	//     concurrent same-key bumps; the DoltStore does so with a
	//     process-local mutex keyed on (runID, JSON path) because
	//     Dolt's MVCC does not detect read-modify-write conflicts on
	//     the same JSON path at commit time. See
	//     TestDoltStore_BumpCommentIteration_AtomicUnderConcurrency
	//     for the regression pin.
	//   - A concurrent poller Upsert on the same row MUST NOT cause
	//     any poller-owned PRState field (SeenCommentIDs,
	//     SeenReviewIDs, CompletedCheckNames, LastObservedUpdAt,
	//     PRNumber, LastState, CheckFixIterations) or any sibling
	//     column (merge_cleanup_state) to be reverted. Implementations
	//     must NOT touch any other PRState field or column.
	//
	// Writing to a missing run returns an error matching ErrRunNotFound
	// (via errors.Is) so callers can distinguish a pruned run from a
	// transient store failure. An empty threadRoot is accepted by the
	// store (caller validation is the agent's responsibility) so the
	// in-memory and Dolt-backed implementations share identical
	// observable semantics.
	BumpCommentIteration(ctx context.Context, runID, threadRoot string) error

	// BumpCheckIteration atomically increments
	// PRState.CheckFixIterations[checkName] by one for the given run.
	// Used by the PRCheckFixAgent's loop guard to record that the
	// agent has made one more remediation attempt for a CI check; the
	// agent reads the resulting count to decide whether further
	// terminal-failure events for the same check name should be
	// ignored. Initialises the map lazily when the first key is bumped.
	//
	// Concurrency, narrowness, and ErrRunNotFound contracts mirror
	// BumpCommentIteration. The two share an implementation strategy
	// in the DoltStore but live as separate methods on the interface
	// so the test fakes can intercept each path independently and so
	// the call sites self-document which loop-guard namespace is
	// being mutated.
	BumpCheckIteration(ctx context.Context, runID, checkName string) error

	// RunsNeedingCleanup returns every run whose MergeCleanupState is
	// not CleanupStateComplete. The MergeCleanupAgent's retry loop uses
	// this to rediscover runs stuck in a partial cleanup phase after a
	// transient external failure (bd/gh offline, NNTP hiccup, locked
	// worktree) without relying on a fresh EventPRMerged — the
	// translator only emits that event on the one-time OPEN -> MERGED
	// arc, so once a run has observed MERGED, no further event source
	// exists to re-drive cleanup.
	//
	// The returned set is intentionally broad: callers filter further
	// in Go (typically on PRState.LastState == "merged") because the
	// number of in-flight cleanups is tiny compared to the total run
	// history, and the tighter filter is cheap to apply client-side.
	// Ordering is implementation-defined; callers that need a stable
	// iteration order must sort after fetch.
	RunsNeedingCleanup(ctx context.Context) ([]RunRecord, error)

	// RunsWithOpenPR returns every run that has reached the
	// pull-request phase and whose PR is not yet merged — i.e. the
	// PRState carries a non-zero PRNumber AND a LastState of "open" or
	// "closed". A merged PR is excluded because the MergeCleanupAgent
	// (not the broker) owns the post-merge lifecycle, and re-adopting a
	// merged run as if its pipeline were still in flight would wedge it
	// in PendingMerge waiting for a transition that already fired.
	//
	// Used by the daemon's boot-time adoption pass: a fresh `hc up` walks
	// this set and re-creates the in-memory task cohort for every run
	// that was active when the previous daemon (or a foreground
	// invocation) exited, so PR comments / reviews / status checks
	// continue to drive the run forward instead of being silently
	// ignored. Implementations should bound the result to non-terminal
	// pipeline states and to runs that have actually opened a PR — runs
	// that failed before reaching the PR stage are NOT re-adopted; the
	// operator must re-trigger them explicitly.
	//
	// Ordering is implementation-defined; callers that need a stable
	// iteration order must sort after fetch. An empty result is not an
	// error — a daemon starting against a quiescent repo simply has
	// nothing to adopt.
	RunsWithOpenPR(ctx context.Context) ([]RunRecord, error)
}

// NoopRunStore discards all writes and returns empty results.
// Used in tests and when no Dolt connection is available.
type NoopRunStore struct{}

func (n *NoopRunStore) Upsert(context.Context, RunRecord) error     { return nil }
func (n *NoopRunStore) Active(context.Context) ([]RunRecord, error) { return nil, nil }
func (n *NoopRunStore) Get(context.Context, string) (RunRecord, error) {
	return RunRecord{}, ErrRunNotFound
}
func (n *NoopRunStore) List(context.Context, RunFilter) ([]RunRecord, error) { return nil, nil }
func (n *NoopRunStore) RecordStage(context.Context, StageRecord) error       { return nil }
func (n *NoopRunStore) StageHistory(context.Context, string) ([]StageRecord, error) {
	return nil, nil
}
func (n *NoopRunStore) RecordVerdict(context.Context, Verdict) error { return nil }
func (n *NoopRunStore) GateVerdict(context.Context, string, protocol.Stage, int) (Verdict, error) {
	return Verdict{}, ErrVerdictNotFound
}
func (n *NoopRunStore) RunVerdicts(context.Context, string) ([]Verdict, error) {
	return nil, nil
}
func (n *NoopRunStore) SetMergeCleanupState(context.Context, string, CleanupState) error {
	return nil
}
func (n *NoopRunStore) SetPRState(context.Context, string, int, string) error {
	return nil
}
func (n *NoopRunStore) AppendSeenCommentIDs(context.Context, string, []string) error {
	return nil
}
func (n *NoopRunStore) AppendSeenReviewIDs(context.Context, string, []string) error {
	return nil
}
func (n *NoopRunStore) BumpCommentIteration(context.Context, string, string) error {
	return nil
}
func (n *NoopRunStore) BumpCheckIteration(context.Context, string, string) error {
	return nil
}
func (n *NoopRunStore) RunsNeedingCleanup(context.Context) ([]RunRecord, error) {
	return nil, nil
}
func (n *NoopRunStore) RunsWithOpenPR(context.Context) ([]RunRecord, error) {
	return nil, nil
}
