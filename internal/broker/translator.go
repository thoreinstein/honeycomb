package broker

import (
	"slices"
	"time"

	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// Translator converts a PR snapshot + prior persisted state into a
// slice of BrokerEvents plus the new persisted state to write back.
// It is pure: no network calls, no channel sends, no mutation of its
// inputs. Keeping it stateless means the broker can test every
// transition with a single constructed pair (prior, snapshot) without
// standing up a poller or a runstore.
//
// The Translator replaces the per-poll diffAndEmit that used to live
// on github.Poller. Moving the diff out of the github package breaks
// the "poller knows about events" coupling — the github package now
// only deals in snapshots, and the broker owns the event vocabulary
// for the whole pipeline.
type Translator struct {
	// now is the timestamp source; defaults to time.Now. Tests inject
	// a fixed clock so Timestamp on emitted events is deterministic.
	now func() time.Time
}

// NewTranslator constructs a Translator with the system clock.
func NewTranslator() *Translator {
	return &Translator{now: time.Now}
}

// WithClock overrides the timestamp source. Returns t so the override
// can be chained after construction.
func (t *Translator) WithClock(now func() time.Time) *Translator {
	t.now = now
	return t
}

// Translate diffs snapshot against prior and returns:
//
//   - events: the BrokerEvents to emit, in observation order (lifecycle,
//     then new comments, then new reviews, then newly-terminal status
//     checks). An empty slice means "nothing changed".
//   - next:   the PRPersistedState to save after events are emitted.
//
// Callers must emit the events before persisting `next` so a crash
// between the two re-emits rather than silently dropping — the
// PRPollerSink enforces this order.
//
// Baseline reset: on cold-start (prior.IsZero), when the run's
// branch now tracks a different PR number than prior.PRNumber, or
// when the prior state was decoded from a legacy int64-keyed row
// (prior.LegacyIDFormat), every comment and review the snapshot
// surfaces is emitted with `BaselineResetCohort = true` and the
// activity's own creation time (PRComment.CreatedAt /
// PRReview.SubmittedAt) as the event Timestamp. The lifecycle
// surfaces as a single EventPROpened that also carries the cohort
// flag. Status-check events stay suppressed on baseline reset
// because they are emitted only on terminal-conclusion transitions
// — the cohort age signal does not generalise to a check-rollup
// without also reasoning about partial reruns, and the comment-
// agent is the only consumer that needs the routing hint today.
// Every snapshot ID is still captured as the dedup baseline so the
// next poll's diff is correct; the cohort flag is the agent's cue
// to filter the event stream by age before any LLM work fires.
//
// The LegacyIDFormat reset is the migration counterpart to the
// PRState.UnmarshalJSON shim: stringifying `[101]` to `["101"]` lets
// the row decode, but the new translator dedups against GraphQL
// node-IDs like "IC_kwDO_..." which can never match the stringified
// numerics. Without the reset, every legacy row would replay all
// historical comment/review events on the first post-upgrade poll.
// Resetting baseline lets the next persisted row carry pure node-IDs
// and the flag stays false thereafter.
func (t *Translator) Translate(runID string, prior github.PRPersistedState, snapshot github.PRSnapshot) ([]BrokerEvent, github.PRPersistedState) {
	now := t.clock()
	baselineReset := prior.IsZero() ||
		prior.LegacyIDFormat ||
		(prior.PRNumber != 0 && prior.PRNumber != snapshot.Number)

	events := make([]BrokerEvent, 0, 4)

	// Lifecycle: emit EventPROpened on baseline reset, otherwise emit
	// the transition arc that matches (prior.State, snapshot.State).
	if lifecycle, ok := translateLifecycle(baselineReset, prior, snapshot, runID, now); ok {
		events = append(events, lifecycle)
	}

	// Comments: diff IDs against the prior seen set. On baseline
	// reset the prior set is empty, so every snapshot comment looks
	// "new"; the events are emitted with `BaselineResetCohort = true`
	// and the comment's CreatedAt as the Timestamp so the agent's
	// cutoff gate can reason about age. Non-reset polls continue to
	// fire one event per genuinely-new ID at the translator clock.
	seenComments := dedupSet(baselineReset, prior.SeenCommentIDs)
	for _, c := range snapshot.Comments {
		if c.ID == "" {
			// gh occasionally emits a comment with no node-ID during
			// API blips. Skipping rather than treating "" as a dedup
			// key prevents one bad payload from suppressing every
			// future comment that lacks an ID.
			continue
		}
		if _, ok := seenComments[c.ID]; ok {
			continue
		}
		events = append(events, commentEvent(runID, snapshot, c, now, baselineReset))
		seenComments[c.ID] = struct{}{}
	}

	// Reviews: diff IDs against the prior seen set. Same baseline-
	// cohort posture as comments — every reset-emitted event carries
	// the flag plus PRReview.SubmittedAt as Timestamp.
	seenReviews := dedupSet(baselineReset, prior.SeenReviewIDs)
	for _, r := range snapshot.Reviews {
		if r.ID == "" {
			// Same posture as the comment loop: empty node-IDs are a
			// gh / API anomaly, not a dedup key.
			continue
		}
		if _, ok := seenReviews[r.ID]; ok {
			continue
		}
		events = append(events, reviewEvent(runID, snapshot, r, now, baselineReset))
		seenReviews[r.ID] = struct{}{}
	}

	// Status checks: emit one event per check name that newly
	// reaches a non-empty terminal Conclusion. Checks still in flight
	// (empty Conclusion) drop out of the current set so a re-run that
	// flips a previously-terminal check back to in-flight re-arms the
	// dedup for the next terminal conclusion.
	priorCompleted := nameDedupSet(prior.CompletedCheckNames)
	currentCompleted := make(map[string]struct{}, len(snapshot.StatusChecks))
	for _, ck := range snapshot.StatusChecks {
		if ck.Name == "" || ck.Conclusion == "" {
			continue
		}
		currentCompleted[ck.Name] = struct{}{}
		if _, alreadyEmitted := priorCompleted[ck.Name]; alreadyEmitted {
			continue
		}
		if baselineReset {
			continue
		}
		events = append(events, statusCheckEvent(runID, snapshot, ck, now))
	}

	next := github.PRPersistedState{
		PRNumber:            snapshot.Number,
		LastState:           snapshot.State,
		LastObservedUpdAt:   snapshot.UpdatedAt,
		SeenCommentIDs:      sortedStringKeys(seenComments),
		SeenReviewIDs:       sortedStringKeys(seenReviews),
		CompletedCheckNames: sortedStringKeys(currentCompleted),
	}
	return events, next
}

// clock returns the configured timestamp source, defaulting to
// time.Now when the zero-value Translator is used directly (e.g.
// broker.Translator{}.Translate(...)).
func (t *Translator) clock() time.Time {
	if t.now == nil {
		return time.Now()
	}
	return t.now()
}

// translateLifecycle computes the single lifecycle event (if any) for
// a given (prior, snapshot) pair. Returns (zero, false) when no arc
// applies — same state, or an impossible transition like MERGED→OPEN.
//
// Baseline-reset lifecycle events carry `BaselineResetCohort = true`
// so observers that gate on the cohort hint (the PRCommentsAgent's
// cutoff gate is the only consumer today) see a consistent flag
// across every event the translator emits during the same pass. The
// agent itself ignores EventPROpened, so the flag is informational
// for the lifecycle event — but keeping it consistent across the
// pass means a future observer that does care about lifecycle
// cohort routing doesn't have to re-derive baselineReset.
func translateLifecycle(baselineReset bool, prior github.PRPersistedState, snapshot github.PRSnapshot, runID string, now time.Time) (BrokerEvent, bool) {
	base := BrokerEvent{
		TaskID:              runID,
		RunID:               runID,
		PRNumber:            snapshot.Number,
		PRURL:               snapshot.URL,
		BaselineResetCohort: baselineReset,
		Timestamp:           now,
	}
	switch {
	case baselineReset:
		base.Type = EventPROpened
		return base, true
	case prior.LastState == snapshot.State:
		return BrokerEvent{}, false
	}

	switch snapshot.State {
	case github.PRStateMerged:
		base.Type = EventPRMerged
		base.PRMergeCommitOID = snapshot.MergeCommitOID
		return base, true
	case github.PRStateClosed:
		base.Type = EventPRClosed
		return base, true
	case github.PRStateOpen:
		if prior.LastState == github.PRStateClosed {
			base.Type = EventPRReopened
			return base, true
		}
	}
	return BrokerEvent{}, false
}

// commentEvent builds the EventPRCommented payload for a new comment.
// The inline-review metadata (Path / Line / InReplyTo) is populated
// only when the comment has a non-empty Path — issue comments leave
// those three fields zero-valued so observers can filter inline
// threads on `PRCommentPath != ""`. Author / Body are passed through
// verbatim so the PR Comments Agent's LLM-backed triager has the
// reviewer's text to classify against; without them the triager
// would be classifying an empty body and degrade to DEFER every time.
//
// On baseline reset (baselineCohort=true) the event Timestamp is set
// to the comment's own CreatedAt so the agent's cutoff gate can
// reason about the activity's age rather than the translator's
// observation time. A zero CreatedAt — gh occasionally omits it for
// very old comments — falls back to the translator clock so the
// gate has a usable timestamp; the cohort flag is what tells the
// agent to filter, and a missing CreatedAt simply means "treat as
// recent". Non-cohort events keep using the translator clock as
// before so steady-state polls don't perturb the on-the-wire
// timestamp ordering observers already depend on.
func commentEvent(runID string, snapshot github.PRSnapshot, c github.PRComment, now time.Time, baselineCohort bool) BrokerEvent {
	ts := now
	if baselineCohort && !c.CreatedAt.IsZero() {
		ts = c.CreatedAt
	}
	ev := BrokerEvent{
		Type:                EventPRCommented,
		TaskID:              runID,
		RunID:               runID,
		PRNumber:            snapshot.Number,
		PRURL:               snapshot.URL,
		PRCommentID:         c.ID,
		PRCommentAuthor:     c.Author,
		PRCommentBody:       c.Body,
		BaselineResetCohort: baselineCohort,
		Timestamp:           ts,
	}
	if c.Path != "" {
		ev.PRCommentPath = c.Path
		ev.PRCommentLine = c.Line
		ev.PRCommentInReplyTo = c.InReplyTo
		// REST ids only flow through for inline review comments — they
		// are the wire value for the `/pulls/{n}/comments/{id}/replies`
		// endpoint. Issue-style comments leave them zero; the agent
		// falls back to `gh pr comment` for those.
		ev.PRCommentRESTID = c.RESTID
		ev.PRCommentInReplyToRESTID = c.InReplyToRESTID
	}
	return ev
}

// reviewEvent builds the EventPRReviewed payload for a new review.
// PRReviewState round-trips gh's APPROVED / CHANGES_REQUESTED /
// COMMENTED / DISMISSED string so observers can gate routing on the
// review verdict without a second lookup. Author / Body are passed
// through so the PR Comments Agent's triager has the reviewer's
// summary text to classify against; the body is often empty on
// reviews whose signal lives in attached inline comments, but when
// present it's the reviewer's framing of the overall review.
//
// Baseline-cohort posture mirrors commentEvent: when baselineCohort
// is true the event Timestamp is set to PRReview.SubmittedAt so the
// agent's cutoff gate can compare the activity's submission time
// against its process start. Zero SubmittedAt falls back to the
// translator clock — the cohort flag still routes the event into
// the cutoff gate, and a missing timestamp degrades to "treat as
// recent" rather than dropping the event silently.
func reviewEvent(runID string, snapshot github.PRSnapshot, r github.PRReview, now time.Time, baselineCohort bool) BrokerEvent {
	ts := now
	if baselineCohort && !r.SubmittedAt.IsZero() {
		ts = r.SubmittedAt
	}
	return BrokerEvent{
		Type:                EventPRReviewed,
		TaskID:              runID,
		RunID:               runID,
		PRNumber:            snapshot.Number,
		PRURL:               snapshot.URL,
		PRReviewID:          r.ID,
		PRReviewState:       string(r.State),
		PRReviewAuthor:      r.Author,
		PRReviewBody:        r.Body,
		BaselineResetCohort: baselineCohort,
		Timestamp:           ts,
	}
}

// statusCheckEvent builds the EventPRStatusCheck payload. CompletedAt
// from gh's Checks API is preferred for the event timestamp so the
// event reflects when the check actually finished, not when the
// poller happened to observe it; legacy commit statuses have no
// CompletedAt, and those fall back to the translator's clock.
func statusCheckEvent(runID string, snapshot github.PRSnapshot, ck github.PRStatusCheck, now time.Time) BrokerEvent {
	ts := ck.CompletedAt
	if ts.IsZero() {
		ts = now
	}
	return BrokerEvent{
		Type:              EventPRStatusCheck,
		TaskID:            runID,
		RunID:             runID,
		PRNumber:          snapshot.Number,
		PRURL:             snapshot.URL,
		PRCheckName:       ck.Name,
		PRCheckConclusion: string(ck.Conclusion),
		PRCheckDetailsURL: ck.DetailsURL,
		Timestamp:         ts,
	}
}

// dedupSet builds the string membership set the comment / review diff
// iterates against. On a baseline reset it returns an empty set so
// the new PR's IDs don't inherit the old PR's dedup namespace — a
// retarget from PR #42 to PR #99 must not leak #42's seen-IDs into
// #99's future polls.
//
// The baseline-reset branch allocates zero capacity rather than
// len(prior): on a retarget the prior set can be much larger than the
// new PR's activity (an old, heavily-commented PR handing off to a
// fresh one), and sizing against it would waste the allocation. The
// caller's loop will grow the map to fit the new PR's IDs.
func dedupSet(baselineReset bool, prior []string) map[string]struct{} {
	if baselineReset {
		return make(map[string]struct{})
	}
	out := make(map[string]struct{}, len(prior))
	for _, id := range prior {
		out[id] = struct{}{}
	}
	return out
}

// nameDedupSet is an alias for dedupSet that's kept for clarity at
// the status-check call site, where the input slice carries check
// names rather than activity IDs. Both maps share the same shape so
// the helpers stay symmetric.
func nameDedupSet(prior []string) map[string]struct{} {
	out := make(map[string]struct{}, len(prior))
	for _, n := range prior {
		out[n] = struct{}{}
	}
	return out
}

// sortedStringKeys returns the map's keys as a sorted string slice.
// Stable ordering makes the persisted JSON diffable across polls and
// the test assertions compare byte-for-byte.
func sortedStringKeys(set map[string]struct{}) []string {
	names := make([]string, 0, len(set))
	for n := range set {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}
