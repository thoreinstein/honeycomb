package github

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// PRClient is the subset of Client operations the Poller needs. Keeping
// the interface narrow (rather than binding against *Client) lets tests
// inject fakes without spinning up a real command runner, and lets
// future callers substitute a direct GitHub API client without
// reshaping the poller.
type PRClient interface {
	ListPRs(ctx context.Context, branch string) ([]PRSnapshot, error)
	ViewPR(ctx context.Context, number int) (PRSnapshot, error)
}

// RunSnapshot is the per-run state the Poller needs for each tick:
// a stable run ID (used in emitted events and in logs) and the last
// observed PR snapshot (zero-valued for cold-starts).
//
// RunID is echoed back to the StateSink verbatim when the poller
// emits events so the broker can correlate them with its in-memory
// task map. Branch is the git branch the poller queries GitHub for;
// callers derive it from whatever convention they use (the broker
// uses "honeycomb/<runID>").
type RunSnapshot struct {
	RunID          string
	Branch         string
	LastObservedPR PRPersistedState
}

// PRPersistedState is the Poller's view of what was last observed for
// a given run — the minimal set of fields needed to diff the next PR
// snapshot. Kept separate from the broker's broker.PRState (which
// carries extra metadata) so the github package doesn't import broker
// and vice versa. Callers adapt between the two at the integration
// boundary.
//
// CompletedCheckNames tracks the set of status-check names that have
// reached a terminal Conclusion. The poller emits a pr_status_check
// event the first time a check name appears here; subsequent
// observations of the same conclusion are no-ops. A check that
// transitions back to in-flight (re-run) is removed from the set on
// the next observation so a fresh terminal conclusion fires the
// event again.
type PRPersistedState struct {
	PRNumber            int
	LastState           PRState
	LastObservedUpdAt   time.Time
	SeenCommentIDs      []int64
	SeenReviewIDs       []int64
	CompletedCheckNames []string
}

// IsZero reports whether this state is the cold-start zero value
// ("no PR observed yet for this run"). Used to suppress initial-
// snapshot events: the first observation establishes a baseline,
// subsequent observations emit transition events relative to it.
func (p PRPersistedState) IsZero() bool {
	return p.PRNumber == 0 && p.LastState == "" && p.LastObservedUpdAt.IsZero() &&
		len(p.SeenCommentIDs) == 0 && len(p.SeenReviewIDs) == 0 &&
		len(p.CompletedCheckNames) == 0
}

// StateSink persists poller output and is consulted for the list of
// active runs to poll each tick. Implementations are provided by the
// broker; the github package depends only on the narrow interface.
// Methods are called sequentially (never concurrently) from within
// Poll(ctx), so implementations don't need internal synchronisation
// beyond whatever their underlying store requires.
type StateSink interface {
	// ActiveRuns returns the runs the poller should query this tick,
	// each with its last observed PR state (or zero for cold-starts).
	// An empty slice is a valid return — the poller just has no work.
	ActiveRuns(ctx context.Context) ([]RunSnapshot, error)

	// SaveState persists an updated PR snapshot for a run. Called AFTER
	// events for that run have been handed to the sink, so a failure
	// here could re-emit the same events on the next tick; the sink
	// must ensure downstream consumers are idempotent.
	SaveState(ctx context.Context, runID string, state PRPersistedState) error

	// EmitEvent is invoked once per detected state transition or new
	// activity. The sink is responsible for forwarding events to the
	// broker's observer channel (or equivalent). Events MUST be emitted
	// before SaveState persists the new snapshot so a crash between the
	// two can be recovered by re-polling.
	EmitEvent(ctx context.Context, ev PollerEvent)
}

// PollerEventType enumerates the transitions the poller reports. These
// strings are what the broker's observer event types are seeded from;
// keeping them in the github package means the shapes live next to the
// gh plumbing that produces them.
type PollerEventType string

const (
	// PREventOpened fires once, on the first observation of a PR for
	// a run with no prior state. Subsequent observations don't emit
	// this even if the PR's state remains OPEN — the diff baseline
	// comes from the persisted snapshot, not from re-querying GitHub.
	PREventOpened PollerEventType = "pr_opened"
	// PREventMerged fires on the OPEN -> MERGED transition. Subsequent
	// polls of an already-merged PR do not re-emit.
	PREventMerged PollerEventType = "pr_merged"
	// PREventClosed fires on the OPEN -> CLOSED (un-merged) transition.
	PREventClosed PollerEventType = "pr_closed"
	// PREventReopened fires on the CLOSED -> OPEN transition. MERGED
	// is terminal on GitHub (gh cannot reopen a merged PR) so we
	// don't model a merged-to-open arc.
	PREventReopened PollerEventType = "pr_reopened"
	// PREventComment fires once per new comment ID. "New" means the ID
	// is not in SeenCommentIDs; existing IDs do not re-emit.
	PREventComment PollerEventType = "pr_commented"
	// PREventReview fires once per new review ID. Same dedup semantics
	// as PREventComment.
	PREventReview PollerEventType = "pr_reviewed"
	// PREventStatusCheck fires once per check-name transition from
	// "in-flight or absent" to a non-empty terminal Conclusion. A
	// re-run that flips a previously-completed check back to in-flight
	// resets the dedup, so the next terminal conclusion fires the
	// event again — operators see CI churn rather than a one-shot
	// stale signal.
	PREventStatusCheck PollerEventType = "pr_status_check"
)

// PollerEvent carries a detected PR lifecycle signal back to the broker.
// PR is the snapshot that triggered the event; callers that need more
// than the transition itself (e.g. to surface the PR URL in the TUI)
// read it directly.
//
// MergeCommitOID is populated on PREventMerged with the SHA gh
// reported in the PR's `mergeCommit` field — the commit GitHub
// created when the PR landed (squash, rebase, or merge-commit). Empty
// on every other event so consumers can distinguish "no merge yet"
// from "we don't know the commit". Persisting the OID at the event
// boundary lets the worktree reaper / knowledge stage pin to a
// specific commit without re-deriving it from the branch tip later.
//
// CheckName / CheckConclusion / CheckDetailsURL populate
// PREventStatusCheck. CheckName is the gh-normalised name (Checks
// API `name` or legacy `context`); the broker uses it as the dedup
// key in CompletedCheckNames so re-runs are observable.
type PollerEvent struct {
	Type     PollerEventType
	RunID    string
	PRNumber int
	State    PRState
	PR       PRSnapshot
	// CommentID / ReviewID populate the corresponding event types;
	// zero for non-activity transitions.
	CommentID      int64
	ReviewID       int64
	MergeCommitOID string
	// Status-check fields. Populated only on PREventStatusCheck.
	CheckName       string
	CheckConclusion PRCheckConclusion
	CheckDetailsURL string
	Timestamp       time.Time
}

// Poller queries GitHub for the PR state of each active run and
// emits events for observed transitions. A single Poll(ctx) call
// walks every active run once; callers choose the tick cadence (and
// typically add jitter) in the surrounding goroutine.
type Poller struct {
	client PRClient
	sink   StateSink
	// now is a testability hook for deterministic event timestamps.
	now func() time.Time
}

// NewPoller constructs a Poller. Both arguments are required; a nil
// client or sink produces a zero-arg method that returns an error on
// first invocation rather than panicking — the broker's event loop
// should never see a nil-deref when misconfigured.
func NewPoller(client PRClient, sink StateSink) *Poller {
	return &Poller{
		client: client,
		sink:   sink,
		now:    time.Now,
	}
}

// WithClock overrides the timestamp source. Tests can inject a fixed
// clock so event timestamps are reproducible.
func (p *Poller) WithClock(now func() time.Time) *Poller {
	p.now = now
	return p
}

// errPollerMisconfigured marks the poller startup-error path. Returned
// once from Poll() when client or sink is nil; subsequent calls return
// the same error.
var errPollerMisconfigured = errors.New("poller: client and sink must be non-nil")

// Poll performs one polling pass over every active run. For each run:
//
//  1. List PRs on the run's branch (bounded by `gh pr list --limit 100`
//     in the client). The list response carries `statusCheckRollup`
//     alongside the PR metadata, so CI signals are already visible
//     without a second round-trip to ViewPR.
//  2. Short-circuit with no events if the PR's updatedAt matches the
//     persisted LastObservedUpdAt AND the set of terminally-completed
//     status-check names is unchanged. Both guards are required:
//     GitHub's updatedAt bumps on comment/review/state changes but
//     does NOT move when a CI check reaches a terminal conclusion,
//     so an updatedAt-only short-circuit would silently drop
//     PREventStatusCheck for PRs whose own updatedAt is stable.
//  3. Otherwise fetch the full PR snapshot via ViewPR and diff against
//     the persisted state.
//  4. Emit events via sink.EmitEvent (once each), then persist the
//     new snapshot via sink.SaveState.
//
// Per-run errors are logged via the returned error wrapping but do
// NOT abort the loop — one unreachable PR should not stop the poller
// from making progress on every other run. Poll returns a joined
// error describing any failures so the caller can log/metricise.
func (p *Poller) Poll(ctx context.Context) error {
	if p.client == nil || p.sink == nil {
		return errPollerMisconfigured
	}
	runs, err := p.sink.ActiveRuns(ctx)
	if err != nil {
		return fmt.Errorf("poller: list active runs: %w", err)
	}

	var errs []error
	for _, run := range runs {
		if ctx.Err() != nil {
			// Cooperative cancellation: stop the loop so the broker can
			// shut down. Already-emitted events stay emitted.
			return ctx.Err()
		}
		if run.Branch == "" {
			// A run with no branch cannot have a PR. Skip rather than
			// returning an error — the PR polling feature is advisory.
			continue
		}
		if err := p.pollRun(ctx, run); err != nil {
			errs = append(errs, fmt.Errorf("poller: run %s: %w", run.RunID, err))
		}
	}
	return errors.Join(errs...)
}

// pollRun polls a single run: list PRs on its branch, short-circuit if
// nothing moved, fetch the full snapshot otherwise, diff, emit events,
// persist the new state.
func (p *Poller) pollRun(ctx context.Context, run RunSnapshot) error {
	prs, err := p.client.ListPRs(ctx, run.Branch)
	if err != nil {
		return fmt.Errorf("list prs for branch %s: %w", run.Branch, err)
	}
	if len(prs) == 0 {
		// No PR yet for this run's branch. Cold-start stays cold; an
		// existing persisted state is not cleared because a PR could
		// theoretically be deleted on GitHub and we want the last-known
		// snapshot to remain visible in logs and the TUI.
		return nil
	}

	// When multiple PRs share a head branch (rare but possible after
	// a force-push and reopen), pick the most recently updated one.
	// That's the PR the reviewer and the broker see as "current".
	candidate := prs[0]
	for _, pr := range prs[1:] {
		if pr.UpdatedAt.After(candidate.UpdatedAt) {
			candidate = pr
		}
	}

	// Short-circuit: skip the ViewPR fetch only when nothing the poller
	// cares about has moved. That means BOTH the PR's updatedAt is
	// unchanged AND the set of terminally-completed status-check names
	// is unchanged. GitHub's updatedAt tracks comment / review / state
	// transitions but does NOT bump for status-check conclusion
	// transitions — gh happily reports a newly-green check on a PR
	// whose updatedAt is stable. An updatedAt-only gate here would
	// silently drop PREventStatusCheck, which the broker relies on to
	// surface CI completion. ListPRs already requests
	// `statusCheckRollup`, so the candidate PR carries the current
	// check rollup and we can make this decision without a ViewPR
	// round-trip.
	if !run.LastObservedPR.IsZero() &&
		run.LastObservedPR.PRNumber == candidate.Number &&
		candidate.UpdatedAt.Equal(run.LastObservedPR.LastObservedUpdAt) &&
		sameStringSet(terminalCheckNames(candidate), run.LastObservedPR.CompletedCheckNames) {
		return nil
	}

	// Fetch the full PR with comments and reviews so we can diff them.
	full, err := p.client.ViewPR(ctx, candidate.Number)
	if err != nil {
		return fmt.Errorf("view pr %d: %w", candidate.Number, err)
	}

	newState := p.diffAndEmit(ctx, run, full)
	if err := p.sink.SaveState(ctx, run.RunID, newState); err != nil {
		return fmt.Errorf("save state: %w", err)
	}
	return nil
}

// diffAndEmit compares the new PR snapshot against the run's persisted
// state, emits one event per detected transition / new activity, and
// returns the updated PRPersistedState to persist. Must be called only
// from pollRun so the emit-then-save ordering is preserved.
func (p *Poller) diffAndEmit(ctx context.Context, run RunSnapshot, pr PRSnapshot) PRPersistedState {
	now := p.now()
	prior := run.LastObservedPR

	// A baseline reset fires either on cold-start (prior.IsZero) or when a
	// run's branch now tracks a different PR number than the one we
	// persisted earlier. The re-target case can happen when a human
	// force-pushes the branch against a new PR, or when `gh pr list` maps
	// the branch to a different matching PR after the original one was
	// closed. Without this check, the new PR's seen-IDs / completed-checks
	// would be diffed against the OLD PR's persisted sets — historical
	// activity on the new PR would leak out as fresh comment/review/
	// status-check events, and the expected PREventOpened for the new PR
	// would be skipped.
	baselineReset := prior.IsZero() || (prior.PRNumber != 0 && prior.PRNumber != pr.Number)

	// Lifecycle transitions. Baseline reset emits PREventOpened once for
	// the newly tracked PR; subsequent transitions against the same PR
	// emit the corresponding arc.
	switch {
	case baselineReset:
		p.sink.EmitEvent(ctx, PollerEvent{
			Type: PREventOpened, RunID: run.RunID, PRNumber: pr.Number,
			State: pr.State, PR: pr, Timestamp: now,
		})
	case prior.LastState != pr.State:
		switch pr.State {
		case PRStateMerged:
			// Surface the merge commit OID directly on the event so
			// downstream consumers (worktree reaper, knowledge stage)
			// don't have to re-fetch the PR or chase the branch tip.
			p.sink.EmitEvent(ctx, PollerEvent{
				Type: PREventMerged, RunID: run.RunID, PRNumber: pr.Number,
				State: pr.State, PR: pr, MergeCommitOID: pr.MergeCommitOID,
				Timestamp: now,
			})
		case PRStateClosed:
			p.sink.EmitEvent(ctx, PollerEvent{
				Type: PREventClosed, RunID: run.RunID, PRNumber: pr.Number,
				State: pr.State, PR: pr, Timestamp: now,
			})
		case PRStateOpen:
			// Only meaningful when we saw it closed before; MERGED -> OPEN
			// is an impossible transition on GitHub.
			if prior.LastState == PRStateClosed {
				p.sink.EmitEvent(ctx, PollerEvent{
					Type: PREventReopened, RunID: run.RunID, PRNumber: pr.Number,
					State: pr.State, PR: pr, Timestamp: now,
				})
			}
		}
	}

	// Emit one event per new comment ID (in PR order) and collect the
	// full seen-set for persistence. sort.Sort the merged IDs so the
	// persisted slice is stable and diff-friendly.
	//
	// On a baseline reset (cold-start or PR re-target), the seen-set
	// starts empty rather than inheriting from prior. Inheriting would
	// leak the previous PR's IDs into the new PR's persisted state;
	// e.g., a re-target from PR #42 to PR #99 would keep #42's
	// comment IDs in the set even though #99 has no such comments, so
	// a later poll would see stale entries as "seen" and potentially
	// mis-dedup a real future comment.
	var seenComments map[int64]struct{}
	if baselineReset {
		seenComments = make(map[int64]struct{}, len(pr.Comments))
	} else {
		seenComments = idSet(prior.SeenCommentIDs)
	}
	for _, c := range pr.Comments {
		if _, ok := seenComments[c.ID]; ok {
			continue
		}
		// Suppress "new comment" events on a baseline reset (cold-start
		// or PR re-target): the first observation inherits all existing
		// comments as the baseline, so treating them as fresh would spam
		// the observer with every historical review-thread post on
		// restart or whenever a branch re-targets to a different PR.
		if !baselineReset {
			p.sink.EmitEvent(ctx, PollerEvent{
				Type: PREventComment, RunID: run.RunID, PRNumber: pr.Number,
				State: pr.State, PR: pr, CommentID: c.ID, Timestamp: now,
			})
		}
		seenComments[c.ID] = struct{}{}
	}

	var seenReviews map[int64]struct{}
	if baselineReset {
		seenReviews = make(map[int64]struct{}, len(pr.Reviews))
	} else {
		seenReviews = idSet(prior.SeenReviewIDs)
	}
	for _, r := range pr.Reviews {
		if _, ok := seenReviews[r.ID]; ok {
			continue
		}
		if !baselineReset {
			p.sink.EmitEvent(ctx, PollerEvent{
				Type: PREventReview, RunID: run.RunID, PRNumber: pr.Number,
				State: pr.State, PR: pr, ReviewID: r.ID, Timestamp: now,
			})
		}
		seenReviews[r.ID] = struct{}{}
	}

	// Status checks: emit one PREventStatusCheck per check name that
	// transitions to a non-empty terminal Conclusion. We track names
	// (not IDs) because gh's statusCheckRollup doesn't expose stable
	// run IDs, and the reviewer / merge-blocking semantics are scoped
	// per check name on the PR's head commit anyway.
	priorCompleted := nameSet(prior.CompletedCheckNames)
	currentCompleted := make(map[string]struct{})
	for _, ck := range pr.StatusChecks {
		if ck.Name == "" || ck.Conclusion == "" {
			// In-flight or unnamed entries are not yet terminal; skip
			// so a re-run that flips a previously-completed check back
			// to in-flight drops out of the persisted set and a fresh
			// terminal conclusion fires the event again.
			continue
		}
		currentCompleted[ck.Name] = struct{}{}
		if _, alreadyEmitted := priorCompleted[ck.Name]; alreadyEmitted {
			continue
		}
		if baselineReset {
			// Cold-start or PR re-target: capture the baseline without
			// spamming an event for every historical CI run.
			continue
		}
		ts := ck.CompletedAt
		if ts.IsZero() {
			ts = now
		}
		p.sink.EmitEvent(ctx, PollerEvent{
			Type: PREventStatusCheck, RunID: run.RunID, PRNumber: pr.Number,
			State: pr.State, PR: pr,
			CheckName: ck.Name, CheckConclusion: ck.Conclusion,
			CheckDetailsURL: ck.DetailsURL,
			Timestamp:       ts,
		})
	}

	return PRPersistedState{
		PRNumber:            pr.Number,
		LastState:           pr.State,
		LastObservedUpdAt:   pr.UpdatedAt,
		SeenCommentIDs:      sortedIDs(seenComments),
		SeenReviewIDs:       sortedIDs(seenReviews),
		CompletedCheckNames: sortedNames(currentCompleted),
	}
}

// idSet builds a membership set from an ID slice. Used for both
// comments and reviews; a shared helper keeps the dedup contract in
// one place.
func idSet(ids []int64) map[int64]struct{} {
	out := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		out[id] = struct{}{}
	}
	return out
}

// sortedIDs returns the set's IDs as a sorted int64 slice. Stable
// ordering means the persisted JSON is diffable across polls and
// trivially comparable in tests.
func sortedIDs(set map[int64]struct{}) []int64 {
	ids := make([]int64, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// nameSet builds a membership set from a string slice. Mirrors idSet
// but for status-check names — those are identified by string, not
// numeric ID, because gh's statusCheckRollup keys on the human-
// authored check name.
func nameSet(names []string) map[string]struct{} {
	out := make(map[string]struct{}, len(names))
	for _, n := range names {
		out[n] = struct{}{}
	}
	return out
}

// sortedNames returns the set's names as a sorted []string. Same
// stability rationale as sortedIDs: persisted JSON is diff-friendly
// and the test assertions compare byte-for-byte.
func sortedNames(set map[string]struct{}) []string {
	names := make([]string, 0, len(set))
	for n := range set {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// terminalCheckNames returns the set of check names on pr that currently
// report a non-empty terminal Conclusion. A check with an empty Name or
// an empty Conclusion (in-flight or unidentifiable) is excluded so a
// re-run that flips a previously-completed check back to in-flight drops
// out of the set — mirroring the dedup contract diffAndEmit persists.
//
// Used by pollRun to decide whether the updatedAt short-circuit is safe:
// if the terminal-check set has changed relative to the persisted dedup
// set, the poller must descend into ViewPR and diffAndEmit regardless of
// updatedAt, because gh's PR updatedAt does not move for status-check
// conclusion transitions.
func terminalCheckNames(pr PRSnapshot) map[string]struct{} {
	out := make(map[string]struct{}, len(pr.StatusChecks))
	for _, ck := range pr.StatusChecks {
		if ck.Name == "" || ck.Conclusion == "" {
			continue
		}
		out[ck.Name] = struct{}{}
	}
	return out
}

// sameStringSet reports whether a map-set equals a slice-set treated as
// an unordered collection. Used by the pollRun short-circuit to compare
// the candidate PR's current terminal-check names against the persisted
// CompletedCheckNames slice without allocating a second map.
func sameStringSet(set map[string]struct{}, slice []string) bool {
	if len(set) != len(slice) {
		return false
	}
	for _, s := range slice {
		if _, ok := set[s]; !ok {
			return false
		}
	}
	return true
}
