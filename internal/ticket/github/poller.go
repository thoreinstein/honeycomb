package github

import (
	"context"
	"errors"
	"fmt"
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
// forwards observations so the broker can correlate them with its
// in-memory task map. Branch is the git branch the poller queries
// GitHub for; callers derive it from whatever convention they use
// (the broker uses "honeycomb/<runID>").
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
// SeenCommentIDs / SeenReviewIDs hold GraphQL node-ID strings (see
// hc-4ni.17 for the int64→string flip). Backward compatibility for
// rows persisted under the legacy numeric encoding lives on
// broker.PRState.UnmarshalJSON, not here, because the github package
// must not depend on a SQL-driver concern.
//
// CompletedCheckNames tracks the set of status-check names that have
// reached a terminal Conclusion. The broker-side Translator emits a
// pr_status_check event the first time a check name appears here;
// subsequent observations of the same conclusion are no-ops. A check
// that transitions back to in-flight (re-run) is removed from the
// set on the next observation so a fresh terminal conclusion fires
// the event again.
//
// LegacyIDFormat is a transient signal lifted from broker.PRState
// during run adoption. It is true when the persisted row was written
// under the int64-keyed encoding (numeric IDs in the seen_*_ids
// arrays); the broker-side Translator treats it as a baseline-reset
// trigger so the first post-upgrade poll re-anchors dedup against the
// snapshot's GraphQL node-IDs instead of replaying historical events
// against stringified-numeric IDs that can never match. Never
// persisted by this package — the next state written back drops it.
type PRPersistedState struct {
	PRNumber            int
	LastState           PRState
	LastObservedUpdAt   time.Time
	SeenCommentIDs      []string
	SeenReviewIDs       []string
	CompletedCheckNames []string
	LegacyIDFormat      bool
}

// IsZero reports whether this state is the cold-start zero value
// ("no PR observed yet for this run"). Used downstream by the
// Translator to suppress initial-snapshot events: the first
// observation establishes a baseline, subsequent observations emit
// transition events relative to it.
//
// LegacyIDFormat is intentionally NOT part of the zero-value check:
// a zero PRState that was decoded from a row carrying nothing but
// numerics can't logically exist (an empty array decodes the flag as
// false), and a non-zero state that happens to also be flagged should
// route through the LegacyIDFormat branch in the Translator rather
// than the cold-start branch. Treating IsZero independently keeps the
// two reset paths semantically distinct.
func (p PRPersistedState) IsZero() bool {
	return p.PRNumber == 0 && p.LastState == "" && p.LastObservedUpdAt.IsZero() &&
		len(p.SeenCommentIDs) == 0 && len(p.SeenReviewIDs) == 0 &&
		len(p.CompletedCheckNames) == 0
}

// StateSink receives the Poller's observations and is consulted for
// the list of active runs to poll each tick. Implementations are
// provided by the broker; the github package depends only on the
// narrow interface.
//
// Methods are called sequentially (never concurrently) from within
// Poll(ctx), so implementations don't need internal synchronisation
// beyond whatever their underlying store requires.
//
// The Notify contract is: the Poller hands the raw PRSnapshot to the
// sink; the sink diffs it against the prior state (carried on the
// RunSnapshot it previously returned from ActiveRuns), emits any
// resulting events, and persists the new snapshot. Splitting off the
// diff lets the sink sit in the broker package with the event
// vocabulary and keeps the Poller's responsibilities narrow:
// "fetch a snapshot, hand it off".
type StateSink interface {
	// ActiveRuns returns the runs the poller should query this tick,
	// each with its last observed PR state (or zero for cold-starts).
	// An empty slice is a valid return — the poller just has no work.
	ActiveRuns(ctx context.Context) ([]RunSnapshot, error)

	// Notify delivers a fresh PR snapshot for the given run. The sink
	// is responsible for diffing against run.LastObservedPR, emitting
	// any resulting events in observation order, and persisting the
	// new PRPersistedState — all before Notify returns so a caller-
	// visible error indicates the persistence failed and the events
	// will re-arrive on the next poll (idempotency guarantee).
	Notify(ctx context.Context, run RunSnapshot, snapshot PRSnapshot) error
}

// Poller queries GitHub for the PR state of each active run and
// forwards observed snapshots to its StateSink. A single Poll(ctx)
// call walks every active run once; callers choose the tick cadence
// (and typically add jitter) in the surrounding goroutine.
//
// The Poller does not own the event vocabulary — it only knows how
// to fetch a PR snapshot and decide when to call ViewPR. The sink
// handles state-transition semantics (see github.StateSink).
type Poller struct {
	client PRClient
	sink   StateSink
}

// NewPoller constructs a Poller. Both arguments are required; a nil
// client or sink produces a zero-arg method that returns an error on
// first invocation rather than panicking — the broker's event loop
// should never see a nil-deref when misconfigured.
func NewPoller(client PRClient, sink StateSink) *Poller {
	return &Poller{
		client: client,
		sink:   sink,
	}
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
//  2. Short-circuit with no Notify call if the PR's updatedAt matches
//     the persisted LastObservedUpdAt AND the set of terminally-
//     completed status-check names is unchanged. Both guards are
//     required: GitHub's updatedAt bumps on comment/review/state
//     changes but does NOT move when a CI check reaches a terminal
//     conclusion, so an updatedAt-only short-circuit would silently
//     drop pr_status_check for PRs whose own updatedAt is stable.
//  3. Otherwise fetch the full PR snapshot via ViewPR and hand it to
//     the sink via Notify.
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

// pollRun polls a single run: list PRs on its branch, short-circuit
// if nothing the Translator cares about has moved, fetch the full
// snapshot otherwise, and hand it to the sink.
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

	// Short-circuit: skip the ViewPR fetch only when nothing the
	// Translator cares about has moved. That means BOTH the PR's
	// updatedAt is unchanged AND the set of terminally-completed
	// status-check names is unchanged. GitHub's updatedAt tracks
	// comment / review / state transitions but does NOT bump for
	// status-check conclusion transitions — gh happily reports a
	// newly-green check on a PR whose updatedAt is stable. An
	// updatedAt-only gate here would silently drop pr_status_check,
	// which the broker relies on to surface CI completion. ListPRs
	// already requests `statusCheckRollup`, so the candidate PR
	// carries the current check rollup and we can make this
	// decision without a ViewPR round-trip.
	if !run.LastObservedPR.IsZero() &&
		run.LastObservedPR.PRNumber == candidate.Number &&
		candidate.UpdatedAt.Equal(run.LastObservedPR.LastObservedUpdAt) &&
		sameStringSet(terminalCheckNames(candidate), run.LastObservedPR.CompletedCheckNames) {
		return nil
	}

	// Fetch the full PR with comments and reviews so the sink can
	// diff them. The sink owns the event-emission ordering and
	// state-persistence contract from here on.
	full, err := p.client.ViewPR(ctx, candidate.Number)
	if err != nil {
		return fmt.Errorf("view pr %d: %w", candidate.Number, err)
	}
	if err := p.sink.Notify(ctx, run, full); err != nil {
		return fmt.Errorf("notify sink: %w", err)
	}
	return nil
}

// terminalCheckNames returns the set of check names on pr that currently
// report a non-empty terminal Conclusion. A check with an empty Name or
// an empty Conclusion (in-flight or unidentifiable) is excluded so a
// re-run that flips a previously-completed check back to in-flight drops
// out of the set — mirroring the dedup contract the Translator persists.
//
// Used by pollRun to decide whether the updatedAt short-circuit is safe:
// if the terminal-check set has changed relative to the persisted dedup
// set, the poller must descend into ViewPR and Notify regardless of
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
