package broker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/theappiary/honeycomb/internal/broker/task"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// runBranchPrefix is the git branch namespace used by the broker for
// every pipeline run. Mirrors ensureWorktree — kept here as a constant
// so the PR poller adapter doesn't drift when the worktree naming
// convention changes.
const runBranchPrefix = "honeycomb/"

// branchForRun returns the git branch name for a given run ID. The
// poller needs this to translate a RunStore row into a github query;
// centralising the mapping prevents silent drift between the broker's
// worktree naming and the poller's branch lookup.
func branchForRun(runID string) string {
	if runID == "" {
		return ""
	}
	return runBranchPrefix + runID
}

// PRPollerSink adapts the broker's RunStore + observer channel to the
// github.StateSink contract. Construct one via NewPRPollerSink and
// hand it to github.NewPoller(client, sink) — the poller then drives
// the broker without the github package importing broker.
//
// The sink is goroutine-safe because the underlying RunStore is
// goroutine-safe (documented on RunStore.Upsert) and emit() uses a
// non-blocking channel send. ActiveRuns filters the RunStore's
// Active() list down to runs that have a worktree branch (the poller
// has nothing to query otherwise).
//
// Notify is where state-transition logic lives: when the poller
// hands us a fresh PRSnapshot, Notify runs the Translator to produce
// the event stream and next persisted state, emits the events first
// (so a crash before persisting the new state re-emits rather than
// silently drops), then Upserts the new state via the RunStore.
type PRPollerSink struct {
	store      RunStore
	emit       func(BrokerEvent)
	translator *Translator
	onlyActive bool // when true, skip runs in terminal task states
}

// NewPRPollerSink constructs a sink bound to the given store and
// event-emit callback. Passing broker.emit as the callback is the
// common case; tests can inject a recorder.
func NewPRPollerSink(store RunStore, emit func(BrokerEvent)) *PRPollerSink {
	return &PRPollerSink{
		store:      store,
		emit:       emit,
		translator: NewTranslator(),
		onlyActive: true,
	}
}

// WithTranslator overrides the translator used by Notify. Tests
// inject a clock-controlled Translator so event timestamps are
// deterministic; production callers stick with the default.
func (s *PRPollerSink) WithTranslator(tr *Translator) *PRPollerSink {
	if tr != nil {
		s.translator = tr
	}
	return s
}

// ActiveRuns returns a RunSnapshot for every run the poller should
// query this tick. Two disjoint cohorts feed the result:
//
//  1. Non-terminal runs (Queued / Running / Gated) — their pipeline is
//     still in flight and every PR transition is interesting.
//  2. Terminal runs (Completed / Failed / Cancelled) whose
//     MergeCleanupState has not yet reached CleanupStateComplete.
//     These are the runs the MergeCleanupAgent still cares about:
//     the pipeline has shipped, but the PR may only merge later. If
//     ActiveRuns dropped them the moment the pipeline finished, the
//     poller would never observe the OPEN -> MERGED edge and the
//     agent would never fire — exactly the dead-on-arrival scenario
//     hc-4ni.5's review surfaced.
//
// Runs whose MergeCleanupState is already CleanupStateComplete stay
// excluded — there is nothing left for the agent to do, so re-polling
// them only burns GitHub API budget on a settled state.
//
// The run's LastObservedPR is projected from the persisted PRState so
// the poller can short-circuit on unchanged updatedAt.
func (s *PRPollerSink) ActiveRuns(ctx context.Context) ([]github.RunSnapshot, error) {
	if s.store == nil {
		return nil, errors.New("prpoller sink: store is nil")
	}
	active, err := s.store.Active(ctx)
	if err != nil {
		return nil, fmt.Errorf("prpoller sink: list active runs: %w", err)
	}

	snaps := make([]github.RunSnapshot, 0, len(active))
	// seen guards against double-polling a run that appeared in both
	// Active() (if the underlying impl leaks terminal rows) and
	// RunsNeedingCleanup() — the poller dedups by RunID so the fan-out
	// is stable.
	seen := make(map[string]struct{}, len(active))
	appendSnap := func(r RunRecord) {
		if r.RunID == "" {
			return
		}
		// Gate on PRNumber > 0: without a known PR, every poll tick
		// would spend a `gh pr list --head <branch>` round-trip trying
		// to discover one, and at 10s tick × ~20 active runs that
		// alone exhausts the 5000 req/hr GraphQL budget in a few
		// hours. PRAutoOpener is now responsible for writing PRNumber
		// onto the record the moment it opens (or rediscovers) a PR
		// for the run's branch, so by the time this run is active in
		// a real pipeline the number is populated. Runs with
		// PRNumber==0 are excluded until the opener has filled them
		// in; this deliberately drops the "human opens a PR manually
		// for a run's branch and honeycomb auto-adopts it" path (see
		// plan Risks) as an acceptable trade for not torching the
		// rate limit.
		if r.PRState.PRNumber == 0 {
			return
		}
		if _, ok := seen[r.RunID]; ok {
			return
		}
		seen[r.RunID] = struct{}{}
		snaps = append(snaps, github.RunSnapshot{
			RunID:          r.RunID,
			Branch:         branchForRun(r.RunID),
			LastObservedPR: toPollerState(r.PRState),
		})
	}

	for _, r := range active {
		if s.onlyActive && isTerminalState(r.State) {
			continue
		}
		appendSnap(r)
	}

	// Cohort 2: terminal runs that still need cleanup. Querying
	// RunsNeedingCleanup covers both fresh-completions (pipeline just
	// ended, PR may or may not have merged yet) and resumed-from-
	// partial cleanups (broker restart mid-phase). Errors here are
	// non-fatal and suppressed: logged at WARN so operators can see
	// the degraded pass, then swallowed so the active cohort still
	// gets polled while the cleanup cohort is temporarily absent.
	pending, err := s.store.RunsNeedingCleanup(ctx)
	if err != nil {
		hclog.FromContext(ctx).WarnContext(ctx,
			"prpoller sink: list runs needing cleanup failed; continuing with active cohort only",
			hclog.KeyError, err)
		return snaps, nil
	}
	for _, r := range pending {
		if r.MergeCleanupState == CleanupStateComplete {
			// Defensive: the store filter excludes Complete, but a
			// racing SetMergeCleanupState could land between the query
			// and this loop. Skip so we don't re-poll a settled run.
			continue
		}
		if !isTerminalState(r.State) {
			// RunsNeedingCleanup's contract allows non-terminal rows
			// to surface if cleanup state was written before the task
			// state settled. In-flight runs are already covered by
			// cohort 1; adding them here would double-poll on every
			// tick and burn GitHub API budget.
			continue
		}
		if r.PRState.LastState == string(github.PRStateMerged) {
			// Once merged is already persisted, no further PR-state
			// transitions are possible and the cleanup agent's retry
			// ticker drives the remaining phases on its own clock.
			// Polling adds no signal — drop the run from this tick.
			continue
		}
		appendSnap(r)
	}
	return snaps, nil
}

// Notify diffs a fresh PR snapshot against the run's prior persisted
// state, emits any resulting events, then persists the new state.
//
// Emit-before-save is load-bearing for the idempotency guarantee: if
// the process crashes between emit and save, the poller sees the
// prior state on the next tick and re-emits. The inverse order would
// silently drop events.
//
// A ErrRunNotFound result from the store's Get means the run was
// pruned between ActiveRuns and Notify (e.g. user cancelled mid-
// poll). We return nil rather than erroring because the poller's
// Poll loop would join the error and log WARN; a pruned run is an
// expected terminal outcome, not an anomaly.
func (s *PRPollerSink) Notify(ctx context.Context, run github.RunSnapshot, snapshot github.PRSnapshot) error {
	if s.store == nil {
		return errors.New("prpoller sink: store is nil")
	}
	if s.translator == nil {
		s.translator = NewTranslator()
	}

	// Enrich events with the run's TicketID / State / Stage so
	// observers see the same shape for PR events as for stage events.
	// Look the record up once before diffing so a single Get covers
	// both enrichment and the later Upsert in this Notify call.
	record, err := s.store.Get(ctx, run.RunID)
	if err != nil {
		if errors.Is(err, ErrRunNotFound) {
			return nil
		}
		return fmt.Errorf("prpoller sink: get run %s: %w", run.RunID, err)
	}

	events, next := s.translator.Translate(run.RunID, run.LastObservedPR, snapshot)

	// Emit first so a crash between emit and save re-emits on the
	// next tick rather than silently dropping.
	if s.emit != nil {
		for _, ev := range events {
			ev.TicketID = record.TicketID
			ev.State = record.State
			ev.Stage = record.Stage
			// Branch is the local git branch the run lives on. The
			// poller already carries it in run.Branch (derived from
			// the same branchForRun() helper PRAutoOpener uses), so
			// every PR lifecycle event the sink emits ends up with
			// the same Branch field that EventPRPushed populates —
			// observers can render branch-aware lines uniformly
			// across discovery (poll) and creation (auto-opener)
			// paths.
			ev.Branch = run.Branch
			s.emit(ev)
		}
	} else if len(events) > 0 {
		// emit == nil is a misconfiguration (NewPRPollerSink requires
		// one); log so the drop is visible in ops, even though Notify
		// continues to persist state (better to dedup on the next
		// tick than to re-emit history).
		hclog.FromContext(ctx).WarnContext(ctx, "prpoller sink: emit callback is nil; dropping events",
			hclog.KeyRunID, run.RunID, "events", len(events))
	}

	record.PRState = fromPollerState(next)
	record.UpdatedAt = time.Now()
	if err := s.store.Upsert(ctx, record); err != nil {
		return fmt.Errorf("prpoller sink: upsert run %s: %w", run.RunID, err)
	}
	return nil
}

// toPollerState projects broker.PRState onto the poller's smaller
// view. Separate types keep the github package from importing broker;
// this helper is the only place the mapping lives.
//
// LegacyIDFormat is propagated through so the Translator can see the
// pre-hc-4ni.17 numeric-ID marker that PRState.UnmarshalJSON raised on
// adoption — without it, the broker would lose the upgrade-baseline-
// reset signal between persistence and translation.
func toPollerState(p PRState) github.PRPersistedState {
	return github.PRPersistedState{
		PRNumber:            p.PRNumber,
		LastState:           github.PRState(p.LastState),
		LastObservedUpdAt:   p.LastObservedUpdAt,
		SeenCommentIDs:      p.SeenCommentIDs,
		SeenReviewIDs:       p.SeenReviewIDs,
		CompletedCheckNames: p.CompletedCheckNames,
		LegacyIDFormat:      p.LegacyIDFormat,
	}
}

// fromPollerState lifts the poller's github.PRPersistedState into the
// broker's PRState for persistence. The broker's type carries the
// last PR state as a plain string (via JSON tags) so callers that
// read the row can decode without depending on the github package.
//
// LegacyIDFormat is intentionally NOT carried back. The Translator
// only constructs `next` after it has consumed the legacy marker
// (either by emitting a baseline reset, or because the run already
// uses string IDs), so the next persistence round must write a clean
// row with the flag cleared. Threading it back through here would
// cause every subsequent poll to retrigger baseline reset against
// itself, suppressing every legitimate event.
func fromPollerState(p github.PRPersistedState) PRState {
	return PRState{
		PRNumber:            p.PRNumber,
		LastState:           string(p.LastState),
		LastObservedUpdAt:   p.LastObservedUpdAt,
		SeenCommentIDs:      p.SeenCommentIDs,
		SeenReviewIDs:       p.SeenReviewIDs,
		CompletedCheckNames: p.CompletedCheckNames,
	}
}

// isTerminalState reports whether a task has finished pipeline
// execution — Completed, Failed, Cancelled, or PendingMerge. The
// label is "terminal" in the dispatch sense: the event loop will
// not route another stage for these tasks. It is NOT "terminal for
// polling": PendingMerge runs are still polled via the cleanup
// cohort so the OPEN→MERGED transition is observed and drives the
// MergeCleanupAgent. Worktrees for PendingMerge runs are typically
// still present — reaping happens in the cleanup agent's phase 3,
// after merge.
func isTerminalState(s task.State) bool {
	switch s {
	case task.StateCompleted, task.StateFailed, task.StateCancelled, task.StatePendingMerge:
		return true
	default:
		return false
	}
}

// githubRateLimiter is the narrow contract the broker needs from
// github.RateLimitProbe. Mirrors the broker.PRRateLimitProbe interface
// but keyed on github.RateLimit so the adapter below is a one-line
// shim with no field translation logic. Defining the contract here
// (consumer-side) means a future probe implementation in another
// package satisfies it without circular imports.
type githubRateLimiter interface {
	RateLimit(ctx context.Context) (github.RateLimit, error)
}

// PRRateLimitProbeAdapter bridges a github.RateLimitProbe (which
// returns github.RateLimit) to the broker's PRRateLimitProbe contract
// (which returns broker.PRRateLimit). The mapping is a direct copy of
// matching fields; we keep the two types separate so the broker
// package never has to import the github package directly.
type PRRateLimitProbeAdapter struct {
	probe githubRateLimiter
}

// NewPRRateLimitProbeAdapter wraps a github.RateLimitProbe so it
// satisfies broker.PRRateLimitProbe. Production callers pass
// github.NewRateLimitProbe(); tests can pass a fake that satisfies
// the same interface.
func NewPRRateLimitProbeAdapter(probe githubRateLimiter) *PRRateLimitProbeAdapter {
	return &PRRateLimitProbeAdapter{probe: probe}
}

// RateLimit delegates to the wrapped probe and translates the
// github.RateLimit value into the broker's PRRateLimit shape.
func (a *PRRateLimitProbeAdapter) RateLimit(ctx context.Context) (PRRateLimit, error) {
	if a.probe == nil {
		return PRRateLimit{}, errors.New("prratelimit adapter: probe is nil")
	}
	rl, err := a.probe.RateLimit(ctx)
	if err != nil {
		return PRRateLimit{}, err
	}
	return PRRateLimit{
		Resource:  rl.Resource,
		Limit:     rl.Limit,
		Remaining: rl.Remaining,
		ResetAt:   rl.ResetAt,
	}, nil
}
