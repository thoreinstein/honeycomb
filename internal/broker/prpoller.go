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
type PRPollerSink struct {
	store      RunStore
	emit       func(BrokerEvent)
	onlyActive bool // when true, skip runs in terminal task states
}

// NewPRPollerSink constructs a sink bound to the given store and
// event-emit callback. Passing broker.emit as the callback is the
// common case; tests can inject a recorder.
func NewPRPollerSink(store RunStore, emit func(BrokerEvent)) *PRPollerSink {
	return &PRPollerSink{
		store:      store,
		emit:       emit,
		onlyActive: true,
	}
}

// ActiveRuns returns a RunSnapshot for every run the poller should
// query this tick. Terminal runs (Completed / Failed / Cancelled) are
// excluded — their worktree may still exist, but a PR transition is
// no longer interesting to the broker. The run's LastObservedPR is
// projected from the persisted PRState so the poller can short-circuit
// on unchanged updatedAt.
func (s *PRPollerSink) ActiveRuns(ctx context.Context) ([]github.RunSnapshot, error) {
	if s.store == nil {
		return nil, errors.New("prpoller sink: store is nil")
	}
	records, err := s.store.Active(ctx)
	if err != nil {
		return nil, fmt.Errorf("prpoller sink: list active runs: %w", err)
	}
	snaps := make([]github.RunSnapshot, 0, len(records))
	for _, r := range records {
		if s.onlyActive && isTerminalState(r.State) {
			continue
		}
		snaps = append(snaps, github.RunSnapshot{
			RunID:          r.RunID,
			Branch:         branchForRun(r.RunID),
			LastObservedPR: toPollerState(r.PRState),
		})
	}
	return snaps, nil
}

// SaveState persists the poller's new observation for a run. We read
// the full RunRecord first so the update is a true snapshot — setting
// only PRState on an otherwise zero-valued RunRecord would nuke the
// task's state, stage, and message-ID slots.
//
// A ErrRunNotFound result means the run has been pruned between
// ActiveRuns and SaveState (e.g. user cancelled via Ctrl-C mid-poll).
// We return nil rather than erroring because the poller's Poll loop
// would join the error and log WARN; a pruned run is an expected
// terminal outcome, not an anomaly.
func (s *PRPollerSink) SaveState(ctx context.Context, runID string, state github.PRPersistedState) error {
	if s.store == nil {
		return errors.New("prpoller sink: store is nil")
	}
	record, err := s.store.Get(ctx, runID)
	if err != nil {
		if errors.Is(err, ErrRunNotFound) {
			return nil
		}
		return fmt.Errorf("prpoller sink: get run %s: %w", runID, err)
	}
	record.PRState = fromPollerState(state)
	record.UpdatedAt = time.Now()
	if err := s.store.Upsert(ctx, record); err != nil {
		return fmt.Errorf("prpoller sink: upsert run %s: %w", runID, err)
	}
	return nil
}

// EmitEvent translates a poller event into the broker's BrokerEvent
// shape and forwards it to the observer channel. Looks up the run's
// TicketID / Stage from the RunStore so observers see the same shape
// they see for stage events; failures to look up are logged but do
// not block the emit — the PR event itself is still useful.
func (s *PRPollerSink) EmitEvent(ctx context.Context, ev github.PollerEvent) {
	if s.emit == nil {
		return
	}
	out := BrokerEvent{
		Type:      pollerEventTypeToBroker(ev.Type),
		TaskID:    ev.RunID,
		PRNumber:  ev.PRNumber,
		PRURL:     ev.PR.URL,
		Timestamp: ev.Timestamp,
	}
	if ev.CommentID != 0 {
		out.PRCommentID = ev.CommentID
	}
	if ev.ReviewID != 0 {
		out.PRReviewID = ev.ReviewID
	}
	if ev.MergeCommitOID != "" {
		out.PRMergeCommitOID = ev.MergeCommitOID
	}
	if ev.CheckName != "" {
		out.PRCheckName = ev.CheckName
		out.PRCheckConclusion = string(ev.CheckConclusion)
		out.PRCheckDetailsURL = ev.CheckDetailsURL
	}
	// Enrich with task metadata when available. This keeps PR events
	// shaped like stage events so TUI observers can render them through
	// the same pipeline.
	if s.store != nil {
		if record, err := s.store.Get(ctx, ev.RunID); err == nil {
			out.TicketID = record.TicketID
			out.State = record.State
			out.Stage = record.Stage
		} else if !errors.Is(err, ErrRunNotFound) {
			hclog.FromContext(ctx).WarnContext(ctx, "prpoller sink: failed to enrich pr event",
				hclog.KeyRunID, ev.RunID, hclog.KeyError, err)
		}
	}
	s.emit(out)
}

// pollerEventTypeToBroker maps github.PollerEventType values onto the
// corresponding broker.BrokerEventType constants. An unknown value
// round-trips as an empty string so downstream observers can detect
// the drift rather than silently converting to a plausible-looking
// event type.
func pollerEventTypeToBroker(t github.PollerEventType) BrokerEventType {
	switch t {
	case github.PREventOpened:
		return EventPROpened
	case github.PREventMerged:
		return EventPRMerged
	case github.PREventClosed:
		return EventPRClosed
	case github.PREventReopened:
		return EventPRReopened
	case github.PREventComment:
		return EventPRCommented
	case github.PREventReview:
		return EventPRReviewed
	case github.PREventStatusCheck:
		return EventPRStatusCheck
	default:
		return ""
	}
}

// toPollerState projects broker.PRState onto the poller's smaller
// view. Separate types keep the github package from importing broker;
// this helper is the only place the mapping lives.
func toPollerState(p PRState) github.PRPersistedState {
	return github.PRPersistedState{
		PRNumber:            p.PRNumber,
		LastState:           github.PRState(p.LastState),
		LastObservedUpdAt:   p.LastObservedUpdAt,
		SeenCommentIDs:      p.SeenCommentIDs,
		SeenReviewIDs:       p.SeenReviewIDs,
		CompletedCheckNames: p.CompletedCheckNames,
	}
}

// fromPollerState lifts the poller's github.PRPersistedState into the
// broker's PRState for persistence. The broker's type carries the
// last PR state as a plain string (via JSON tags) so callers that
// read the row can decode without depending on the github package.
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

// isTerminalState reports whether a task state is one the broker has
// already pruned or intends to prune — Completed, Failed, or Cancelled.
// The poller skips these rows because their worktrees are either gone
// or scheduled for removal.
func isTerminalState(s task.State) bool {
	switch s {
	case task.StateCompleted, task.StateFailed, task.StateCancelled:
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
