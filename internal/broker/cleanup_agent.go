package broker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// Per-phase timeouts for the MergeCleanupAgent's external work. Each
// cleanup phase runs on a context detached from the agent's Run ctx
// (context.WithoutCancel + WithTimeout) so the pipeline's Cleanup —
// which cancels the Run ctx as soon as the broker's main loop exits —
// cannot SIGKILL a `bd`, `gh`, NNTP, or `git worktree remove`
// subprocess mid-call. Same shield rationale as PRAutoOpener's
// per-op timeouts.
//
// cleanupHandleTimeout bounds the entire handleMerge cycle (external
// call + state write + external call + state write + …). The shield
// ensures that if the Run ctx is cancelled mid-handle — e.g. by
// pipeline shutdown landing while a detached bd/gh/NNTP call is still
// in flight — the companion SetMergeCleanupState write still lands on
// a live context. Without this pairing, the external side effect
// would succeed and the state write would fail with context.Canceled,
// causing the next startup to retry an already-mutated phase (the
// bug the persisted-resume contract exists to prevent).
//
// Exposed as vars (not consts) so tests can patch them to very small
// values without waiting real seconds for a timeout to fire. Not part
// of the public API — intentionally lowercase.
var (
	cleanupTicketTimeout    = 30 * time.Second
	cleanupKnowledgeTimeout = 10 * time.Second
	cleanupPostTimeout      = 10 * time.Second
	cleanupWorktreeTimeout  = 60 * time.Second
	cleanupSyncMainTimeout  = 60 * time.Second
	cleanupReportTimeout    = 10 * time.Second
	// Generous: the sum of per-phase external timeouts above is
	// ~170s; the outer bound exists to stop a wedged Dolt write from
	// blocking shutdown indefinitely, not to tighten the per-phase
	// discipline.
	cleanupHandleTimeout = 5 * time.Minute
)

// defaultCleanupRetryInterval is the cadence at which the agent
// rescans for runs stuck in a partial cleanup phase. The Translator
// only emits EventPRMerged on the one-time OPEN -> MERGED arc, so
// once the poller has persisted the merged state, no further event
// source exists to re-drive cleanup after a transient external
// failure (bd/gh offline, NNTP hiccup, locked worktree). The ticker
// plugs that gap: every N it reads RunsNeedingCleanup from the store
// and synthesises an EventPRMerged for each stuck run.
//
// A minute is slow enough to not hammer the store under steady-state
// load (most ticks find nothing to do) and fast enough that an
// operator who fixes the underlying flakiness doesn't wait long for
// the run to make progress. Exposed as a var so tests can patch it to
// milliseconds without waiting real seconds.
var defaultCleanupRetryInterval = 60 * time.Second

// WorktreeReaper is the narrow contract the MergeCleanupAgent uses to
// remove a run's worktree, delete its branch, and (Phase 4) refresh
// the host repository's main branch against origin. The real
// implementation is *worktree.Manager; tests supply a recorder.
//
// Remove is expected to be idempotent in the "already gone" sense —
// calling Remove on a worktree that no longer exists must return the
// same "not a working tree" / branch-missing error shape the agent
// normalises in treatAsRemoved.
//
// SyncMain refreshes the operator's host checkout: it must run from
// the manager's repo root, probe for an `origin` remote, and (when
// configured) `git checkout main` followed by `git pull --ff-only
// origin main`. Implementations short-circuit silently when no
// origin is configured (Honeycomb's documented local-only dev mode);
// every other failure must propagate so the agent's WARN/retry loop
// can surface a real host-repo problem instead of advancing as if
// sync had succeeded.
//
// Defining the contract consumer-side keeps the broker package from
// depending on worktree internals (which already depends on broker
// via the PRAutoOpener guard).
type WorktreeReaper interface {
	Remove(ctx context.Context, branch string) error
	SyncMain(ctx context.Context) error
}

// MergeCleanupAgent runs the four-phase post-merge cleanup, plus a
// final report-and-complete pass:
//
//  1. Ticket closure via the configured TicketCloser.
//  2. Knowledge persistence — ensure the compound stage's result
//     article is durable in honeycomb.<repo>.knowledge.
//  3. Worktree reap — remove the run's worktree and delete its branch.
//  4. Host main sync — fast-forward the operator's main branch
//     against origin so the next pipeline run starts from up-to-date
//     code (no-op when no origin is configured).
//
// After every phase succeeds the agent emits a phase-specific
// BrokerEvent (EventTicketClosed, EventKnowledgePersisted,
// EventWorktreeReaped, EventMainSynced) AND posts an observability
// article to honeycomb.<repo>.pipeline.cleanup so operators can
// follow the cleanup lifecycle without scraping logs. Once Phase 4
// lands, the agent flips state to CleanupStateComplete and emits the
// terminal EventRunComplete.
//
// The agent subscribes to an Observer and fires on every EventPRMerged.
// Progress is persisted via RunStore.SetMergeCleanupState so a broker
// restart resumes from the next unfinished phase rather than redoing
// closed tickets / reposted articles / reaped worktrees / main syncs.
// The agent is safe under a re-emitted EventPRMerged (idempotency
// checkpoint is the stored cleanup state) and under concurrent broker
// writes (the setter is narrow so it cannot clobber PRState or stage
// transitions).
//
// Each phase is advisory in the operator-observability sense: a
// failure logs at WARN, leaves the cleanup state on the last completed
// phase, and lets the next observation retry. The run's pipeline work
// has already shipped — cleanup running for longer than expected is
// noise, not a breakage.
type MergeCleanupAgent struct {
	observer     *Observer
	store        RunStore
	fetcher      NNTPFetcher
	poster       NNTPPoster
	ticketCloser TicketCloser
	worktree     WorktreeReaper
	emit         func(BrokerEvent)
	repo         string

	// retryInterval controls how often Run re-scans for runs stuck
	// in a partial cleanup phase. Zero disables the retry ticker —
	// handy in tests that want to drive the agent solely via observer
	// events, or in deployments where the operator prefers an
	// external cron. Defaults to defaultCleanupRetryInterval.
	retryInterval time.Duration

	// mu guards inFlight below. Each run is handled sequentially by
	// the Run loop already; inFlight exists so a re-emitted merge
	// event while an earlier cleanup is still in progress does not
	// start a parallel run.
	mu       sync.Mutex
	inFlight map[string]bool
}

// MergeCleanupOption configures a MergeCleanupAgent.
type MergeCleanupOption func(*MergeCleanupAgent)

// WithMergeCleanupTicketCloser wires a ticket closer for Phase 1. When
// nil (the default), Phase 1 is skipped — deployments without a ticket
// tracker (or repos where ticket closure is manual) still progress
// through phases 2 and 3.
func WithMergeCleanupTicketCloser(c TicketCloser) MergeCleanupOption {
	return func(a *MergeCleanupAgent) { a.ticketCloser = c }
}

// WithMergeCleanupPoster wires an NNTP poster for Phase 2's
// repost-to-knowledge-newsgroup path. When nil, Phase 2 degrades to
// verification only — it confirms the compound article is fetchable
// and carries a KnowledgeType but will not re-post it if missing from
// the knowledge newsgroup. Most deployments wire the same NNTP client
// the broker uses for stage assignments.
func WithMergeCleanupPoster(p NNTPPoster) MergeCleanupOption {
	return func(a *MergeCleanupAgent) { a.poster = p }
}

// WithMergeCleanupRetryInterval overrides the retry-ticker cadence.
// Zero disables the ticker entirely (handy in unit tests that drive
// the agent via synthetic events); a positive value is the period
// between rescans of RunStore.RunsNeedingCleanup. Production callers
// leave it at the default (defaultCleanupRetryInterval = 60s).
func WithMergeCleanupRetryInterval(d time.Duration) MergeCleanupOption {
	return func(a *MergeCleanupAgent) { a.retryInterval = d }
}

// NewMergeCleanupAgent constructs the agent. observer, store, fetcher,
// worktree, emit, and repo are required; ticketCloser and poster are
// optional and wired via Options. Returns a validation error at
// construction time for any missing required field so the broker can
// fail fast at wiring rather than observe a nil-panic later.
func NewMergeCleanupAgent(
	observer *Observer,
	store RunStore,
	fetcher NNTPFetcher,
	reaper WorktreeReaper,
	emit func(BrokerEvent),
	repo string,
	opts ...MergeCleanupOption,
) (*MergeCleanupAgent, error) {
	switch {
	case observer == nil:
		return nil, errors.New("mergecleanupagent: observer is required")
	case store == nil:
		return nil, errors.New("mergecleanupagent: store is required")
	case fetcher == nil:
		return nil, errors.New("mergecleanupagent: fetcher is required")
	case reaper == nil:
		return nil, errors.New("mergecleanupagent: worktree reaper is required")
	case emit == nil:
		return nil, errors.New("mergecleanupagent: emit callback is required")
	case strings.TrimSpace(repo) == "":
		return nil, errors.New("mergecleanupagent: repo is required")
	}

	a := &MergeCleanupAgent{
		observer:      observer,
		store:         store,
		fetcher:       fetcher,
		worktree:      reaper,
		emit:          emit,
		repo:          repo,
		retryInterval: defaultCleanupRetryInterval,
		inFlight:      make(map[string]bool),
	}
	for _, o := range opts {
		o(a)
	}
	return a, nil
}

// Run consumes observer events until ctx is cancelled or the observer
// channel closes. Every EventPRMerged is processed synchronously in
// this goroutine — the three external calls per phase are cheap
// compared to broker fan-out and serialising avoids racing two
// merge events for the same run (which should not happen, but the
// agent must be robust against a poller re-emission).
//
// A retry ticker runs alongside the event loop, rescanning the store
// for runs stuck in a partial cleanup phase. The Translator only
// emits EventPRMerged on the one-time OPEN -> MERGED arc, so once
// the poller has persisted that snapshot no further observer event
// will fire for the run — even if a downstream phase failed
// transiently. The ticker plugs that gap by synthesising a merge
// event from the persisted RunRecord and re-driving handleMerge; the
// in-flight guard prevents overlap with an observer-driven
// invocation for the same run. Setting retryInterval to zero
// (WithMergeCleanupRetryInterval(0)) disables the ticker entirely.
//
// Returns ctx.Err() on cancellation and nil on channel close.
func (a *MergeCleanupAgent) Run(ctx context.Context) error {
	logger := hclog.FromContext(ctx)
	logger.InfoContext(ctx, "merge cleanup agent starting", "repo", a.repo,
		"retry_interval", a.retryInterval)
	defer logger.InfoContext(ctx, "merge cleanup agent stopped")

	events := a.observer.Events()

	// A nil channel never fires in a select, so a zero retryInterval
	// cleanly disables the ticker branch without a second case-guard.
	var tickC <-chan time.Time
	if a.retryInterval > 0 {
		ticker := time.NewTicker(a.retryInterval)
		defer ticker.Stop()
		tickC = ticker.C
	}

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
			a.handleMerge(ctx, e)
		case <-tickC:
			a.reprocessStuck(ctx)
		}
	}
}

// reprocessStuck lists every run whose merge_cleanup_state is not
// CleanupStateComplete, filters down to the subset whose persisted PR
// is MERGED (the only ones the cleanup contract applies to), and
// re-drives handleMerge for each. This is the retry path the review
// called out as missing: without it, a transient failure at any
// phase would leave the run pinned at that phase forever because the
// Translator never re-emits EventPRMerged for a PR that is already
// merged.
//
// Errors from the store are logged at WARN and swallowed — the next
// tick retries, and a Dolt blip should not tear down the agent's
// event loop. Runs that have never seen a PR (PRState.IsZero()) are
// skipped because there is no merge contract to honour yet; the
// poller cohort will promote them once a PR is observed.
func (a *MergeCleanupAgent) reprocessStuck(ctx context.Context) {
	logger := hclog.FromContext(ctx)
	records, err := a.store.RunsNeedingCleanup(ctx)
	if err != nil {
		logger.WarnContext(ctx, "merge cleanup agent: list stuck runs failed; will retry",
			hclog.KeyError, err)
		return
	}
	for _, r := range records {
		if strings.TrimSpace(r.RunID) == "" {
			// Defensive: the store should never emit empty RunIDs,
			// but a corrupt row must not crash the tick.
			continue
		}
		if r.MergeCleanupState == CleanupStateComplete {
			continue
		}
		// Only runs whose PR has actually merged are within the
		// cleanup contract — skip runs whose PR is still open or
		// was never observed. Using a dedicated constant (the
		// github package's PRStateMerged) keeps the comparison in
		// lockstep with what the translator persists; we store the
		// string form in PRState.LastState so a direct string
		// compare is sufficient.
		if !isPersistedPRMerged(r.PRState) {
			continue
		}
		logger.DebugContext(ctx, "merge cleanup agent: re-driving stuck cleanup",
			hclog.KeyRunID, r.RunID, hclog.KeyTicketID, r.TicketID,
			"cleanup_state", string(r.MergeCleanupState))
		a.handleMerge(ctx, BrokerEvent{
			Type:      EventPRMerged,
			TaskID:    r.RunID,
			RunID:     r.RunID,
			TicketID:  r.TicketID,
			State:     r.State,
			Stage:     r.Stage,
			PRNumber:  r.PRState.PRNumber,
			Timestamp: time.Now(),
		})
	}
}

// isPersistedPRMerged reports whether the run's persisted PR state
// captures the MERGED terminal status. Kept as a package-level helper
// so both the retry loop and any future cleanup-trigger can agree on
// the comparison semantics. The on-disk encoding stores the gh state
// string verbatim (see translator.go fromPollerState), so comparing
// against github.PRStateMerged is authoritative — the github package
// owns the enum and any renaming ripples here automatically.
func isPersistedPRMerged(p PRState) bool {
	return p.LastState == string(github.PRStateMerged)
}

// shouldHandle reports whether the event is a PR-merged event for a
// run we can look up and advance. TaskID presence matters here: a
// merge event without TaskID leaves us with no run record to load,
// so the whole pipeline downstream of the store.Get would run on a
// zero-valued record. TicketID is loaded from the record itself on
// every handle, so its presence on the inbound event is irrelevant
// to this gate.
func (a *MergeCleanupAgent) shouldHandle(e BrokerEvent) bool {
	return e.Type == EventPRMerged && strings.TrimSpace(e.TaskID) != ""
}

// handleMerge drives the state machine for a single run. The function
// is idempotent against repeated EventPRMerged observations: the
// persisted MergeCleanupState is the only fact that determines which
// phase runs next, and a re-emitted event that finds state=Complete
// exits without work.
//
// Each phase advances the persisted marker on success; a failure logs
// at WARN and returns without touching the marker so the next
// observation retries the same phase. This trades strict exactly-once
// semantics for progress under flaky networks / CLIs — the operator
// sees retries in the log rather than a wedged run with no
// diagnostic.
func (a *MergeCleanupAgent) handleMerge(ctx context.Context, e BrokerEvent) {
	// Bind the logger to TaskID up front; TicketID is re-bound after
	// the store.Get below so every per-phase log line carries the
	// record's authoritative ticket id. The inbound event may carry
	// an empty or stale TicketID (retry-tick shape, stale upstream
	// forwarder), so keying the logger on e.TicketID would leak that
	// staleness into the log stream.
	logger := hclog.FromContext(ctx).With(hclog.KeyRunID, e.TaskID)

	// Shield the per-event cycle from Run-ctx cancellation so every
	// external side effect (ticket close, knowledge repost, worktree
	// reap) and its companion SetMergeCleanupState write land as a
	// pair. Pipeline shutdown blocks on the agent's done channel
	// after cancelling Run's ctx, so handleMerge is always allowed
	// to drain; the WithTimeout bound keeps that wait finite if a
	// downstream write (Dolt, NNTP) hangs. Shadowing `ctx` here
	// means every call-site below — Get, SetMergeCleanupState, the
	// per-phase helpers — picks up the shielded ctx without threading
	// a new variable through.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupHandleTimeout)
	defer cancel()

	// In-flight guard: if a prior invocation for the same run is
	// still working through its phases, drop this event rather than
	// stacking a parallel attempt. The next re-emission (or a manual
	// retrigger) picks up from the persisted state.
	a.mu.Lock()
	if a.inFlight[e.TaskID] {
		a.mu.Unlock()
		logger.DebugContext(ctx, "merge cleanup agent: already in flight, skipping")
		return
	}
	a.inFlight[e.TaskID] = true
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		delete(a.inFlight, e.TaskID)
		a.mu.Unlock()
	}()

	record, err := a.store.Get(ctx, e.TaskID)
	if err != nil {
		if errors.Is(err, ErrRunNotFound) {
			logger.DebugContext(ctx, "merge cleanup agent: run not found, skipping")
			return
		}
		logger.WarnContext(ctx, "merge cleanup agent: get run failed", hclog.KeyError, err)
		return
	}
	// Now that we have the authoritative record, attach its TicketID
	// to the logger so every subsequent per-phase line routes with
	// the correct ticket context.
	logger = logger.With(hclog.KeyTicketID, record.TicketID)

	if record.MergeCleanupState == CleanupStateComplete {
		logger.DebugContext(ctx, "merge cleanup agent: already complete, skipping")
		return
	}

	// Terminal-state gate. The cleanup contract only applies once the
	// pipeline has reached a terminal task state (Completed / Failed /
	// Cancelled). A PR can merge while the run is still active — an
	// operator can merge a Review-opened PR before Compound finishes,
	// or the poller can observe OPEN -> MERGED in the same tick the
	// engine is still dispatching — and tearing down the worktree +
	// closing the ticket under an in-flight pipeline would destroy
	// the active stage agent's working directory.
	//
	// Skipping here is safe: the retry ticker re-evaluates every run
	// whose PR is persisted-MERGED on each period (see reprocessStuck),
	// so the cleanup fires naturally once the pipeline eventually
	// reaches a terminal state. No state mutation, no emit — the
	// in-flight guard releases via the deferred delete above and the
	// next tick's invocation picks the run up for free.
	if !isTerminalState(record.State) {
		logger.DebugContext(ctx, "merge cleanup agent: run not terminal yet, deferring cleanup",
			"task_state", string(record.State))
		return
	}

	// Phase 1 — ticket closure.
	if record.MergeCleanupState == CleanupStatePending {
		started := time.Now()
		if err := a.closeTicket(ctx, record.TicketID); err != nil {
			logger.WarnContext(ctx, "merge cleanup agent: close ticket failed; will retry",
				hclog.KeyError, err)
			return
		}
		if err := a.store.SetMergeCleanupState(ctx, e.TaskID, CleanupStateTicketClosed); err != nil {
			logger.WarnContext(ctx, "merge cleanup agent: persist ticket-closed state failed",
				hclog.KeyError, err)
			return
		}
		record.MergeCleanupState = CleanupStateTicketClosed
		logger.InfoContext(ctx, "merge cleanup agent: ticket closed")
		a.reportPhase(ctx, record, "ticket_closed", EventTicketClosed, time.Since(started))
	}

	// Phase 2 — knowledge persistence.
	if record.MergeCleanupState == CleanupStateTicketClosed {
		started := time.Now()
		if err := a.persistKnowledge(ctx, e.TaskID); err != nil {
			logger.WarnContext(ctx, "merge cleanup agent: persist knowledge failed; will retry",
				hclog.KeyError, err)
			return
		}
		if err := a.store.SetMergeCleanupState(ctx, e.TaskID, CleanupStateKnowledgePersisted); err != nil {
			logger.WarnContext(ctx, "merge cleanup agent: persist knowledge-persisted state failed",
				hclog.KeyError, err)
			return
		}
		record.MergeCleanupState = CleanupStateKnowledgePersisted
		logger.InfoContext(ctx, "merge cleanup agent: knowledge persisted")
		a.reportPhase(ctx, record, "knowledge_persisted", EventKnowledgePersisted, time.Since(started))
	}

	// Phase 3 — worktree reap.
	if record.MergeCleanupState == CleanupStateKnowledgePersisted {
		started := time.Now()
		if err := a.reapWorktree(ctx, e.TaskID); err != nil {
			logger.WarnContext(ctx, "merge cleanup agent: reap worktree failed; will retry",
				hclog.KeyError, err)
			return
		}
		if err := a.store.SetMergeCleanupState(ctx, e.TaskID, CleanupStateWorktreeReaped); err != nil {
			logger.WarnContext(ctx, "merge cleanup agent: persist worktree-reaped state failed",
				hclog.KeyError, err)
			return
		}
		record.MergeCleanupState = CleanupStateWorktreeReaped
		logger.InfoContext(ctx, "merge cleanup agent: worktree reaped")
		a.reportPhase(ctx, record, "worktree_reaped", EventWorktreeReaped, time.Since(started))
	}

	// Phase 4 — host repository main sync. Fast-forward the operator's
	// host checkout's main branch against origin so the next pipeline
	// run starts from up-to-date code. SyncMain short-circuits silently
	// when origin isn't configured (Honeycomb's documented local-only
	// dev mode), so this phase is also a no-op for offline development.
	// A real failure (broken git config, non-fast-forward divergence,
	// dirty checkout blocking the checkout) keeps the state pinned at
	// CleanupStateWorktreeReaped so the retry ticker re-drives the
	// sync — matching the same advisory posture phases 1-3 use.
	if record.MergeCleanupState == CleanupStateWorktreeReaped {
		started := time.Now()
		if err := a.syncMain(ctx); err != nil {
			logger.WarnContext(ctx, "merge cleanup agent: sync main failed; will retry",
				hclog.KeyError, err)
			return
		}
		if err := a.store.SetMergeCleanupState(ctx, e.TaskID, CleanupStateMainSynced); err != nil {
			logger.WarnContext(ctx, "merge cleanup agent: persist main-synced state failed",
				hclog.KeyError, err)
			return
		}
		record.MergeCleanupState = CleanupStateMainSynced
		logger.InfoContext(ctx, "merge cleanup agent: host main synced")
		a.reportPhase(ctx, record, "main_synced", EventMainSynced, time.Since(started))
	}

	// Phase 5 — flip the persisted state to Complete and emit
	// EventRunComplete. The actual cleanup side effects all landed in
	// Phases 1-4; this final transition exists so the persisted marker
	// matches the operator-visible "cleanup done" signal.
	if record.MergeCleanupState == CleanupStateMainSynced {
		if err := a.store.SetMergeCleanupState(ctx, e.TaskID, CleanupStateComplete); err != nil {
			logger.WarnContext(ctx, "merge cleanup agent: persist complete state failed",
				hclog.KeyError, err)
			return
		}
		record.MergeCleanupState = CleanupStateComplete
		logger.InfoContext(ctx, "merge cleanup agent: cleanup complete")
	}

	// Emit EventRunComplete exactly once per run. The state check
	// above ensures we got here because this invocation was the one
	// that flipped state to Complete; a re-emission with state
	// already Complete returned early above.
	//
	// Fill TicketID/State/Stage from the loaded record rather than
	// the inbound event: the retry ticker synthesises EventPRMerged
	// values carrying only TaskID, and any observer that forwarded
	// the event from upstream may have a stale State/Stage. The
	// store-backed record is the authoritative snapshot taken at
	// handle time, so downstream consumers get correct context even
	// on retry-driven completions.
	a.emit(BrokerEvent{
		Type:      EventRunComplete,
		TaskID:    e.TaskID,
		RunID:     e.TaskID,
		TicketID:  record.TicketID,
		State:     record.State,
		Stage:     record.Stage,
		Timestamp: time.Now(),
	})
}

// reportPhase emits a per-phase BrokerEvent and posts an observability
// article into honeycomb.<repo>.pipeline.cleanup. Both side effects are
// advisory: the in-process emit is non-blocking via the Observer's
// dropping channel, and an NNTP failure logs at WARN without blocking
// further phases — the persisted CleanupState already records that the
// phase landed.
//
// Idempotency on retry: the article uses a deterministic Message-ID
// derived from (runID, phase) so a re-driven cleanup that re-enters
// the same phase block (e.g. because a transient failure pinned the
// run mid-phase across an agent restart) will not double-post into the
// cleanup newsgroup. A poster-side existence probe via the fetcher
// short-circuits when the article is already present. With no poster
// wired, the NNTP step is skipped entirely; the event still emits.
func (a *MergeCleanupAgent) reportPhase(
	ctx context.Context,
	record RunRecord,
	phase string,
	evType BrokerEventType,
	duration time.Duration,
) {
	logger := hclog.FromContext(ctx).With(
		hclog.KeyRunID, record.RunID,
		hclog.KeyTicketID, record.TicketID,
		"cleanup_phase", phase,
	)

	// Always emit the in-process event. Cheap, non-blocking, and the
	// primary signal a TUI / EventsLog consumer subscribes to.
	a.emit(BrokerEvent{
		Type:            evType,
		TaskID:          record.RunID,
		RunID:           record.RunID,
		TicketID:        record.TicketID,
		State:           record.State,
		Stage:           record.Stage,
		CleanupPhase:    phase,
		CleanupDuration: duration,
		Timestamp:       time.Now(),
	})

	// Post NNTP article when a poster is wired. Skip silently otherwise —
	// the persisted CleanupState already carries the durable record.
	if a.poster == nil {
		return
	}

	msgID := cleanupReportMessageID(record.RunID, phase)
	if msgID == "" {
		// Defensive: runID is non-empty (shouldHandle), phase is a
		// hard-coded constant from handleMerge. An empty Message-ID
		// would be a programming error rather than a runtime input
		// problem; surface it in the WARN log and skip the post.
		logger.WarnContext(ctx, "merge cleanup agent: empty cleanup-report Message-ID; skipping post")
		return
	}

	// Existence probe: if a prior cleanup attempt posted this report
	// but the next-state SetMergeCleanupState write failed, the retry
	// re-enters the phase block and would otherwise duplicate the
	// report. A successful Fetch on the deterministic Message-ID proves
	// the prior post landed; advance without re-posting.
	probeCtx, cancelProbe := context.WithTimeout(context.WithoutCancel(ctx), cleanupReportTimeout)
	if _, err := a.fetcher.Fetch(probeCtx, msgID); err == nil {
		cancelProbe()
		logger.DebugContext(ctx, "merge cleanup agent: cleanup report already posted; skipping",
			"message_id", msgID)
		return
	}
	cancelProbe()

	subject := fmt.Sprintf("Cleanup phase %s: run %s", phase, record.RunID)
	body := fmt.Sprintf(
		"PHASE: %s\nRUN: %s\nTICKET: %s\nDURATION_MS: %d\n\n"+
			"Post-merge cleanup phase completed.\n",
		phase, record.RunID, ticketIDOrPlaceholder(record.TicketID), duration.Milliseconds(),
	)
	article := protocol.Article{
		From:       fmt.Sprintf("merge-cleanup-agent@%s", protocol.MessageIDDomain),
		Newsgroups: cleanupNewsgroup(a.repo),
		Subject:    subject,
		MessageID:  msgID,
		Date:       time.Now().Format(time.RFC1123Z),
		Stage:      protocol.StageCleanup,
		RunID:      record.RunID,
		TicketID:   ticketIDOrPlaceholder(record.TicketID),
		Status:     protocol.StatusComplete,
		Repo:       a.repo,
		Body:       body,
	}
	formatted, err := protocol.FormatArticle(article)
	if err != nil {
		logger.WarnContext(ctx, "merge cleanup agent: format cleanup report failed",
			"message_id", msgID, hclog.KeyError, err)
		return
	}
	postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), cleanupReportTimeout)
	defer cancelPost()
	if _, err := a.poster.Post(postCtx, formatted); err != nil {
		logger.WarnContext(ctx, "merge cleanup agent: post cleanup report failed",
			"message_id", msgID, hclog.KeyError, err)
		return
	}
	logger.DebugContext(ctx, "merge cleanup agent: posted cleanup report",
		"message_id", msgID, "duration_ms", duration.Milliseconds())
}

// cleanupNewsgroup returns the observability newsgroup for cleanup
// reports. The MergeCleanupAgent posts one article per phase here so
// an operator reading the newsgroup can reconstruct the cleanup
// lifecycle of any run without scraping logs.
//
// The body delegates to protocol.Newsgroup(repo, StageCleanup) so the
// agent's emitted Newsgroups header and the pipeline-bootstrap
// provisioning path (cmd/hc/pipeline.go::pipelineNewsgroups) compute
// the identical string from a single source of truth — drift between
// the two would silently shift POSTs to a never-provisioned group.
func cleanupNewsgroup(repo string) string {
	return protocol.Newsgroup(repo, protocol.StageCleanup)
}

// ticketIDOrPlaceholder fills in a synthetic placeholder when a run
// record carries no ticket id (e.g. operator-initiated runs that
// bypassed a tracker). FormatArticle requires a non-empty
// X-Honeycomb-Ticket header, so an empty TicketID would otherwise
// drop the cleanup report entirely. The placeholder is safe — the
// cleanup newsgroup is observability-only, no consumer routes on
// ticket id.
func ticketIDOrPlaceholder(ticketID string) string {
	if strings.TrimSpace(ticketID) == "" {
		return "none"
	}
	return ticketID
}

// syncMain runs the WorktreeReaper's host-main fast-forward inside a
// detached, time-bounded ctx so a Run-ctx cancellation mid-call cannot
// SIGKILL the underlying `git checkout` / `git pull` subprocesses and
// leave the operator's main checkout in a half-state. Matches the same
// shield posture closeTicket / persistKnowledge / reapWorktree use.
func (a *MergeCleanupAgent) syncMain(ctx context.Context) error {
	callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupSyncMainTimeout)
	defer cancel()
	if err := a.worktree.SyncMain(callCtx); err != nil {
		return fmt.Errorf("sync main: %w", err)
	}
	return nil
}

// cleanupReportMessageID returns the deterministic Message-ID used for
// a run's per-phase cleanup observability article. Derived from a
// SHA-256 of (runID, phase) so the same inputs always yield the same
// Message-ID — the idempotency key reportPhase relies on to detect a
// prior post that landed on the substrate but whose companion
// SetMergeCleanupState write did not.
//
// An empty runID or phase returns an empty string so callers can
// surface the misconfiguration rather than emit a wildcard
// Message-ID; the cleanup newsgroup is intended to be a clean,
// per-phase audit trail and a wildcard would poison it.
//
// Using a SHA-256 truncated to 16 hex characters keeps the Message-ID
// short while preserving enough entropy that a (runID, phase)
// collision is astronomically unlikely. The fixed prefix
// "cleanup-report-" makes substrate-side audits ("which articles are
// cleanup reports?") trivial via a simple prefix match.
func cleanupReportMessageID(runID, phase string) string {
	if strings.TrimSpace(runID) == "" || strings.TrimSpace(phase) == "" {
		return ""
	}
	h := sha256.Sum256([]byte(runID + "\x00" + phase))
	return fmt.Sprintf("<cleanup-report-%s@%s>", hex.EncodeToString(h[:8]), protocol.MessageIDDomain)
}

// closeTicket runs the TicketCloser against the run's ticket id. The
// context is detached from the Run ctx (with a bounded timeout) so a
// shutdown mid-close cannot SIGKILL the bd / gh child process and
// leave the ticket half-closed. A nil TicketCloser skips the phase —
// deployments without a ticket tracker just advance through to
// Phase 2.
//
// Trimming the ticket id before dispatch mirrors the empty-id guard
// in beads.Client.Close / github.Client.Close: a whitespace-only id
// is a wiring bug, not something to paper over by treating the phase
// as complete. Returning an error here surfaces the misconfiguration
// in the WARN log.
func (a *MergeCleanupAgent) closeTicket(ctx context.Context, ticketID string) error {
	if a.ticketCloser == nil {
		return nil
	}
	ticketID = strings.TrimSpace(ticketID)
	if ticketID == "" {
		return errors.New("ticket id is empty")
	}
	callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTicketTimeout)
	defer cancel()
	return a.ticketCloser.Close(callCtx, ticketID)
}

// persistKnowledge ensures the compound stage's result article is
// durable in the repo's knowledge newsgroup. The check is:
//
//  1. Look up the most recent successful compound stage dispatch via
//     StageHistory. Runs that rerouted past compound (or that have no
//     successful compound dispatch yet) produce an empty message-id;
//     the phase short-circuits on success rather than blocking
//     cleanup.
//  2. Fetch the article. An NNTP miss (article expired, fetcher
//     misconfigured) is logged at DEBUG and skipped — the pipeline's
//     already shipped.
//  3. Inspect the article's KnowledgeType and Newsgroups headers. An
//     empty KnowledgeType means the compound agent did not classify
//     the output; nothing to persist.
//  4. If the article already lists the knowledge newsgroup in its
//     Newsgroups header, we are done. Otherwise, re-post the body
//     into the knowledge newsgroup (when a poster is wired), using a
//     fresh Message-ID and threading the original as In-Reply-To.
//
// Errors from step (1) or step (4) are returned so the phase retries
// on the next observation. Errors from step (2) are swallowed — the
// NNTP substrate is advisory, not the source of record for the
// compound stage's code changes.
func (a *MergeCleanupAgent) persistKnowledge(ctx context.Context, runID string) error {
	records, err := a.store.StageHistory(ctx, runID)
	if err != nil {
		return fmt.Errorf("stage history: %w", err)
	}
	var msgID string
	for _, r := range records {
		if r.Stage != protocol.StageCompound {
			continue
		}
		if r.ExitCode != 0 {
			continue
		}
		if strings.TrimSpace(r.ResultMessageID) == "" {
			continue
		}
		msgID = r.ResultMessageID
		break
	}
	if msgID == "" {
		// No compound article to persist — advance without work.
		return nil
	}

	fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupKnowledgeTimeout)
	defer cancel()
	art, err := a.fetcher.Fetch(fetchCtx, msgID)
	if err != nil {
		// Advisory: a missing compound article (expired, substrate
		// moved) should not wedge cleanup. Log at DEBUG and proceed.
		hclog.FromContext(ctx).DebugContext(ctx,
			"merge cleanup agent: fetch compound article failed; skipping knowledge persist",
			"message_id", msgID, hclog.KeyError, err)
		return nil
	}
	if strings.TrimSpace(art.KnowledgeType) == "" {
		return nil
	}

	knowledgeNG := protocol.KnowledgeNewsgroup(a.repo)
	// Article.Newsgroups is a comma-separated list per RFC 3977; a
	// substring check is fine because valid newsgroup names cannot
	// appear inside another by accident (dots are separators, so
	// "honeycomb.foo.knowledge" cannot be a prefix of any valid
	// fully-qualified group name other than itself or one suffixed
	// with another segment). For defence-in-depth we also split on
	// comma to avoid a partial-match false positive if the wire
	// format ever grows whitespace padding that a literal Contains
	// would miss.
	for group := range strings.SplitSeq(art.Newsgroups, ",") {
		if strings.TrimSpace(group) == knowledgeNG {
			return nil
		}
	}

	if a.poster == nil {
		// Verification-only mode: we found a knowledge-typed article
		// not in the knowledge newsgroup but have no way to repost.
		// Log once at INFO so the operator sees the gap; do NOT fail
		// the phase (the run already shipped).
		hclog.FromContext(ctx).InfoContext(ctx,
			"merge cleanup agent: knowledge article not in knowledge newsgroup and no poster wired; skipping repost",
			"message_id", msgID, "knowledge_type", art.KnowledgeType)
		return nil
	}

	// Idempotency guard for the post-success / state-write-failure
	// window. If a previous attempt posted the repost article but then
	// failed to persist CleanupStateKnowledgePersisted (Dolt hiccup,
	// ctx cancel landing between the two calls), the next retry would
	// otherwise post a SECOND copy with a fresh Message-ID — the
	// duplicate-post bug the persisted-resume contract is supposed to
	// prevent.
	//
	// The fix is a deterministic Message-ID derived from (runID,
	// original compound msgID) so we can probe NNTP for the existence
	// of our own prior repost before posting. A successful fetch on
	// the deterministic ID proves the earlier attempt landed the side
	// effect; we advance without re-posting. A fetch miss (any error)
	// means either we have never posted or the substrate lost the
	// article — in both cases we post once under the deterministic ID
	// so the next retry can see it.
	repostMsgID := knowledgeRepostMessageID(runID, msgID)
	if repostMsgID == "" {
		// Defensive: should never happen — runID is guarded by
		// shouldHandle and msgID is non-empty here — but a wildcard
		// Message-ID would poison the repost stream, so surface the
		// misconfiguration as an error rather than fall through.
		return errors.New("derive repost message-id: empty input")
	}
	existsCtx, cancelExists := context.WithTimeout(context.WithoutCancel(ctx), cleanupKnowledgeTimeout)
	_, existsErr := a.fetcher.Fetch(existsCtx, repostMsgID)
	cancelExists()
	if existsErr == nil {
		// Repost article is already in the substrate under our
		// deterministic Message-ID — a prior attempt posted but the
		// subsequent SetMergeCleanupState write did not land. Advance
		// without re-posting.
		hclog.FromContext(ctx).DebugContext(ctx,
			"merge cleanup agent: repost article already present; skipping re-post",
			"message_id", repostMsgID, "original_message_id", msgID)
		return nil
	}

	reposted := art
	reposted.Newsgroups = knowledgeNG
	reposted.MessageID = repostMsgID
	// Stamp a fresh wall-clock Date header — the original article's
	// Date belongs to the original post; this copy is a new message
	// in the knowledge newsgroup with its own arrival time. FormatArticle
	// requires a non-empty Date so this also satisfies the validation
	// check there.
	reposted.Date = time.Now().Format(time.RFC1123Z)
	// Preserve the threading chain so readers can trace the repost
	// back to the compound article.
	reposted.InReplyTo = msgID
	if strings.TrimSpace(reposted.References) == "" {
		reposted.References = msgID
	} else {
		reposted.References = reposted.References + " " + msgID
	}
	formatted, err := protocol.FormatArticle(reposted)
	if err != nil {
		return fmt.Errorf("format repost article: %w", err)
	}
	postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), cleanupPostTimeout)
	defer cancelPost()
	if _, err := a.poster.Post(postCtx, formatted); err != nil {
		return fmt.Errorf("post repost article: %w", err)
	}
	return nil
}

// reapWorktree removes the run's worktree and deletes its branch. A
// worktree that's already gone (operator ran `hc worktree gc`
// manually, or a prior cleanup attempt succeeded at Remove but failed
// before SetMergeCleanupState landed) is treated as success so the
// phase doesn't wedge on the happy post-state.
func (a *MergeCleanupAgent) reapWorktree(ctx context.Context, runID string) error {
	branch := branchForRun(runID)
	if branch == "" {
		// Should not happen — runID is required by shouldHandle — but
		// guard anyway so a typo upstream surfaces as an error, not a
		// wildcard `git worktree remove`.
		return errors.New("empty run id")
	}
	callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupWorktreeTimeout)
	defer cancel()
	if err := a.worktree.Remove(callCtx, branch); err != nil {
		if treatAsRemoved(err) {
			return nil
		}
		// Wrap with the branch and run being reaped so the operator
		// can triage which cleanup target failed from the WARN log
		// alone (handleMerge logs errors without additional context,
		// and the retry-tick log shape mirrors it). The raw reaper
		// error typically already names the branch but not the
		// broker's run id, which is what the operator needs to
		// correlate with the pipeline state.
		return fmt.Errorf("reap worktree %s (run %s): %w", branch, runID, err)
	}
	return nil
}

// knowledgeRepostMessageID returns the deterministic Message-ID used
// for a run's repost of the compound article into the knowledge
// newsgroup. Derived from a SHA-256 of (runID, originalMsgID) so the
// same inputs always yield the same Message-ID — the idempotency key
// Phase 2 relies on to detect a prior repost that landed on the
// substrate but whose companion SetMergeCleanupState write did not.
//
// An empty runID or originalMsgID returns an empty string so callers
// can surface the misconfiguration rather than emit a wildcard
// Message-ID; both inputs are required by the cleanup contract
// (shouldHandle guarantees runID, and the Phase-2 caller only invokes
// this helper after confirming a non-empty compound msgID from
// StageHistory).
//
// Using a SHA-256 truncated to 16 hex characters keeps the Message-ID
// short while preserving enough entropy that a (runID, msgID)
// collision is astronomically unlikely. The fixed prefix makes
// substrate-side audits ("which articles are knowledge reposts?")
// trivial via a simple Grep on Message-ID.
func knowledgeRepostMessageID(runID, originalMsgID string) string {
	if strings.TrimSpace(runID) == "" || strings.TrimSpace(originalMsgID) == "" {
		return ""
	}
	h := sha256.Sum256([]byte(runID + "\x00" + originalMsgID))
	return fmt.Sprintf("<knowledge-repost-%s@%s>", hex.EncodeToString(h[:8]), protocol.MessageIDDomain)
}

// treatAsRemoved reports whether a worktree.Manager.Remove error
// indicates the target is already gone — matching the specific stderr
// shapes `git worktree remove` and `git branch -D` emit when their
// target is missing. The match is deliberately narrow:
//
//   - "is not a working tree" is git worktree remove's fatal for a
//     missing path (`fatal: '<path>' is not a working tree`).
//   - "error: branch '...' not found" is git branch -D's stderr when
//     the branch is absent.
//
// Broader phrases like "not found" alone, "no such file or directory",
// or "not a git repository" are avoided because they can also be
// emitted for wiring bugs (repo root misconfigured, upstream `git`
// invoked against the wrong cwd) where silently marking cleanup
// complete would mask a real failure.
func treatAsRemoved(err error) bool {
	if err == nil {
		return false
	}
	lowered := strings.ToLower(err.Error())
	return worktreeTargetMissing(lowered) || branchTargetMissing(lowered)
}

// worktreeTargetMissing matches the stderr `git worktree remove`
// emits when the target path is not tracked as a worktree.
func worktreeTargetMissing(lowered string) bool {
	return strings.Contains(lowered, "is not a working tree")
}

// branchTargetMissing matches the stderr `git branch -D` emits when
// the branch is absent: `error: branch '<name>' not found.`. Both
// marker substrings must be present so a generic "not found" in some
// other stderr path doesn't slip through.
func branchTargetMissing(lowered string) bool {
	return strings.Contains(lowered, "error: branch '") &&
		strings.Contains(lowered, "' not found")
}
