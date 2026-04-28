package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// defaultMaxCheckFixIterations caps how many automated fix attempts
// the PRCheckFixAgent will issue against a single check name across
// the run's lifetime. Three is the smallest value that lets the
// agent recover from a "two-step" failure (apply fix → CI catches a
// new regression introduced by the fix → second attempt resolves it)
// while still bounding a perpetually-broken CI step from burning
// unbounded subagent invocations. Exposed as a var (not const) so
// tests can lower it without replicating the guard logic.
var defaultMaxCheckFixIterations = 3

// terminalFailureConclusions enumerates the
// PRStatusCheck.Conclusion values the PRCheckFixAgent treats as
// remediable failures. SUCCESS / SKIPPED / NEUTRAL / STALE are
// intentionally excluded — none of those indicate a code defect the
// agent could fix. CANCELLED is also excluded because a cancel is
// almost always operator-driven (rerun, branch deleted) and trying
// to "fix" it would just re-burn LLM budget on a transient state.
//
// Strings match gh's `statusCheckRollup.conclusion` field verbatim
// (uppercased) so the agent can compare against
// PRCheckConclusion values from the github package without an
// internal enum.
var terminalFailureConclusions = map[string]struct{}{
	string(github.PRCheckFailure):        {},
	string(github.PRCheckTimedOut):       {},
	string(github.PRCheckActionRequired): {},
}

// CheckFixTriageRequest is the bundle of context the PRCheckFixAgent
// hands to a CheckFixTriager when classifying a CI failure. The
// triager wraps an LLM in production; tests pass a fake whose
// TriageCheckFailure returns deterministic verdicts.
//
// FailedLogs is the sanitised + tail-truncated output of `gh run
// view --log-failed` (see github.SanitizeFailedJobLogs). The agent
// treats it as the primary triage signal — without the actual error
// stanza the LLM cannot tell a real bug from a flake.
type CheckFixTriageRequest struct {
	RunID      string
	TicketID   string
	PRNumber   int
	Branch     string
	CheckName  string
	Conclusion string
	DetailsURL string
	FailedLogs string
}

// CheckFixVerdict is the triager's decision for one CI failure.
// Exactly one of FixPrompt / DeferTitle is populated, matching the
// Action:
//
//   - Action=APPLY: FixPrompt must be non-empty.
//   - Action=DEFER: DeferTitle must be non-empty; ReplyBody optional.
//   - Action=DROP:  no payload — the agent records the check as seen
//     and takes no further action.
//
// Reason is a human-readable justification persisted in the audit
// log so operators can inspect why the LLM chose its branch.
type CheckFixVerdict struct {
	Action      TriageAction
	Reason      string
	FixPrompt   string
	DeferTitle  string
	DeferBody   string
	DeferLabels []string
}

// CheckFixTriager classifies a single CI failure and drafts the
// remediating prompt or follow-up ticket. The interface stays
// per-failure (not batched) because terminal-failure events arrive
// one-at-a-time off the poller — coalescing would only help if the
// poller ever fired multiple fresh failures in a single tick, which
// the translator's per-check-name dedup makes unlikely.
//
// Implementations must return a verdict whose Action is one of
// TriageApply / TriageDefer / TriageDrop. TriageReply is rejected at
// the dispatch boundary because there is no in-thread reply target
// for a status-check event (it carries no comment ID).
type CheckFixTriager interface {
	TriageCheckFailure(ctx context.Context, req CheckFixTriageRequest) (CheckFixVerdict, error)
}

// DeferCheckFixTriager is the conservative fallback implementation
// of CheckFixTriager: every failure produces a DEFER verdict whose
// DeferTitle / DeferBody summarise the failing check. Used when no
// LLM is configured (greenfield deployments) and as the per-call
// fallback when an LLM-backed triager errors out — keeping the
// agent able to file a follow-up ticket rather than silently
// dropping the failure on the floor.
type DeferCheckFixTriager struct{}

// TriageCheckFailure produces a DEFER verdict with a title that
// pins the check name (so an operator scanning the issue tracker
// can see at a glance which CI step failed) and a body excerpting
// the tail of the failing-job logs (the actionable failure stanza).
func (DeferCheckFixTriager) TriageCheckFailure(_ context.Context, req CheckFixTriageRequest) (CheckFixVerdict, error) {
	title := fmt.Sprintf("CI: %s failed on PR #%d", req.CheckName, req.PRNumber)
	var body strings.Builder
	body.WriteString("## Context\n\n")
	fmt.Fprintf(&body, "Check `%s` reported `%s` on PR #%d (run `%s`).\n\n",
		req.CheckName, req.Conclusion, req.PRNumber, req.RunID)
	if strings.TrimSpace(req.DetailsURL) != "" {
		fmt.Fprintf(&body, "Details: %s\n\n", req.DetailsURL)
	}
	if strings.TrimSpace(req.FailedLogs) != "" {
		body.WriteString("## Failure tail\n\n```\n")
		body.WriteString(req.FailedLogs)
		body.WriteString("\n```\n")
	}
	return CheckFixVerdict{
		Action:     TriageDefer,
		Reason:     "no LLM triager configured; defaulting to DEFER",
		DeferTitle: title,
		DeferBody:  body.String(),
	}, nil
}

// FailedJobLogsFetcher is the narrow contract the PRCheckFixAgent
// needs to retrieve failed-job logs for a GitHub Actions run. Kept
// consumer-side so tests don't need a real gh binary; production
// callers pass *github.Client (which satisfies it via
// GetFailedJobLogs).
type FailedJobLogsFetcher interface {
	GetFailedJobLogs(ctx context.Context, runID string) (string, error)
}

// PRCheckFixAgent listens for pr_status_check events that report a
// terminal failure conclusion, fetches the failed-job logs from
// GitHub Actions, triages them via an LLM, and (on APPLY) dispatches
// a CodeFixer to apply a remediating commit. Wired via an Observer
// the same way PRCommentsAgent is — no direct broker coupling — and
// idempotent per (runID, checkName): a retry budget tracked in
// PRState.CheckFixIterations bounds how many fix attempts the agent
// will make before deferring.
//
// Concurrency: when a *KeyedLocker is wired (via WithCheckFixLocker),
// the agent serialises its CodeFixer.Fix calls on the run ID against
// any other agent that shares the same locker — typically
// PRCommentsAgent's batch flush. Without serialisation, two agents
// modifying the same worktree in parallel would race
// SubagentCodeFixer's `git status --porcelain` invariant: one
// agent's mid-flight edits would look like a dirty worktree to the
// other.
//
// Failure mode: any handler error emits a diagnostic log, and the
// dedup map is NOT updated for that pair so the next poller tick
// picks up the same event and retries naturally. Same posture as
// PRCommentsAgent.
type PRCheckFixAgent struct {
	observer *Observer
	store    RunStore
	logs     FailedJobLogsFetcher
	triager  CheckFixTriager
	tickets  TicketCreator
	fixer    CodeFixer
	emit     func(BrokerEvent)
	locker   *KeyedLocker

	repo string

	// maxIterations is the per-check ceiling on automated fix
	// attempts. Defaults to defaultMaxCheckFixIterations.
	maxIterations int

	// processed tracks (runID, checkName) pairs the agent has
	// already handled this lifetime. A restart resets this; the
	// persistent CheckFixIterations counter is the cross-restart
	// loop guard.
	mu        sync.Mutex
	processed map[string]bool
}

// PRCheckFixAgentOption configures a PRCheckFixAgent.
type PRCheckFixAgentOption func(*PRCheckFixAgent)

// WithCheckFixMaxIterations overrides the per-check fix-attempt
// ceiling. Values below 1 are coerced to 1 so the agent is always
// willing to make at least one attempt — setting it to 0 would
// disable the agent entirely, which is what omitting the wiring is
// for.
func WithCheckFixMaxIterations(n int) PRCheckFixAgentOption {
	return func(a *PRCheckFixAgent) {
		if n < 1 {
			n = 1
		}
		a.maxIterations = n
	}
}

// WithCheckFixLocker installs the *KeyedLocker the agent uses to
// serialise its CodeFixer.Fix calls per RunID. Production callers
// share the same *KeyedLocker between PRCommentsAgent and
// PRCheckFixAgent so the two agents cannot interleave commits in
// the same worktree. A nil locker disables serialisation; tests
// that drive a single agent inline can omit the option.
func WithCheckFixLocker(lk *KeyedLocker) PRCheckFixAgentOption {
	return func(a *PRCheckFixAgent) {
		a.locker = lk
	}
}

// NewPRCheckFixAgent wires the agent. observer / store / logs /
// triager / tickets / fixer / emit / repo are all required —
// silent-nil degradation in any slot would surface as the wrong
// failure mode at runtime (e.g. no triager → infinite DEFERs).
// Rejecting nil at construction surfaces the misconfiguration at
// setup rather than on the first real event.
func NewPRCheckFixAgent(
	observer *Observer,
	store RunStore,
	logs FailedJobLogsFetcher,
	triager CheckFixTriager,
	tickets TicketCreator,
	fixer CodeFixer,
	emit func(BrokerEvent),
	repo string,
	opts ...PRCheckFixAgentOption,
) (*PRCheckFixAgent, error) {
	switch {
	case observer == nil:
		return nil, errors.New("prcheckfix: observer is required")
	case store == nil:
		return nil, errors.New("prcheckfix: store is required")
	case logs == nil:
		return nil, errors.New("prcheckfix: logs fetcher is required")
	case triager == nil:
		return nil, errors.New("prcheckfix: triager is required")
	case tickets == nil:
		return nil, errors.New("prcheckfix: tickets is required")
	case fixer == nil:
		return nil, errors.New("prcheckfix: fixer is required")
	case emit == nil:
		return nil, errors.New("prcheckfix: emit callback is required")
	case strings.TrimSpace(repo) == "":
		return nil, errors.New("prcheckfix: repo is required")
	}
	a := &PRCheckFixAgent{
		observer:      observer,
		store:         store,
		logs:          logs,
		triager:       triager,
		tickets:       tickets,
		fixer:         fixer,
		emit:          emit,
		repo:          repo,
		maxIterations: defaultMaxCheckFixIterations,
		processed:     make(map[string]bool),
	}
	for _, o := range opts {
		o(a)
	}
	return a, nil
}

// Run consumes observer events until ctx is cancelled or the channel
// closes. Events are handled synchronously — each triage invocation
// is on the order of a single LLM call, so serialising keeps the
// agent's worktree-mutating branch from two concurrent events racing
// each other into a dirty tree. Returns ctx.Err() on cancellation
// and nil on channel close.
func (a *PRCheckFixAgent) Run(ctx context.Context) error {
	logger := hclog.FromContext(ctx)
	logger.InfoContext(ctx, "pr check-fix agent starting",
		"repo", a.repo,
		"max_iterations", a.maxIterations,
	)
	defer logger.InfoContext(ctx, "pr check-fix agent stopped")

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

// shouldHandle filters to status-check events whose conclusion is in
// the terminalFailureConclusions set. SUCCESS / SKIPPED / NEUTRAL /
// STALE / CANCELLED drop out; anything else (a future gh constant
// the agent doesn't know about) is also dropped because firing a
// fix attempt against an unrecognised conclusion is strictly worse
// than waiting for an explicit allowlist update.
func (a *PRCheckFixAgent) shouldHandle(e BrokerEvent) bool {
	if e.Type != EventPRStatusCheck {
		return false
	}
	if strings.TrimSpace(e.TaskID) == "" {
		return false
	}
	if strings.TrimSpace(e.PRCheckName) == "" {
		return false
	}
	conclusion := strings.ToUpper(strings.TrimSpace(e.PRCheckConclusion))
	if conclusion == "" {
		return false
	}
	_, ok := terminalFailureConclusions[conclusion]
	return ok
}

// checkFixDedupKey combines runID + checkName into the in-memory
// dedup key used by `processed`. The "#" separator is unambiguous
// because run IDs and check names are GitHub-controlled identifiers
// in practice; even if a check name contains "#" the worst case is
// two different checks sharing a key (the budget would still cap
// at maxIterations across both).
func checkFixDedupKey(runID, checkName string) string {
	return runID + "#" + checkName
}

// handleEvent runs the per-event pipeline:
//
//  1. dedup check (in-memory and persistent budget)
//  2. fetch run record + reject if PR is in a terminal state
//  3. parse Actions run id from DetailsURL — DEFER if unrecognised
//  4. fetch failed-job logs — DEFER on gh failure
//  5. triage via CheckFixTriager
//  6. dispatch APPLY / DEFER / DROP via dispatch helpers
//  7. on success, bump CheckFixIterations and mark processed
//
// Every failure path logs and returns; the per-event dedup map is
// updated only on successful handling so a transient failure
// (network blip, LLM timeout) retries on the next poller tick.
func (a *PRCheckFixAgent) handleEvent(ctx context.Context, e BrokerEvent) {
	logger := hclog.FromContext(ctx).With(
		hclog.KeyRunID, e.TaskID, hclog.KeyTicketID, e.TicketID,
		"event", string(e.Type),
		"check_name", e.PRCheckName,
		"conclusion", e.PRCheckConclusion,
	)

	key := checkFixDedupKey(e.TaskID, e.PRCheckName)
	a.mu.Lock()
	alreadyProcessed := a.processed[key]
	a.mu.Unlock()
	if alreadyProcessed {
		logger.DebugContext(ctx, "pr check-fix: already processed this lifetime")
		return
	}

	record, err := a.store.Get(ctx, e.TaskID)
	if err != nil {
		if errors.Is(err, ErrRunNotFound) {
			logger.DebugContext(ctx, "pr check-fix: run not found, skipping")
			return
		}
		logger.WarnContext(ctx, "pr check-fix: fetch run record failed", hclog.KeyError, err)
		return
	}

	// Skip events on PRs in terminal states — the worktree may have
	// been reaped by MergeCleanupAgent and a fix commit would have
	// nowhere to land. Mark processed so the next poller tick does
	// not re-fire the same event.
	if isTerminalPRState(record.PRState.LastState) {
		logger.InfoContext(ctx, "pr check-fix: skipping terminal pr",
			"pr_number", record.PRState.PRNumber,
			"last_state", strings.ToLower(strings.TrimSpace(record.PRState.LastState)),
		)
		a.mu.Lock()
		a.processed[key] = true
		a.mu.Unlock()
		return
	}

	// Loop guard: once a check name has consumed its retry budget,
	// further failure events are dropped with an INFO log so an
	// operator scanning the audit trail can see the cap fired. The
	// counter persists across restarts via PRState.CheckFixIterations
	// so a perpetually-broken CI step cannot recover budget by
	// bouncing the broker.
	already := record.PRState.CheckFixIterations[e.PRCheckName]
	if already >= a.maxIterations {
		logger.InfoContext(ctx, "pr check-fix: loop guard reached, skipping",
			"iterations", already, "max", a.maxIterations)
		a.mu.Lock()
		a.processed[key] = true
		a.mu.Unlock()
		return
	}

	// Parse the Actions run id from the DetailsURL. A non-Actions
	// URL (legacy commit-status pointing at Travis/Jenkins/etc.) or
	// a malformed one DEFERs because no log payload can be retrieved
	// without a run id — the triager has nothing to work with.
	runID, ok := github.ParseActionsRunID(e.PRCheckDetailsURL)
	if !ok {
		logger.InfoContext(ctx, "pr check-fix: details url is not a github actions run; deferring",
			"details_url", e.PRCheckDetailsURL)
		a.deferUnrecognisedURL(ctx, record, e)
		return
	}

	logsCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	logsBody, err := a.logs.GetFailedJobLogs(logsCtx, runID)
	cancel()
	if err != nil {
		logger.WarnContext(ctx, "pr check-fix: failed to fetch job logs; will retry on next tick",
			hclog.KeyError, err)
		// Do NOT mark processed — a transient gh failure should
		// retry naturally on the next poller tick. The translator's
		// dedup keeps us from re-emitting the same terminal-check
		// event, but the next tick's diff against the persisted set
		// will re-evaluate the conclusion.
		return
	}

	branch := branchForRun(record.RunID)
	req := CheckFixTriageRequest{
		RunID:      record.RunID,
		TicketID:   record.TicketID,
		PRNumber:   e.PRNumber,
		Branch:     branch,
		CheckName:  e.PRCheckName,
		Conclusion: e.PRCheckConclusion,
		DetailsURL: e.PRCheckDetailsURL,
		FailedLogs: logsBody,
	}
	if req.PRNumber == 0 {
		req.PRNumber = record.PRState.PRNumber
	}

	verdict, err := a.triager.TriageCheckFailure(ctx, req)
	if err != nil {
		logger.WarnContext(ctx, "pr check-fix: triager failed; will retry on next tick",
			hclog.KeyError, err)
		return
	}

	logger.InfoContext(ctx, "pr check-fix: triage verdict",
		"action", string(verdict.Action),
		"reason", verdict.Reason,
	)
	a.emitEvent(e, EventTriageVerdict, func(ev *BrokerEvent) {
		ev.TriageAction = string(verdict.Action)
		ev.Reason = truncate(verdict.Reason, 200)
	})

	// Dispatch the verdict. On success, bump the per-check counter
	// and mark processed; on failure, leave both untouched so the
	// next tick retries.
	switch verdict.Action {
	case TriageApply:
		if err := a.handleApply(ctx, req, verdict); err != nil {
			logger.WarnContext(ctx, "pr check-fix: apply failed; will retry on next tick",
				hclog.KeyError, err)
			a.emitEvent(e, EventDispatchFailed, func(ev *BrokerEvent) {
				ev.Action = strings.ToLower(string(TriageApply))
				ev.Error = truncate(err.Error(), 200)
				ev.Recoverable = true
			})
			return
		}
	case TriageDefer:
		if err := a.handleDefer(ctx, req, verdict); err != nil {
			logger.WarnContext(ctx, "pr check-fix: defer failed; will retry on next tick",
				hclog.KeyError, err)
			a.emitEvent(e, EventDispatchFailed, func(ev *BrokerEvent) {
				ev.Action = strings.ToLower(string(TriageDefer))
				ev.Error = truncate(err.Error(), 200)
				ev.Recoverable = true
			})
			return
		}
	case TriageDrop:
		// DROP is a deliberate no-op (transient flake, infra blip).
		// Marking processed + bumping the counter records that we
		// considered the failure so a poller re-emit doesn't re-bill
		// the LLM. Surface as EventTriageDropped for parity with the
		// comment-agent's dropped-verdict event.
		a.emitEvent(e, EventTriageDropped, func(ev *BrokerEvent) {
			ev.Reason = truncate(verdict.Reason, 200)
		})
	default:
		// REPLY (or a future enum value the agent doesn't know about)
		// is invalid for a check failure — there's no in-thread reply
		// target. Treat as DEFER + log so the verdict isn't silently
		// dropped, but do bump the counter so a degenerate triager
		// can't pin the agent on a single check.
		logger.WarnContext(ctx, "pr check-fix: unsupported triage action; coercing to DEFER",
			"action", string(verdict.Action))
		coerced := verdict
		coerced.Action = TriageDefer
		if strings.TrimSpace(coerced.DeferTitle) == "" {
			coerced.DeferTitle = fmt.Sprintf("CI: %s failed on PR #%d", e.PRCheckName, req.PRNumber)
		}
		if err := a.handleDefer(ctx, req, coerced); err != nil {
			logger.WarnContext(ctx, "pr check-fix: coerced defer failed",
				hclog.KeyError, err)
			return
		}
	}

	if err := a.bumpCheckIteration(ctx, record, e.PRCheckName); err != nil {
		logger.WarnContext(ctx, "pr check-fix: persist iteration bump failed",
			hclog.KeyError, err)
		// Leaving `processed` flipped means a restart could re-fire
		// once before the persisted budget catches up; that's the
		// same posture as PRCommentsAgent's bumpIteration.
	}
	a.mu.Lock()
	a.processed[key] = true
	a.mu.Unlock()
}

// deferUnrecognisedURL files a follow-up ticket when the
// status-check event's DetailsURL doesn't look like a GitHub Actions
// run. Without a run id we can't pull logs, so the only useful
// signal we can hand the operator is the check name + conclusion +
// URL; everything else is best left to whoever opens the ticket.
//
// Iteration is bumped + processed flipped on success so a poller
// re-emit doesn't keep filing duplicate tickets for the same
// unrecognisable URL on every tick.
func (a *PRCheckFixAgent) deferUnrecognisedURL(ctx context.Context, record RunRecord, e BrokerEvent) {
	logger := hclog.FromContext(ctx)
	prNumber := e.PRNumber
	if prNumber == 0 {
		prNumber = record.PRState.PRNumber
	}
	req := CheckFixTriageRequest{
		RunID:      record.RunID,
		TicketID:   record.TicketID,
		PRNumber:   prNumber,
		Branch:     branchForRun(record.RunID),
		CheckName:  e.PRCheckName,
		Conclusion: e.PRCheckConclusion,
		DetailsURL: e.PRCheckDetailsURL,
	}
	v := CheckFixVerdict{
		Action:     TriageDefer,
		Reason:     "details URL did not match a GitHub Actions run pattern; cannot fetch logs",
		DeferTitle: fmt.Sprintf("CI: %s failed on PR #%d (non-Actions URL)", e.PRCheckName, prNumber),
		DeferBody: fmt.Sprintf("Check `%s` reported `%s` on PR #%d but the details URL is not a GitHub Actions run:\n\n  %s\n\nThe agent cannot fetch failed-job logs without an Actions run id. Investigate manually.",
			e.PRCheckName, e.PRCheckConclusion, prNumber, e.PRCheckDetailsURL),
	}
	if err := a.handleDefer(ctx, req, v); err != nil {
		logger.WarnContext(ctx, "pr check-fix: defer (non-actions url) failed; will retry on next tick",
			hclog.KeyError, err)
		return
	}
	if err := a.bumpCheckIteration(ctx, record, e.PRCheckName); err != nil {
		logger.WarnContext(ctx, "pr check-fix: persist iteration bump failed",
			hclog.KeyError, err)
	}
	a.mu.Lock()
	a.processed[checkFixDedupKey(e.TaskID, e.PRCheckName)] = true
	a.mu.Unlock()
}

// handleApply hands the verdict's FixPrompt to the configured
// CodeFixer and emits dispatch-success on commit. The apply path
// holds the per-RunID lock for the full duration of the fix +
// commit + push so a parallel PRCommentsAgent flush on the same
// run cannot interleave its own commit into the worktree.
func (a *PRCheckFixAgent) handleApply(ctx context.Context, req CheckFixTriageRequest, v CheckFixVerdict) error {
	if strings.TrimSpace(v.FixPrompt) == "" {
		return errors.New("apply: triager returned empty fix prompt")
	}
	if a.locker != nil {
		a.locker.Lock(req.RunID)
		defer a.locker.Unlock(req.RunID)
	}
	result, err := a.fixer.Fix(ctx, CodeFixRequest{
		RunID:    req.RunID,
		TicketID: req.TicketID,
		Branch:   req.Branch,
		Fixes: []FixContext{
			{
				CommentID: "check:" + req.CheckName,
				FixPrompt: a.buildApplyPrompt(req, v),
			},
		},
	})
	if err != nil {
		return fmt.Errorf("fixer: %w", err)
	}
	a.emitEvent(BrokerEvent{
		TaskID:   req.RunID,
		RunID:    req.RunID,
		TicketID: req.TicketID,
		PRNumber: req.PRNumber,
	}, EventDispatchSucceeded, func(ev *BrokerEvent) {
		ev.Action = strings.ToLower(string(TriageApply))
		ev.ArtifactRef = result.CommitSHA
	})
	return nil
}

// buildApplyPrompt composes the prompt the CodeFixer's runner
// receives for a CI failure. The triager's FixPrompt is the
// authoritative instruction; we prepend a one-line header naming
// the failing check so the runner's prompt-construction layer
// (e.g. claudeCodeFixRunner's batch path) doesn't need to special-
// case "apply a CI fix" vs. "apply a review comment".
func (a *PRCheckFixAgent) buildApplyPrompt(req CheckFixTriageRequest, v CheckFixVerdict) string {
	body := strings.TrimSpace(v.FixPrompt)
	header := fmt.Sprintf("CI check %q failed (%s). %s",
		req.CheckName, req.Conclusion, body)
	return header
}

// handleDefer files a follow-up ticket via the configured
// TicketCreator and emits dispatch-success with the new ticket id.
// The PR comment thread doesn't apply here (status-check events
// carry no comment ID), so unlike the comment-agent's defer path
// we don't post an in-thread acknowledgement.
func (a *PRCheckFixAgent) handleDefer(ctx context.Context, req CheckFixTriageRequest, v CheckFixVerdict) error {
	if strings.TrimSpace(v.DeferTitle) == "" {
		return errors.New("defer: triager returned empty title")
	}
	id, err := a.tickets.Create(ctx, TicketCreateRequest{
		Title:    v.DeferTitle,
		Body:     v.DeferBody,
		Labels:   v.DeferLabels,
		ParentID: req.TicketID,
	})
	if err != nil {
		return fmt.Errorf("tickets create: %w", err)
	}
	a.emitEvent(BrokerEvent{
		TaskID:   req.RunID,
		RunID:    req.RunID,
		TicketID: req.TicketID,
		PRNumber: req.PRNumber,
	}, EventDispatchSucceeded, func(ev *BrokerEvent) {
		ev.Action = strings.ToLower(string(TriageDefer))
		ev.ArtifactRef = id
	})
	return nil
}

// bumpCheckIteration persists the CheckFixIterations counter
// increment via a read-modify-write Upsert. Mirrors
// PRCommentsAgent.bumpIteration's posture: a fresh Get so concurrent
// poller writes don't clobber each other, and the counter is
// initialised lazily on first bump.
func (a *PRCheckFixAgent) bumpCheckIteration(ctx context.Context, record RunRecord, checkName string) error {
	fresh, err := a.store.Get(ctx, record.RunID)
	if err != nil {
		return fmt.Errorf("bump check iteration: get: %w", err)
	}
	if fresh.PRState.CheckFixIterations == nil {
		fresh.PRState.CheckFixIterations = make(map[string]int)
	}
	fresh.PRState.CheckFixIterations[checkName]++
	fresh.UpdatedAt = time.Now()
	if err := a.store.Upsert(ctx, fresh); err != nil {
		return fmt.Errorf("bump check iteration: upsert: %w", err)
	}
	return nil
}

// emitEvent fires a BrokerEvent with the common envelope populated
// from base. Mirrors PRCommentsAgent.emitEvent so the two agents
// produce the same shape on the observer stream.
func (a *PRCheckFixAgent) emitEvent(base BrokerEvent, etype BrokerEventType, mutator func(*BrokerEvent)) {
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
