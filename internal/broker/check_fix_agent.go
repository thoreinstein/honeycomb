package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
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

// Per-external-call timeout shields. Each external call the agent
// makes during handleEvent is wrapped in a context derived from
// context.WithoutCancel(ctx) plus one of these timeouts so the
// pipeline's Cleanup — which cancels the agent's Run ctx the moment
// the broker's main loop exits — cannot SIGKILL an in-flight bd /
// claude-CLI subprocess. Same convention prautoopener.go uses; see
// the comment at prautoopener.go:271 for the rationale.
const (
	checkFixTriagerTimeout = 3 * time.Minute
	checkFixFixerTimeout   = 20 * time.Minute
	checkFixTicketsTimeout = 30 * time.Second
)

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
// RunID is the Honeycomb pipeline run identifier (the local run that
// owns the worktree, e.g. "run-68757951"). It is opaque to GitHub and
// used by the agent for cross-referencing logs / state.
//
// ActionsRunID is the GitHub Actions workflow run identifier parsed
// from the failing check's DetailsURL (e.g. "1234567890"). It is the
// id an operator would paste into `gh run view <id>` and the only id
// that resolves to the failing-job logs. The two ids are NOT
// interchangeable — rendering the Honeycomb RunID where the Actions
// id is expected misleads operators investigating a failure. Empty
// when the DetailsURL is not a recognised Actions run (the agent's
// non-Actions DEFER path constructs requests without this field).
//
// FailedLogs is the sanitised + tail-truncated output of `gh run
// view --log-failed` (see github.SanitizeFailedJobLogs). The agent
// treats it as the primary triage signal — without the actual error
// stanza the LLM cannot tell a real bug from a flake.
type CheckFixTriageRequest struct {
	RunID        string
	ActionsRunID string
	TicketID     string
	PRNumber     int
	Branch       string
	CheckName    string
	Conclusion   string
	DetailsURL   string
	FailedLogs   string
}

// CheckFixVerdict is the triager's decision for one CI failure.
// Exactly one of FixPrompt / DeferTitle is populated, matching the
// Action:
//
//   - Action=APPLY: FixPrompt must be non-empty.
//   - Action=DEFER: DeferTitle must be non-empty; DeferBody optional.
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
//
// The body renders BOTH run identifiers separately when available:
// the GitHub Actions run id is the one an operator pastes into
// `gh run view`, while the Honeycomb run id ties the failure back
// to the local pipeline state. Conflating them — as an earlier
// version did — sends operators to a non-existent workflow run.
func (DeferCheckFixTriager) TriageCheckFailure(_ context.Context, req CheckFixTriageRequest) (CheckFixVerdict, error) {
	title := fmt.Sprintf("CI: %s failed on PR #%d", req.CheckName, req.PRNumber)
	var body strings.Builder
	body.WriteString("## Context\n\n")
	actionsRef := strings.TrimSpace(req.ActionsRunID)
	if actionsRef == "" {
		// No Actions run id is normal for the non-Actions URL DEFER
		// path (handled inline by the agent, not via this triager) and
		// for any future caller that constructs a request without
		// parsing the URL. Render explicitly rather than falling back
		// to a misleading id.
		actionsRef = "<unknown>"
	}
	fmt.Fprintf(&body, "Check `%s` reported `%s` on PR #%d (Actions run `%s`, Honeycomb run `%s`).\n\n",
		req.CheckName, req.Conclusion, req.PRNumber, actionsRef, req.RunID)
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
// the same way PRCommentsAgent is — no direct broker coupling.
//
// Loop bound: PRState.CheckFixIterations[checkName] tracks how many
// remediation attempts have been made for a given check across the
// run's lifetime. Once a check name has consumed
// defaultMaxCheckFixIterations attempts, further terminal-failure
// events for the same name are dropped with an INFO log. The counter
// is persistent (RunStore-backed) so a perpetually-broken CI step
// cannot recover budget by bouncing the broker, and re-emission of
// the same event for the same conclusion is naturally suppressed by
// the translator's CompletedCheckNames dedup — the only events that
// cross our threshold are FRESH terminal transitions (CI re-ran the
// check; it failed again). Each such re-run consumes one slot of
// budget, so the advertised "3 attempts per check" budget covers
// three end-to-end fix-and-rerun cycles.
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
// Failure mode: any handler error emits a diagnostic log and leaves
// the persistent counter untouched for that event so the next poller
// tick picks up the same event and retries naturally. Same posture
// as PRCommentsAgent.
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

// handleEvent runs the per-event pipeline:
//
//  1. fetch run record + reject if PR is in a terminal state
//  2. enforce per-check retry budget via PRState.CheckFixIterations
//  3. parse Actions run id from DetailsURL — DEFER if unrecognised
//  4. fetch failed-job logs — retry on gh failure
//  5. triage via CheckFixTriager
//  6. dispatch APPLY / DEFER / DROP via dispatch helpers
//  7. on success, bump CheckFixIterations
//
// Every failure path logs and returns without bumping
// CheckFixIterations so a transient failure (network blip, LLM
// timeout) retries on the next poller tick. There is no in-memory
// "processed" gate: each fresh terminal-conclusion transition
// emitted by the translator legitimately consumes one slot of the
// per-check budget, and the persistent counter is the only thing
// that bounds total attempts. Re-emission of the same event in a
// single poll cycle is suppressed upstream by the translator's
// CompletedCheckNames dedup, which keeps the agent from being
// spammed with duplicate work.
func (a *PRCheckFixAgent) handleEvent(ctx context.Context, e BrokerEvent) {
	logger := hclog.FromContext(ctx).With(
		hclog.KeyRunID, e.TaskID, hclog.KeyTicketID, e.TicketID,
		"event", string(e.Type),
		"check_name", e.PRCheckName,
		"conclusion", e.PRCheckConclusion,
	)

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
	// nowhere to land. The translator should not re-emit the same
	// terminal-check event after the PR's lifecycle moves to merged/
	// closed (CompletedCheckNames is persisted), so this gate is a
	// belt-and-braces guard that costs us nothing.
	if isTerminalPRState(record.PRState.LastState) {
		logger.InfoContext(ctx, "pr check-fix: skipping terminal pr",
			"pr_number", record.PRState.PRNumber,
			"last_state", strings.ToLower(strings.TrimSpace(record.PRState.LastState)),
		)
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
		// A transient gh failure should retry on the next poller
		// tick. The translator's CompletedCheckNames dedup prevents
		// the same conclusion from re-firing; a true CI re-run will
		// produce a fresh transition the agent picks up naturally.
		return
	}

	branch := branchForRun(record.RunID)
	prNumber := e.PRNumber
	if prNumber == 0 {
		prNumber = record.PRState.PRNumber
	}
	req := CheckFixTriageRequest{
		RunID:        record.RunID,
		ActionsRunID: runID,
		TicketID:     record.TicketID,
		PRNumber:     prNumber,
		Branch:       branch,
		CheckName:    e.PRCheckName,
		Conclusion:   e.PRCheckConclusion,
		DetailsURL:   e.PRCheckDetailsURL,
		FailedLogs:   logsBody,
	}

	// Empty failed-job logs are gh's documented "no failed jobs"
	// signal — the run finished, but no individual job was in a
	// failed state by the time we asked for the body (a re-run
	// between the poll and our fetch is the canonical case). Without
	// the failure stanza the triager has no remediation context, so
	// we DEFER straight away rather than burn an LLM call on an
	// empty body. The persistent counter is bumped on success so a
	// degenerate "always empty" body cannot loop indefinitely; the
	// translator's CompletedCheckNames dedup keeps a single poll
	// cycle from re-emitting the same conclusion.
	if strings.TrimSpace(req.FailedLogs) == "" {
		logger.InfoContext(ctx, "pr check-fix: failed-job logs were empty; deferring",
			"actions_run_id", runID,
		)
		a.deferEmptyLogs(ctx, record, e, req)
		return
	}

	// Detach from the Run ctx so cleanup can't SIGKILL an in-flight
	// LLM call. See prautoopener.go for the convention.
	triagerCtx, cancelTriager := context.WithTimeout(context.WithoutCancel(ctx), checkFixTriagerTimeout)
	verdict, err := a.triager.TriageCheckFailure(triagerCtx, req)
	cancelTriager()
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
		// A bump failure is observable but not retried inline: the
		// dispatch above already produced its side effect (commit,
		// follow-up ticket). The next translator emission for the same
		// check (i.e. another CI re-run) would pick up the unbumped
		// counter and reattempt — that mirrors PRCommentsAgent's
		// bumpIteration posture.
	}
}

// deferEmptyLogs files a follow-up ticket when GetFailedJobLogs
// returned ("", nil) — gh's documented "no failed jobs" signal. The
// remediation context is the empty payload, so the triager has
// nothing useful to act on; we synthesize a DEFER verdict whose
// title pins the check name and whose body explains why no logs
// were available, then bump the persistent counter so the per-check
// budget bounds how many follow-up tickets the agent will file for
// a degenerate "always empty" body. Mirrors deferUnrecognisedURL's
// posture: no triager call, no fixer call, just the ticket + bump.
func (a *PRCheckFixAgent) deferEmptyLogs(ctx context.Context, record RunRecord, e BrokerEvent, req CheckFixTriageRequest) {
	logger := hclog.FromContext(ctx)
	v := CheckFixVerdict{
		Action:     TriageDefer,
		Reason:     "gh returned no failed-job logs; nothing to triage",
		DeferTitle: fmt.Sprintf("CI: %s failed on PR #%d (no log payload)", e.PRCheckName, req.PRNumber),
		DeferBody: fmt.Sprintf(
			"Check `%s` reported `%s` on PR #%d but `gh run view --log-failed` returned no payload. "+
				"This usually means CI re-ran the workflow between the poll and our fetch and the latest run has no failed jobs. "+
				"Investigate manually if the failure persists.\n\nDetails: %s",
			e.PRCheckName, e.PRCheckConclusion, req.PRNumber, e.PRCheckDetailsURL),
	}
	if err := a.handleDefer(ctx, req, v); err != nil {
		logger.WarnContext(ctx, "pr check-fix: defer (empty logs) failed; will retry on next tick",
			hclog.KeyError, err)
		return
	}
	if err := a.bumpCheckIteration(ctx, record, e.PRCheckName); err != nil {
		logger.WarnContext(ctx, "pr check-fix: persist iteration bump failed",
			hclog.KeyError, err)
	}
}

// deferUnrecognisedURL files a follow-up ticket when the
// status-check event's DetailsURL doesn't look like a GitHub Actions
// run. Without a run id we can't pull logs, so the only useful
// signal we can hand the operator is the check name + conclusion +
// URL; everything else is best left to whoever opens the ticket.
//
// CheckFixIterations is bumped on success so the persistent budget
// caps how many follow-up tickets the agent will file for the same
// non-Actions URL — three tickets across the run's lifetime, matching
// the APPLY budget. The translator's CompletedCheckNames dedup
// already prevents a single poll cycle from re-emitting the same
// terminal-conclusion event, so this gate is the cross-cycle bound.
func (a *PRCheckFixAgent) deferUnrecognisedURL(ctx context.Context, record RunRecord, e BrokerEvent) {
	logger := hclog.FromContext(ctx)
	prNumber := e.PRNumber
	if prNumber == 0 {
		prNumber = record.PRState.PRNumber
	}
	// ActionsRunID is intentionally left empty here: the dispatch path
	// reached this branch precisely because ParseActionsRunID failed
	// on the DetailsURL, so there is no Actions run id to render. The
	// custom DeferBody below explains the situation; downstream
	// renderers that consult ActionsRunID must tolerate the empty
	// string rather than fall back to the Honeycomb run id.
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
	// Detach from the Run ctx so cleanup can't SIGKILL an in-flight
	// claude-CLI subprocess mid-fix. See prautoopener.go.
	fixerCtx, cancelFixer := context.WithTimeout(context.WithoutCancel(ctx), checkFixFixerTimeout)
	defer cancelFixer()
	result, err := a.fixer.Fix(fixerCtx, CodeFixRequest{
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
	// Detach from the Run ctx so cleanup can't SIGKILL an in-flight
	// bd-create subprocess. This is the original error path:
	// "tickets create: beads create: context canceled" was a
	// shutdown-time race against an unshielded ctx. See prautoopener.go.
	ticketsCtx, cancelTickets := context.WithTimeout(context.WithoutCancel(ctx), checkFixTicketsTimeout)
	id, err := a.tickets.Create(ticketsCtx, TicketCreateRequest{
		Title:    v.DeferTitle,
		Body:     v.DeferBody,
		Labels:   v.DeferLabels,
		ParentID: req.TicketID,
	})
	cancelTickets()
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
// increment via the narrow store setter BumpCheckIteration. Mirrors
// PRCommentsAgent.bumpIteration's posture: the setter performs an
// atomic increment whose lost-update protection is provided by the
// store implementation (single-statement JSON_SET combined with a
// process-local per-key mutex in DoltStore), so callers don't need to
// do read-modify-write. It rewrites only the check_fix_iterations
// JSON path while preserving every other PRState key (and
// merge_cleanup_state) by construction, eliminating the clobber risk
// the previous Get→mutate→Upsert path had against concurrent poller
// Upserts.
//
// The record argument is retained for the call signature's run-id
// lookup but its in-memory CheckFixIterations are no longer mutated
// here; callers that need the post-bump count must re-Get from the
// store.
func (a *PRCheckFixAgent) bumpCheckIteration(ctx context.Context, record RunRecord, checkName string) error {
	if err := a.store.BumpCheckIteration(ctx, record.RunID, checkName); err != nil {
		return fmt.Errorf("bump check iteration: %w", err)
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
