package broker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeCheckFixTriager returns canned verdicts keyed by check name,
// falling back to a default verdict when the name is unknown.
// Invocations are captured for assertion.
type fakeCheckFixTriager struct {
	mu       sync.Mutex
	verdicts map[string]CheckFixVerdict
	defaultV CheckFixVerdict
	err      error
	requests []CheckFixTriageRequest
}

func (f *fakeCheckFixTriager) TriageCheckFailure(_ context.Context, req CheckFixTriageRequest) (CheckFixVerdict, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, req)
	if f.err != nil {
		return CheckFixVerdict{}, f.err
	}
	if v, ok := f.verdicts[req.CheckName]; ok {
		return v, nil
	}
	return f.defaultV, nil
}

// fakeFailedJobLogsFetcher returns canned log payloads keyed by run
// id. An empty body matches the gh "no failed jobs" no-op.
type fakeFailedJobLogsFetcher struct {
	mu     sync.Mutex
	bodies map[string]string
	err    error
	calls  []string
}

func (f *fakeFailedJobLogsFetcher) GetFailedJobLogs(_ context.Context, runID string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, runID)
	if f.err != nil {
		return "", f.err
	}
	return f.bodies[runID], nil
}

// newCheckFixAgentForTest wires a PRCheckFixAgent + its dependencies
// against a shared *commentAgentRunStore so tests can pre-seed
// records and inspect persisted CheckFixIterations after dispatch.
type checkFixAgentDeps struct {
	store    *commentAgentRunStore
	logs     *fakeFailedJobLogsFetcher
	triager  *fakeCheckFixTriager
	fixer    *fakeFixer
	tickets  *fakeTicketCreator
	observer *Observer
	emits    []BrokerEvent
	mu       sync.Mutex
}

func (d *checkFixAgentDeps) emit(e BrokerEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.emits = append(d.emits, e)
}

func (d *checkFixAgentDeps) emitsByType(t BrokerEventType) []BrokerEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]BrokerEvent, 0)
	for _, e := range d.emits {
		if e.Type == t {
			out = append(out, e)
		}
	}
	return out
}

func newCheckFixAgentForTest(t *testing.T, opts ...PRCheckFixAgentOption) (*PRCheckFixAgent, *checkFixAgentDeps) {
	t.Helper()
	deps := &checkFixAgentDeps{
		store:    newCommentAgentRunStore(),
		logs:     &fakeFailedJobLogsFetcher{bodies: map[string]string{}},
		triager:  &fakeCheckFixTriager{verdicts: map[string]CheckFixVerdict{}},
		fixer:    &fakeFixer{},
		tickets:  &fakeTicketCreator{},
		observer: NewObserver(64),
	}
	agent, err := NewPRCheckFixAgent(
		deps.observer,
		deps.store,
		deps.logs,
		deps.triager,
		deps.tickets,
		deps.fixer,
		deps.emit,
		"my-repo",
		opts...,
	)
	require.NoError(t, err)
	return agent, deps
}

// failureEvent builds a minimal EventPRStatusCheck the agent would
// see from the translator. Tests override fields per case.
func failureEvent(runID, checkName, conclusion, detailsURL string) BrokerEvent {
	return BrokerEvent{
		Type:              EventPRStatusCheck,
		TaskID:            runID,
		RunID:             runID,
		TicketID:          "ticket-1",
		PRNumber:          7,
		PRURL:             "https://github.com/owner/repo/pull/7",
		PRCheckName:       checkName,
		PRCheckConclusion: conclusion,
		PRCheckDetailsURL: detailsURL,
		Timestamp:         time.Now(),
	}
}

// TestPRCheckFixAgent_ShouldHandle pins the gating contract — the
// agent must only react to terminal failure conclusions on
// non-empty status-check events. SUCCESS, in-flight, mismatched
// types, and empty-name events all fall through.
func TestPRCheckFixAgent_ShouldHandle(t *testing.T) {
	agent, _ := newCheckFixAgentForTest(t)

	cases := []struct {
		name string
		e    BrokerEvent
		want bool
	}{
		{
			name: "failure conclusion handled",
			e:    failureEvent("run-1", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123"),
			want: true,
		},
		{
			name: "timed out conclusion handled",
			e:    failureEvent("run-1", "build", "TIMED_OUT", "https://github.com/owner/repo/actions/runs/123"),
			want: true,
		},
		{
			name: "action_required conclusion handled",
			e:    failureEvent("run-1", "build", "ACTION_REQUIRED", "https://github.com/owner/repo/actions/runs/123"),
			want: true,
		},
		{
			name: "success ignored",
			e:    failureEvent("run-1", "build", "SUCCESS", "https://github.com/owner/repo/actions/runs/123"),
			want: false,
		},
		{
			name: "skipped ignored",
			e:    failureEvent("run-1", "build", "SKIPPED", "https://github.com/owner/repo/actions/runs/123"),
			want: false,
		},
		{
			name: "cancelled ignored",
			e:    failureEvent("run-1", "build", "CANCELLED", "https://github.com/owner/repo/actions/runs/123"),
			want: false,
		},
		{
			name: "empty conclusion ignored",
			e:    failureEvent("run-1", "build", "", "https://github.com/owner/repo/actions/runs/123"),
			want: false,
		},
		{
			name: "empty check name ignored",
			e:    failureEvent("run-1", "", "FAILURE", "https://github.com/owner/repo/actions/runs/123"),
			want: false,
		},
		{
			name: "empty run id ignored",
			e:    failureEvent("", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123"),
			want: false,
		},
		{
			name: "non-status-check event ignored",
			e: func() BrokerEvent {
				e := failureEvent("run-1", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
				e.Type = EventPRCommented
				return e
			}(),
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, agent.shouldHandle(tc.e))
		})
	}
}

// seedRun pre-populates the run store with a record holding a
// known PR number + iteration map so tests can verify the loop
// guard's read-side and the bump's write-side.
func seedRun(t *testing.T, deps *checkFixAgentDeps, runID string, iters map[string]int) {
	t.Helper()
	deps.store.Upsert(t.Context(), RunRecord{ //nolint:errcheck // test fake never errors here
		RunID:    runID,
		TicketID: "ticket-1",
		PRState: PRState{
			PRNumber:           7,
			LastState:          "open",
			CheckFixIterations: iters,
		},
	})
}

// TestPRCheckFixAgent_ApplyHappyPath confirms the full APPLY arc:
// the triager returns a fix prompt, the fixer is invoked with the
// reflected RunID + branch, and the persisted CheckFixIterations
// is bumped.
func TestPRCheckFixAgent_ApplyHappyPath(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)
	deps.logs.bodies["123"] = "FAIL: assertion failed at line 42"
	deps.triager.verdicts["build"] = CheckFixVerdict{
		Action:    TriageApply,
		Reason:    "missing nil check",
		FixPrompt: "Add a nil guard before dereferencing config.Endpoint.",
	}
	deps.fixer.result = CodeFixResult{CommitSHA: "abcdef0"}

	e := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e)

	require.Len(t, deps.fixer.calls, 1, "fixer must be invoked exactly once")
	got := deps.fixer.calls[0]
	assert.Equal(t, "run-abc", got.RunID)
	assert.Equal(t, branchForRun("run-abc"), got.Branch)
	require.Len(t, got.Fixes, 1)
	assert.Contains(t, got.Fixes[0].FixPrompt, "Add a nil guard")
	assert.Contains(t, got.Fixes[0].FixPrompt, "build",
		"prompt header must mention the failing check name so the runner sees the context")

	rec, err := deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	assert.Equal(t, 1, rec.PRState.CheckFixIterations["build"],
		"successful APPLY must bump CheckFixIterations")

	// EventDispatchSucceeded with the commit SHA must surface for the
	// Events Log.
	successes := deps.emitsByType(EventDispatchSucceeded)
	require.Len(t, successes, 1)
	assert.Equal(t, "abcdef0", successes[0].ArtifactRef)
	assert.Equal(t, "apply", successes[0].Action)
}

// TestPRCheckFixAgent_PropagatesActionsRunIDToTriager is the
// regression test for the run-id confusion bug an earlier review
// flagged: the agent must parse the GitHub Actions run id out of
// PRCheckDetailsURL and surface it in the triage request as
// ActionsRunID — distinct from the Honeycomb run id (req.RunID),
// which is the local pipeline identifier. The fake triager captures
// the request so we can assert both fields independently.
//
// Honeycomb run id and Actions run id are deliberately set to
// different shapes ("run-honeycomb-1" vs "987654321") so a future
// regression that renames one slot to the other still fails this
// assertion.
func TestPRCheckFixAgent_PropagatesActionsRunIDToTriager(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-honeycomb-1", nil)
	deps.logs.bodies["987654321"] = "FAIL: assertion failed at line 42"
	deps.triager.verdicts["build"] = CheckFixVerdict{
		Action: TriageDrop,
		Reason: "transient flake; covered by separate ticket",
	}

	e := failureEvent("run-honeycomb-1", "build", "FAILURE",
		"https://github.com/owner/repo/actions/runs/987654321")
	agent.handleEvent(t.Context(), e)

	require.Len(t, deps.triager.requests, 1)
	got := deps.triager.requests[0]
	assert.Equal(t, "run-honeycomb-1", got.RunID,
		"RunID must hold the Honeycomb pipeline run id (the local identifier)")
	assert.Equal(t, "987654321", got.ActionsRunID,
		"ActionsRunID must hold the GitHub Actions run id parsed from PRCheckDetailsURL")
	assert.NotEqual(t, got.RunID, got.ActionsRunID,
		"the two run-id slots must remain distinct so downstream renderers don't conflate them")
	require.Len(t, deps.logs.calls, 1)
	assert.Equal(t, "987654321", deps.logs.calls[0],
		"GetFailedJobLogs must receive the Actions run id, not the Honeycomb run id")
}

// TestPRCheckFixAgent_DeferRoutesToTickets confirms the DEFER arc:
// no fixer call, a follow-up ticket is filed, and the iteration
// counter is bumped.
func TestPRCheckFixAgent_DeferRoutesToTickets(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)
	deps.logs.bodies["123"] = "panic: recovering test"
	deps.triager.verdicts["flaky-e2e"] = CheckFixVerdict{
		Action:     TriageDefer,
		Reason:     "looks like a flaky e2e",
		DeferTitle: "Investigate flaky e2e test on PR #7",
		DeferBody:  "context body",
		DeferLabels: []string{
			"flaky", "ci",
		},
	}
	deps.tickets.returnID = "bd-99"

	e := failureEvent("run-abc", "flaky-e2e", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e)

	assert.Empty(t, deps.fixer.calls, "DEFER must not invoke the fixer")
	require.Len(t, deps.tickets.calls, 1)
	assert.Equal(t, "Investigate flaky e2e test on PR #7", deps.tickets.calls[0].Title)
	assert.Equal(t, []string{"flaky", "ci"}, deps.tickets.calls[0].Labels)
	assert.Equal(t, "ticket-1", deps.tickets.calls[0].ParentID)

	rec, err := deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	assert.Equal(t, 1, rec.PRState.CheckFixIterations["flaky-e2e"])
}

// TestPRCheckFixAgent_DropIsRecorded confirms a DROP verdict marks
// the check as processed (counter bump) without invoking the fixer
// or filing a ticket.
func TestPRCheckFixAgent_DropIsRecorded(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)
	deps.logs.bodies["123"] = "transient registry error"
	deps.triager.verdicts["build"] = CheckFixVerdict{
		Action: TriageDrop,
		Reason: "transient registry hiccup",
	}

	e := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e)

	assert.Empty(t, deps.fixer.calls, "DROP must not invoke the fixer")
	assert.Empty(t, deps.tickets.calls, "DROP must not file a ticket")

	rec, err := deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	assert.Equal(t, 1, rec.PRState.CheckFixIterations["build"],
		"DROP still counts against the per-check budget so the LLM isn't re-billed for the same flake")

	dropped := deps.emitsByType(EventTriageDropped)
	require.Len(t, dropped, 1)
}

// TestPRCheckFixAgent_RetryBudgetEnforced exercises the loop guard:
// once a check name has hit defaultMaxCheckFixIterations attempts,
// the next event is short-circuited without calling the triager or
// the fixer.
func TestPRCheckFixAgent_RetryBudgetEnforced(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", map[string]int{"build": defaultMaxCheckFixIterations})

	e := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e)

	assert.Empty(t, deps.triager.requests,
		"triager must not be invoked once the per-check budget is exhausted")
	assert.Empty(t, deps.fixer.calls)
	assert.Empty(t, deps.tickets.calls)
	assert.Empty(t, deps.logs.calls,
		"the agent must not even fetch logs once the budget is exhausted")
}

// TestPRCheckFixAgent_SecondFailureSameCheckIsHandled is the explicit
// regression test for the lifetime-dedup bug the previous review
// flagged: a fresh terminal-conclusion event for a check name that
// already had a successful APPLY landed against it MUST be processed
// (not silently dropped) up to the per-check budget. The translator
// only re-emits when CI re-runs and the check transitions
// in-flight → terminal again, so each emission is a genuine new
// failure that deserves another attempt while budget remains.
func TestPRCheckFixAgent_SecondFailureSameCheckIsHandled(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)
	deps.logs.bodies["123"] = "FAIL: assertion failed at line 42"
	deps.logs.bodies["456"] = "FAIL: assertion still failing at line 42"
	deps.triager.verdicts["build"] = CheckFixVerdict{
		Action:    TriageApply,
		Reason:    "missing nil check",
		FixPrompt: "Add a nil guard before dereferencing config.Endpoint.",
	}
	deps.fixer.result = CodeFixResult{CommitSHA: "abcdef0"}

	// First failure: success path lands a fix commit and bumps to 1.
	e1 := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e1)

	rec, err := deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	require.Equal(t, 1, rec.PRState.CheckFixIterations["build"],
		"first attempt must bump iteration to 1")
	require.Len(t, deps.fixer.calls, 1, "fixer must run for the first attempt")

	// Second failure on the SAME check (CI re-ran, fix didn't fully
	// land). The translator emits a fresh event because the check
	// transitioned in-flight → terminal again. The agent MUST process
	// it: budget remains (1 < 3), so triager + fixer fire and the
	// counter advances to 2.
	e2 := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/456")
	agent.handleEvent(t.Context(), e2)

	rec, err = deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	assert.Equal(t, 2, rec.PRState.CheckFixIterations["build"],
		"second attempt while budget remains must bump iteration to 2")
	require.Len(t, deps.fixer.calls, 2,
		"fixer must run again on a fresh failure for the same check while budget remains")
	require.Len(t, deps.triager.requests, 2,
		"triager must be re-invoked on a fresh failure for the same check")
}

// TestPRCheckFixAgent_BudgetExhaustsAcrossSequentialEvents drives the
// agent end-to-end through every slot of the per-check budget by
// firing the full sequence of events the translator would produce
// across N CI re-runs. Slot N+1 must be capped without dispatching.
// Complements RetryBudgetEnforced (which pre-seeds the counter) by
// proving the cap is reached organically.
func TestPRCheckFixAgent_BudgetExhaustsAcrossSequentialEvents(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)
	deps.triager.verdicts["build"] = CheckFixVerdict{
		Action:    TriageApply,
		FixPrompt: "fix",
	}
	deps.fixer.result = CodeFixResult{CommitSHA: "deadbeef"}
	for i := 1; i <= defaultMaxCheckFixIterations+1; i++ {
		deps.logs.bodies[fmt.Sprintf("%d", i)] = "FAIL"
	}

	for i := 1; i <= defaultMaxCheckFixIterations; i++ {
		e := failureEvent("run-abc", "build", "FAILURE", fmt.Sprintf("https://github.com/owner/repo/actions/runs/%d", i))
		agent.handleEvent(t.Context(), e)
	}
	rec, err := deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	require.Equal(t, defaultMaxCheckFixIterations, rec.PRState.CheckFixIterations["build"],
		"each successful attempt must consume exactly one slot of budget")
	require.Len(t, deps.fixer.calls, defaultMaxCheckFixIterations,
		"every attempt within budget must dispatch the fixer")

	// Slot N+1: budget is exhausted. The cap fires; no log fetch, no
	// triager, no fixer.
	prevTriagerCalls := len(deps.triager.requests)
	prevFixerCalls := len(deps.fixer.calls)
	prevLogCalls := len(deps.logs.calls)
	exhausted := failureEvent("run-abc", "build", "FAILURE",
		fmt.Sprintf("https://github.com/owner/repo/actions/runs/%d", defaultMaxCheckFixIterations+1))
	agent.handleEvent(t.Context(), exhausted)

	assert.Equal(t, prevTriagerCalls, len(deps.triager.requests),
		"triager must NOT be re-invoked once the budget is exhausted")
	assert.Equal(t, prevFixerCalls, len(deps.fixer.calls),
		"fixer must NOT run once the budget is exhausted")
	assert.Equal(t, prevLogCalls, len(deps.logs.calls),
		"logs must NOT be fetched once the budget is exhausted")
}

// TestPRCheckFixAgent_DefersOnEmptyFailedLogs covers the documented
// gh "no failed jobs" contract (`GetFailedJobLogs` returns `("", nil)`
// when the latest run has no failed jobs — typically a CI re-run
// completed between the poll and our fetch). The agent MUST DEFER
// without calling the triager because there is no remediation
// payload to act on, and the per-check counter MUST advance so a
// degenerate "always empty" body cannot loop forever.
func TestPRCheckFixAgent_DefersOnEmptyFailedLogs(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)
	// Bodies map intentionally has no entry for "123": the fake
	// returns "" without error, mirroring gh's empty-stdout contract.

	e := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e)

	assert.Empty(t, deps.triager.requests,
		"empty logs leave the triager with no payload; it must not be called")
	assert.Empty(t, deps.fixer.calls,
		"empty logs preclude APPLY; the fixer must not run")
	require.Len(t, deps.tickets.calls, 1,
		"empty logs must DEFER and file a single follow-up ticket")
	assert.Contains(t, deps.tickets.calls[0].Title, "no log payload")

	rec, err := deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	assert.Equal(t, 1, rec.PRState.CheckFixIterations["build"],
		"empty-logs DEFER must consume one slot of budget so a degenerate body cannot loop forever")
}

// TestPRCheckFixAgent_IterationBudgetIsThreeAttempts confirms the
// agent will dispatch through three apply attempts before the budget
// bites — the smallest value that still allows a "two-step" fix to
// land. A test running a regression test against the cap matters
// because lowering it silently would break recovery for any check
// that needs a second commit to settle.
func TestPRCheckFixAgent_IterationBudgetIsThreeAttempts(t *testing.T) {
	assert.Equal(t, 3, defaultMaxCheckFixIterations,
		"plan calls for 3 attempts per check; lowering this silently breaks recovery for two-step fixes")
}

// TestPRCheckFixAgent_DefersOnNonActionsURL covers the
// "ParseActionsRunID returned false" branch: the agent must DEFER
// (file a ticket) without invoking GetFailedJobLogs because there
// is no run id to fetch.
func TestPRCheckFixAgent_DefersOnNonActionsURL(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)

	e := failureEvent("run-abc", "build", "FAILURE", "https://travis-ci.example.com/owner/repo/builds/9001")
	agent.handleEvent(t.Context(), e)

	assert.Empty(t, deps.logs.calls,
		"logs must not be fetched when the URL has no Actions run id")
	assert.Empty(t, deps.fixer.calls)
	require.Len(t, deps.tickets.calls, 1)
	assert.Contains(t, deps.tickets.calls[0].Title, "non-Actions URL")

	rec, err := deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	assert.Equal(t, 1, rec.PRState.CheckFixIterations["build"])
}

// TestPRCheckFixAgent_TerminalPRSkipped confirms the merged/closed
// gate: a failure event for a PR whose worktree may have been
// reaped is dropped without calling the triager.
func TestPRCheckFixAgent_TerminalPRSkipped(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	deps.store.Upsert(t.Context(), RunRecord{ //nolint:errcheck // test fake never errors here
		RunID:    "run-abc",
		TicketID: "ticket-1",
		PRState:  PRState{PRNumber: 7, LastState: "merged"},
	})

	e := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e)

	assert.Empty(t, deps.triager.requests)
	assert.Empty(t, deps.fixer.calls)
	assert.Empty(t, deps.tickets.calls)
}

// TestPRCheckFixAgent_FixerErrorRetries exercises the apply-failure
// path: a fixer error must NOT mark the event as processed in the
// persistent counter, so the next poller tick can retry. The
// in-memory dedup is also left untouched for the same reason.
func TestPRCheckFixAgent_FixerErrorRetries(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)
	deps.logs.bodies["123"] = "FAIL"
	deps.triager.verdicts["build"] = CheckFixVerdict{
		Action:    TriageApply,
		FixPrompt: "ensure config is non-nil",
	}
	deps.fixer.err = errors.New("subagent crashed")

	e := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e)

	rec, err := deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	assert.Zero(t, rec.PRState.CheckFixIterations["build"],
		"transient fixer failure must not consume retry budget")

	failed := deps.emitsByType(EventDispatchFailed)
	require.Len(t, failed, 1)
	assert.True(t, failed[0].Recoverable,
		"a transient fixer failure must surface as Recoverable=true so operators don't intervene prematurely")
}

// TestPRCheckFixAgent_LogFetchErrorRetries covers the gh log fetch
// failure: the next poller tick must retry, so neither the
// in-memory dedup nor the persistent counter advance.
func TestPRCheckFixAgent_LogFetchErrorRetries(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)
	deps.logs.err = fmt.Errorf("gh: rate limited")

	e := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e)

	assert.Empty(t, deps.triager.requests,
		"triager must not be invoked when log fetch fails — there is no payload to triage")
	rec, err := deps.store.Get(t.Context(), "run-abc")
	require.NoError(t, err)
	assert.Zero(t, rec.PRState.CheckFixIterations["build"])
}

// TestPRCheckFixAgent_LockerSerialisesApplyOnSameRun confirms the
// per-RunID worktree lock is held through the fixer call. We start
// two handleEvent calls on the same run; the second must wait for
// the first to release the lock before invoking its fixer.
func TestPRCheckFixAgent_LockerSerialisesApplyOnSameRun(t *testing.T) {
	lk := NewKeyedLocker()
	agent, deps := newCheckFixAgentForTest(t, WithCheckFixLocker(lk))
	seedRun(t, deps, "run-abc", nil)
	deps.logs.bodies["123"] = "FAIL"
	deps.triager.verdicts["build"] = CheckFixVerdict{Action: TriageApply, FixPrompt: "fix"}
	deps.triager.verdicts["lint"] = CheckFixVerdict{Action: TriageApply, FixPrompt: "fix"}

	// Hold the lock externally so the agent's apply call blocks; we
	// observe that the fixer was NOT yet called, then release and
	// confirm it lands.
	lk.Lock("run-abc")

	done := make(chan struct{})
	go func() {
		agent.handleEvent(t.Context(), failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123"))
		close(done)
	}()

	// Give the goroutine time to enter handleApply and block on the
	// lock. 50ms is well over the test's hot path; if the fixer ever
	// runs while we hold the lock the assertion below fires.
	time.Sleep(50 * time.Millisecond)
	deps.fixer.mu.Lock()
	got := len(deps.fixer.calls)
	deps.fixer.mu.Unlock()
	assert.Zero(t, got, "fixer must not run while another holder owns the keyed lock")

	lk.Unlock("run-abc")
	<-done

	deps.fixer.mu.Lock()
	got = len(deps.fixer.calls)
	deps.fixer.mu.Unlock()
	assert.Equal(t, 1, got, "fixer must run after the keyed lock is released")
}

// TestPRCheckFixAgent_DefersWhenApplyHasEmptyPrompt prevents a
// degenerate APPLY (no instruction) from silently dropping a real
// CI failure. Empty-FixPrompt would otherwise hand the runner an
// empty string and either no-op or crash the subagent.
func TestPRCheckFixAgent_DefersWhenApplyHasEmptyPrompt(t *testing.T) {
	agent, deps := newCheckFixAgentForTest(t)
	seedRun(t, deps, "run-abc", nil)
	deps.logs.bodies["123"] = "FAIL"
	deps.triager.verdicts["build"] = CheckFixVerdict{
		Action:    TriageApply,
		FixPrompt: "   ",
	}

	e := failureEvent("run-abc", "build", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	agent.handleEvent(t.Context(), e)

	assert.Empty(t, deps.fixer.calls, "empty-prompt APPLY must not invoke the fixer")
	failed := deps.emitsByType(EventDispatchFailed)
	require.Len(t, failed, 1)
}

// TestPRCheckFixAgent_DefaultTriagerProducesDefer confirms the
// fallback triager always returns a DEFER with a sensible title
// and body. This is the safe-default an operator without an LLM
// configured ends up with.
//
// The body must render the GitHub Actions run id (the id operators
// paste into `gh run view`), not the Honeycomb pipeline run id. An
// earlier version conflated the two, sending operators to a
// nonexistent workflow run; this test pins the distinction by
// supplying deliberately-different values for each field.
func TestPRCheckFixAgent_DefaultTriagerProducesDefer(t *testing.T) {
	tr := DeferCheckFixTriager{}
	v, err := tr.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID:        "run-honeycomb-abc",
		ActionsRunID: "9876543210",
		PRNumber:     7,
		CheckName:    "build",
		Conclusion:   "FAILURE",
		FailedLogs:   "FAIL: assertion line 42",
	})
	require.NoError(t, err)
	assert.Equal(t, TriageDefer, v.Action)
	assert.Contains(t, v.DeferTitle, "build")
	assert.Contains(t, v.DeferBody, "FAILURE")
	assert.Contains(t, v.DeferBody, "assertion line 42",
		"failing-job log tail must appear in the defer body so the operator has context")
	assert.Contains(t, v.DeferBody, "Actions run `9876543210`",
		"defer body must name the GitHub Actions run id (the id operators paste into gh run view)")
	assert.Contains(t, v.DeferBody, "Honeycomb run `run-honeycomb-abc`",
		"defer body should also keep the Honeycomb run id for cross-referencing local pipeline state")
	assert.NotContains(t, v.DeferBody, "Actions run `run-honeycomb-abc`",
		"the Honeycomb run id must never be rendered as if it were the Actions run id")
}

// TestPRCheckFixAgent_DefaultTriagerHandlesMissingActionsID covers the
// defensive fallback when ActionsRunID is empty (e.g. the agent's
// non-Actions URL DEFER path or any future caller that constructs a
// request without parsing the URL): the body must explicitly render
// "<unknown>" rather than fall back to a misleading id.
func TestPRCheckFixAgent_DefaultTriagerHandlesMissingActionsID(t *testing.T) {
	tr := DeferCheckFixTriager{}
	v, err := tr.TriageCheckFailure(t.Context(), CheckFixTriageRequest{
		RunID:      "run-honeycomb-abc",
		PRNumber:   7,
		CheckName:  "build",
		Conclusion: "FAILURE",
	})
	require.NoError(t, err)
	assert.Contains(t, v.DeferBody, "Actions run `<unknown>`",
		"missing Actions run id must render as <unknown>, never as a stand-in for a different identifier")
	assert.NotContains(t, v.DeferBody, "Actions run `run-honeycomb-abc`",
		"the Honeycomb run id must never be rendered as if it were the Actions run id")
}

// TestPRCheckFixAgent_RejectsNilDependencies confirms construction
// surfaces every missing dependency at wiring time rather than at
// the first event. Mirrors NewPRCommentsAgent's nil-guard test.
func TestPRCheckFixAgent_RejectsNilDependencies(t *testing.T) {
	obs := NewObserver(1)
	store := newCommentAgentRunStore()
	logs := &fakeFailedJobLogsFetcher{}
	tri := DeferCheckFixTriager{}
	tickets := &fakeTicketCreator{}
	fixer := &fakeFixer{}
	emit := func(BrokerEvent) {}

	cases := []struct {
		name    string
		make    func() (*PRCheckFixAgent, error)
		wantErr string
	}{
		{
			name: "nil observer",
			make: func() (*PRCheckFixAgent, error) {
				return NewPRCheckFixAgent(nil, store, logs, tri, tickets, fixer, emit, "r")
			},
			wantErr: "observer",
		},
		{
			name: "nil store",
			make: func() (*PRCheckFixAgent, error) {
				return NewPRCheckFixAgent(obs, nil, logs, tri, tickets, fixer, emit, "r")
			},
			wantErr: "store",
		},
		{
			name: "nil logs",
			make: func() (*PRCheckFixAgent, error) {
				return NewPRCheckFixAgent(obs, store, nil, tri, tickets, fixer, emit, "r")
			},
			wantErr: "logs",
		},
		{
			name: "nil triager",
			make: func() (*PRCheckFixAgent, error) {
				return NewPRCheckFixAgent(obs, store, logs, nil, tickets, fixer, emit, "r")
			},
			wantErr: "triager",
		},
		{
			name: "nil tickets",
			make: func() (*PRCheckFixAgent, error) {
				return NewPRCheckFixAgent(obs, store, logs, tri, nil, fixer, emit, "r")
			},
			wantErr: "tickets",
		},
		{
			name: "nil fixer",
			make: func() (*PRCheckFixAgent, error) {
				return NewPRCheckFixAgent(obs, store, logs, tri, tickets, nil, emit, "r")
			},
			wantErr: "fixer",
		},
		{
			name: "nil emit",
			make: func() (*PRCheckFixAgent, error) {
				return NewPRCheckFixAgent(obs, store, logs, tri, tickets, fixer, nil, "r")
			},
			wantErr: "emit",
		},
		{
			name: "empty repo",
			make: func() (*PRCheckFixAgent, error) {
				return NewPRCheckFixAgent(obs, store, logs, tri, tickets, fixer, emit, "  ")
			},
			wantErr: "repo",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.make()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestPRCheckFixAgent_RunStopsOnContextCancel confirms the Run
// loop returns ctx.Err() promptly when the parent context is
// cancelled — important for clean shutdown via the pipeline's
// Cleanup closure.
func TestPRCheckFixAgent_RunStopsOnContextCancel(t *testing.T) {
	agent, _ := newCheckFixAgentForTest(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- agent.Run(ctx) }()

	cancel()
	select {
	case err := <-done:
		require.Error(t, err)
		assert.True(t, errors.Is(err, context.Canceled))
	case <-time.After(time.Second):
		t.Fatal("Run did not return after ctx cancel")
	}
}

// shieldTicketCreator is a TicketCreator stand-in whose Create is
// driven entirely by the supplied hook. Used by the shield-survives-
// cancel tests in both PRCheckFixAgent and PRCommentsAgent to capture
// the per-call ctx and pin timing via channels — the existing
// fakeTicketCreator can't expose the per-call ctx without changing
// its signature, and the shield tests are the only callers that need
// it.
type shieldTicketCreator struct {
	hook func(ctx context.Context, req TicketCreateRequest) (string, error)
}

func (s *shieldTicketCreator) Create(ctx context.Context, req TicketCreateRequest) (string, error) {
	return s.hook(ctx, req)
}

// TestPRCheckFixAgent_DispatchShieldSurvivesCallerCancel pins the
// "tickets create: beads create: context canceled" regression. Pre-
// fix, handleDefer passed its caller ctx straight into tickets.Create,
// so when the pipeline's Cleanup cancelled the agent's Run ctx
// microseconds after handleDefer entered Create the in-flight bd
// subprocess saw a cancelled ctx and surfaced "context canceled".
// Post-fix, handleDefer wraps the call in
// context.WithoutCancel(ctx) + WithTimeout so the per-call ctx
// outlives caller-ctx cancellation. Mirrors prautoopener_test.go's
// TestPRAutoOpener_CleanupMidCallDoesNotKillExternalOps.
func TestPRCheckFixAgent_DispatchShieldSurvivesCallerCancel(t *testing.T) {
	t.Parallel()

	createStarted := make(chan struct{})
	createReleased := make(chan struct{})
	var capturedCallCtxErr error

	tickets := &shieldTicketCreator{
		hook: func(callCtx context.Context, _ TicketCreateRequest) (string, error) {
			close(createStarted)
			<-createReleased
			capturedCallCtxErr = callCtx.Err()
			return "bd-shield", nil
		},
	}

	store := newCommentAgentRunStore()
	require.NoError(t, store.Upsert(t.Context(), RunRecord{
		RunID:    "run-shield",
		TicketID: "ticket-1",
		PRState: PRState{
			PRNumber:  7,
			LastState: "open",
		},
	}))
	logs := &fakeFailedJobLogsFetcher{bodies: map[string]string{"123": "panic: shielded"}}
	triager := &fakeCheckFixTriager{
		verdicts: map[string]CheckFixVerdict{
			"flaky": {Action: TriageDefer, Reason: "shield", DeferTitle: "shield"},
		},
	}
	agent, err := NewPRCheckFixAgent(NewObserver(8), store, logs, triager, tickets, &fakeFixer{}, func(BrokerEvent) {}, "shield-repo")
	require.NoError(t, err)

	callerCtx, callerCancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	e := failureEvent("run-shield", "flaky", "FAILURE", "https://github.com/owner/repo/actions/runs/123")
	go func() {
		defer close(done)
		agent.handleEvent(callerCtx, e)
	}()

	select {
	case <-createStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("tickets.Create was never invoked")
	}

	// Simulate the pipeline's Cleanup cancelling the agent's Run ctx
	// while bd-create is mid-flight. Pre-fix this would propagate
	// into Create's ctx and SIGKILL the bd subprocess.
	callerCancel()
	close(createReleased)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleEvent never returned after cancel")
	}

	assert.NoError(t, capturedCallCtxErr,
		"per-call ctx must not have been cancelled when caller ctx was cancelled — the WithoutCancel shield is what makes this work")
}

// TestPRCheckFixAgent_BuildApplyPromptIncludesContext exercises the
// prompt assembly directly so a future regression to
// buildApplyPrompt's wording is caught without the full handleEvent
// path.
func TestPRCheckFixAgent_BuildApplyPromptIncludesContext(t *testing.T) {
	agent, _ := newCheckFixAgentForTest(t)
	got := agent.buildApplyPrompt(
		CheckFixTriageRequest{CheckName: "go-test", Conclusion: "FAILURE"},
		CheckFixVerdict{FixPrompt: "Add a nil check before calling cfg.Endpoint"},
	)
	assert.True(t, strings.Contains(got, "go-test"),
		"prompt must mention the failing check so the runner has scope")
	assert.True(t, strings.Contains(got, "Add a nil check"),
		"prompt must preserve the triager's instruction verbatim")
}
