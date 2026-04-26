package pipeline

import (
	"strconv"
	"strings"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/tui/style"
)

// TestApplyPREvent_FullLifecycle walks the standard path push → open →
// triage → apply → merge and verifies every substate transition lands.
// This is the happy-path regression: a refactor that drops or renames a
// case in applyPREvent will surface here as an unexpected substate.
func TestApplyPREvent_FullLifecycle(t *testing.T) {
	now := time.Now()
	m := testModel()

	// EventPRPushed lazily allocates m.pr at the push timestamp and
	// records the branch.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventPRPushed,
		TicketID:  "ticket-1",
		RunID:     "run-1",
		Branch:    "honeycomb/run-1",
		Timestamp: now,
	}})
	pr, ok := m.PRState()
	require.True(t, ok, "EventPRPushed must allocate m.pr")
	assert.Equal(t, PRStatePushed, pr.Substate)
	assert.Equal(t, "honeycomb/run-1", pr.Branch)

	// EventPROpened pins the PR number and flips substate to opened.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventPROpened,
		TicketID:  "ticket-1",
		PRNumber:  42,
		Timestamp: now.Add(2 * time.Second),
	}})
	pr, _ = m.PRState()
	assert.Equal(t, PRStateOpened, pr.Substate)
	assert.Equal(t, 42, pr.PRNumber)

	// EventTriageVerdict: triaging.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:         broker.EventTriageVerdict,
		TicketID:     "ticket-1",
		PRNumber:     42,
		TriageAction: "APPLY",
		Timestamp:    now.Add(3 * time.Second),
	}})
	pr, _ = m.PRState()
	assert.Equal(t, PRStateTriaging, pr.Substate)

	// EventDispatchSucceeded with TriageAction=APPLY → applying.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:         broker.EventDispatchSucceeded,
		TicketID:     "ticket-1",
		PRNumber:     42,
		TriageAction: "APPLY",
		Timestamp:    now.Add(4 * time.Second),
	}})
	pr, _ = m.PRState()
	assert.Equal(t, PRStateApplying, pr.Substate)

	// EventApplyBatchDispatched populates the batch counter for the
	// "applying (N/M)" render.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:       broker.EventApplyBatchDispatched,
		TicketID:   "ticket-1",
		PRNumber:   42,
		BatchCount: 3,
		Timestamp:  now.Add(5 * time.Second),
	}})
	pr, _ = m.PRState()
	assert.Equal(t, PRStateApplying, pr.Substate)
	assert.Equal(t, 3, pr.BatchCount)
	assert.Equal(t, 3, pr.BatchTotal)

	// EventPRMerged is terminal — substate locks and Elapsed freezes.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventPRMerged,
		TicketID:  "ticket-1",
		PRNumber:  42,
		Timestamp: now.Add(10 * time.Second),
	}})
	pr, _ = m.PRState()
	assert.Equal(t, PRStateMerged, pr.Substate)
	assert.Equal(t, 10*time.Second, pr.Elapsed,
		"merged Elapsed must freeze at the wall time between push and merge")
}

// TestApplyPREvent_ReplyDispatch covers the disambiguation path: a
// dispatch with TriageAction=REPLY must land at PRStateReplying, not
// applying. A regression here would show every reply as an apply,
// confusing operators about whether code changed.
func TestApplyPREvent_ReplyDispatch(t *testing.T) {
	now := time.Now()
	m := testModel()
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPROpened, TicketID: "ticket-1", PRNumber: 7, Timestamp: now,
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventDispatchSucceeded, TicketID: "ticket-1", PRNumber: 7,
		TriageAction: "REPLY", Timestamp: now.Add(time.Second),
	}})
	pr, _ := m.PRState()
	assert.Equal(t, PRStateReplying, pr.Substate)
}

// TestApplyPREvent_DeferLeavesSubstate: a DEFER dispatch must NOT
// regress the substate. The triage row stays the most informative
// thing to show until the next live event arrives.
func TestApplyPREvent_DeferLeavesSubstate(t *testing.T) {
	now := time.Now()
	m := testModel()
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventTriageVerdict, TicketID: "ticket-1", PRNumber: 7, Timestamp: now,
	}})
	require.Equal(t, PRStateTriaging, mustPR(t, m).Substate)
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventDispatchSucceeded, TicketID: "ticket-1", PRNumber: 7,
		TriageAction: "DEFER", Timestamp: now.Add(time.Second),
	}})
	assert.Equal(t, PRStateTriaging, mustPR(t, m).Substate,
		"a DEFER dispatch must leave substate unchanged — it carries no per-thread state worth surfacing")
}

// TestApplyPREvent_TerminalStatesLock confirms the risk-listed behaviour:
// once we reach merged / closed / open-failed, a late event must NOT
// regress the substate. A poller tick that lands after the operator
// merges the PR must not silently flip the row back to triaging.
func TestApplyPREvent_TerminalStatesLock(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name     string
		terminal broker.BrokerEvent
		wantSub  PRSubstate
	}{
		{"merged locks", broker.BrokerEvent{Type: broker.EventPRMerged, TicketID: "ticket-1", PRNumber: 1, Timestamp: now}, PRStateMerged},
		{"closed locks", broker.BrokerEvent{Type: broker.EventPRClosed, TicketID: "ticket-1", PRNumber: 1, Timestamp: now}, PRStateClosed},
		{"open-failed locks", broker.BrokerEvent{Type: broker.EventPRCreationFailed, TicketID: "ticket-1", PRFailureReason: "auth", Timestamp: now}, PRStateOpenFailed},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := testModel()
			m, _ = m.Update(BrokerEventMsg{Event: tc.terminal})
			require.Equal(t, tc.wantSub, mustPR(t, m).Substate)

			// Late triage event — must not regress.
			m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
				Type: broker.EventTriageVerdict, TicketID: "ticket-1", PRNumber: 1,
				TriageAction: "APPLY", Timestamp: now.Add(time.Hour),
			}})
			assert.Equal(t, tc.wantSub, mustPR(t, m).Substate,
				"terminal substate must lock against a late activity event")
		})
	}
}

// TestApplyPREvent_HydratedClosedReopens covers the broker-contract
// path explicitly: a panel hydrated with LastState=="closed" must
// release back to PRStateOpened on EventPRReopened (and on a bare
// EventPROpened, which fires on baseline reset of a previously-closed
// run). This is the companion case to TestApplyPREvent_TerminalStatesLock
// — closed is "terminal-by-default" but the GitHub side can flip a
// closed PR back to open, so the broker emits EventPRReopened on
// closed -> open transitions and the panel must follow.
//
// The TerminalStatesLock test pins that a late activity event (e.g., a
// queued triage tick) cannot regress from closed; this test pins the
// other half — that an explicit reopen MUST regress from closed. Both
// invariants live on the same `IsTerminal() && !canReopen(...)` line in
// applyPREvent, so a refactor that drops the canReopen clause breaks
// this test without touching the lock test.
func TestApplyPREvent_HydratedClosedReopens(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name      string
		reopenEvt broker.BrokerEventType
	}{
		{"EventPRReopened (closed -> open)", broker.EventPRReopened},
		{"EventPROpened (baseline reset of closed)", broker.EventPROpened},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Hydrate the panel as if the daemon adopted a run whose
			// persisted PRState is closed — the same shape RunsWithOpenPR
			// produces for a closed-but-reopenable run at adoption time.
			m := testModel().HydratePRState(42, "closed", "honeycomb/run-1", now)
			pr, ok := m.PRState()
			require.True(t, ok, "HydratePRState(LastState=closed) must populate m.pr")
			require.Equal(t, PRStateClosed, pr.Substate,
				"hydrated closed run starts in PRStateClosed; the reopen path is what unsticks it")

			// The reopen event arrives — broker translator emits
			// EventPRReopened on closed -> open transitions.
			m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
				Type:      tc.reopenEvt,
				TicketID:  "ticket-1",
				PRNumber:  42,
				Timestamp: now.Add(time.Hour),
			}})
			pr, _ = m.PRState()
			assert.Equal(t, PRStateOpened, pr.Substate,
				"hydrated-closed panel must release to PRStateOpened on reopen — refusing would silently drop reviewer feedback that arrives after the reopen")

			// And a follow-up triage event must now land normally — the
			// reopen escape is incomplete if the row is unstuck but
			// further activity is still locked out.
			m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
				Type:         broker.EventTriageVerdict,
				TicketID:     "ticket-1",
				PRNumber:     42,
				TriageAction: "APPLY",
				Timestamp:    now.Add(2 * time.Hour),
			}})
			pr, _ = m.PRState()
			assert.Equal(t, PRStateTriaging, pr.Substate,
				"after reopen, normal triage activity must transition the row")
		})
	}
}

// TestApplyPREvent_HydratedMergedDoesNotReopen pins the negative case:
// a hydrated-merged panel must NOT release on EventPRReopened. The
// broker contract treats merged as truly terminal — the GitHub side
// cannot un-merge a PR — so the panel should stay locked even if a
// stray reopen event arrives. canReopen returns false for any non-
// closed substate; this test ensures that branch is exercised so a
// refactor that loosens it (e.g., to "any reopen unsticks any
// terminal") fails here.
func TestApplyPREvent_HydratedMergedDoesNotReopen(t *testing.T) {
	now := time.Now()
	m := testModel().HydratePRState(42, "merged", "honeycomb/run-1", now)
	require.Equal(t, PRStateMerged, mustPR(t, m).Substate)

	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:      broker.EventPRReopened,
		TicketID:  "ticket-1",
		PRNumber:  42,
		Timestamp: now.Add(time.Hour),
	}})
	assert.Equal(t, PRStateMerged, mustPR(t, m).Substate,
		"merged is broker-terminal — no reopen path can flip it")
}

// TestApplyPREvent_OpenFailedCarriesReason: the failure-reason field
// must round-trip into PRPanelState so the renderer can surface it
// without forcing the operator to flip to logs.
func TestApplyPREvent_OpenFailedCarriesReason(t *testing.T) {
	now := time.Now()
	m := testModel()
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type:            broker.EventPRCreationFailed,
		TicketID:        "ticket-1",
		Branch:          "honeycomb/run-1",
		PRFailureReason: "push: auth failed",
		Timestamp:       now,
	}})
	pr, _ := m.PRState()
	assert.Equal(t, PRStateOpenFailed, pr.Substate)
	assert.Equal(t, "push: auth failed", pr.FailureReason)
	assert.Equal(t, "honeycomb/run-1", pr.Branch)
}

// TestPRRowAppearsInOverview verifies the synthetic row joins m.rows
// after the first PR event lands and that the rendered overview
// surfaces the "pr:" prefix. The rendering assertion is deliberately
// loose (Contains, not Equal) so a future style tweak that adds extra
// padding doesn't break the test — only the substantive content
// matters here.
func TestPRRowAppearsInOverview(t *testing.T) {
	style.Init()
	m := testModel().SetSize(80, 30)

	// No PR event yet — row count equals the configured stages + gates,
	// no PR row.
	assert.False(t, hasPRRow(m), "overview should not contain a PR row before any PR event")

	// EventPRPushed should add the row.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPRPushed, TicketID: "ticket-1",
		Branch: "honeycomb/run-1", Timestamp: time.Now(),
	}})
	assert.True(t, hasPRRow(m), "overview must contain a PR row after EventPRPushed")

	view := stripANSI(m.View())
	assert.Contains(t, view, "pr: pushed",
		"rendered overview must label the synthetic row with its substate")
	assert.Contains(t, view, "honeycomb/run-1",
		"PR row must show the branch when no PR number is known yet")
}

// TestPRRowRendersBatchCounter pins the "applying (N/M)" rendering
// after EventApplyBatchDispatched fires. Without the counter, operators
// can't tell from the panel alone whether a long applying phase is
// processing 1 comment or 50.
func TestPRRowRendersBatchCounter(t *testing.T) {
	style.Init()
	now := time.Now()
	m := testModel().SetSize(80, 30)

	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventDispatchSucceeded, TicketID: "ticket-1",
		PRNumber: 42, TriageAction: "APPLY", Timestamp: now,
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventApplyBatchDispatched, TicketID: "ticket-1",
		PRNumber: 42, BatchCount: 3, Timestamp: now.Add(time.Second),
	}})

	view := stripANSI(m.View())
	assert.Contains(t, view, "pr: applying (3/3)",
		"applying substate must render the batch counter")
	assert.Contains(t, view, "#42",
		"PR row must surface the PR number once known")
}

// TestPRRowEnterIsNoop pins the keypress UX: pressing Enter on the
// synthetic PR row must NOT enter detail view (the PR has no NNTP
// article to drill into), and must not panic on a stage-index lookup.
func TestPRRowEnterIsNoop(t *testing.T) {
	style.Init()
	m := testModel().SetSize(80, 30)
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPROpened, TicketID: "ticket-1", PRNumber: 1, Timestamp: time.Now(),
	}})

	// Move cursor to the PR row (it's the last row).
	m.cursor = len(m.rows) - 1
	require.Equal(t, RowPR, m.rows[m.cursor].Kind, "PR row should be the last row")

	beforeMode := m.mode
	m, _ = m.Update(specialKey('\r')) // Enter
	assert.Equal(t, beforeMode, m.mode, "Enter on PR row must be a no-op (no detail mode for PR)")
}

// TestHydratePRState_FromOpen seeds a panel with an in-flight PR and
// verifies the row appears immediately, before any live event lands.
// This is the path a TUI restart takes when re-attaching to a run that
// already has an open PR.
func TestHydratePRState_FromOpen(t *testing.T) {
	now := time.Now()
	m := testModel().HydratePRState(99, "open", "honeycomb/run-1", now)
	pr, ok := m.PRState()
	require.True(t, ok, "HydratePRState with PRNumber must allocate m.pr")
	assert.Equal(t, PRStateOpened, pr.Substate)
	assert.Equal(t, 99, pr.PRNumber)
	assert.Equal(t, "honeycomb/run-1", pr.Branch)
}

// TestHydratePRState_NoOpOnEmpty: hydrating with a zero PRState (no PR
// observed yet) must leave m.pr nil so the row stays hidden until the
// first live event arrives.
func TestHydratePRState_NoOpOnEmpty(t *testing.T) {
	m := testModel().HydratePRState(0, "", "", time.Now())
	_, ok := m.PRState()
	assert.False(t, ok, "HydratePRState with no PR must leave m.pr nil")
}

// TestHydratePRState_TerminalDoesNotTick: a hydrated terminal substate
// must freeze Elapsed at zero rather than ticking up from "now". A
// non-zero placeholder would lie about how long the phase took.
func TestHydratePRState_TerminalDoesNotTick(t *testing.T) {
	m := testModel().HydratePRState(1, "merged", "b", time.Now())
	pr, _ := m.PRState()
	assert.Equal(t, PRStateMerged, pr.Substate)
	assert.Equal(t, time.Duration(0), pr.Elapsed,
		"hydrated terminal substate must freeze Elapsed at zero")
}

// TestPRRowIgnoresOtherTickets verifies the dispatcher's ticket-id
// filter still applies to PR events. A pipeline observing ticket-1 must
// not allocate m.pr in response to a ticket-2 event.
func TestPRRowIgnoresOtherTickets(t *testing.T) {
	m := testModel()
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPRPushed, TicketID: "ticket-99",
		Branch: "other-branch", Timestamp: time.Now(),
	}})
	_, ok := m.PRState()
	assert.False(t, ok, "PR event for a different ticket must not allocate m.pr")
}

// TestTickAdvancesPRElapsed pins the live elapsed-tick: a non-terminal
// PR row must advance Elapsed on each TickMsg. A regression that drops
// the new branch in TickMsg would leave the duration column frozen at
// zero for the duration of a triage cohort.
func TestTickAdvancesPRElapsed(t *testing.T) {
	now := time.Now()
	m := testModel()
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPRPushed, TicketID: "ticket-1", Timestamp: now,
	}})
	m, _ = m.Update(TickMsg{Time: now.Add(5 * time.Second)})
	pr, _ := m.PRState()
	assert.Equal(t, 5*time.Second, pr.Elapsed)

	// After merging, Elapsed must freeze.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPRMerged, TicketID: "ticket-1", PRNumber: 1, Timestamp: now.Add(10 * time.Second),
	}})
	m, _ = m.Update(TickMsg{Time: now.Add(60 * time.Second)})
	pr, _ = m.PRState()
	assert.Equal(t, 10*time.Second, pr.Elapsed,
		"merged PR Elapsed must freeze even when more ticks land")
}

// TestPRSubstate_IsTerminal is a tiny lookup-table test that pins the
// terminal-state set. Adding a new substate without updating
// IsTerminal would silently break the terminal-lock invariant.
func TestPRSubstate_IsTerminal(t *testing.T) {
	terminals := map[PRSubstate]bool{
		PRStatePushed: false, PRStateOpened: false, PRStateTriaging: false,
		PRStateApplying: false, PRStateReplying: false,
		PRStateMerged: true, PRStateClosed: true, PRStateOpenFailed: true,
	}
	for sub, want := range terminals {
		assert.Equal(t, want, sub.IsTerminal(), "IsTerminal(%q)", sub)
	}
}

// hasPRRow reports whether the model's row list contains a RowPR entry.
func hasPRRow(m Model) bool {
	for _, r := range m.rows {
		if r.Kind == RowPR {
			return true
		}
	}
	return false
}

// mustPR fetches the panel's PR state and fails the test if it's
// missing — most assertions about substate transitions assume the row
// was allocated.
func mustPR(t *testing.T, m Model) PRPanelState {
	t.Helper()
	pr, ok := m.PRState()
	require.True(t, ok, "expected m.pr to be allocated")
	return pr
}

// TestPRSubstateFromRunstore_KnownValues pins the runstore string →
// substate mapping. A new PRState.LastState value (e.g. "draft") that
// lands without a matching arm here would currently fall through to
// "" and let the hydration helper substitute PRStateOpened — surfacing
// it as a test failure forces a deliberate mapping decision.
func TestPRSubstateFromRunstore_KnownValues(t *testing.T) {
	cases := map[string]PRSubstate{
		"":         "",
		"open":     PRStateOpened,
		"OPEN":     PRStateOpened,
		" merged ": PRStateMerged,
		"closed":   PRStateClosed,
		"unknown":  "",
	}
	for in, want := range cases {
		assert.Equal(t, want, prSubstateFromRunstore(in), "input=%q", in)
	}
}

// TestPRRowOpenFailedShowsReason renders an open-failed PR and checks
// the failure reason surfaces in the row label. Without this the
// operator would have to flip to logs to learn why `gh pr create`
// failed.
func TestPRRowOpenFailedShowsReason(t *testing.T) {
	style.Init()
	m := testModel().SetSize(80, 30)
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPRCreationFailed, TicketID: "ticket-1",
		PRFailureReason: "push: auth failed", Timestamp: time.Now(),
	}})
	view := stripANSI(m.View())
	assert.True(t, strings.Contains(view, "open-failed"),
		"open-failed substate must appear in the row label")
	assert.True(t, strings.Contains(view, "push: auth failed"),
		"failure reason must surface in the row label")
}

// TestApplyPREvent_RunIDFilter exercises the RunID-based ticket filter
// fallback: an event without a TicketID but with a non-matching RunID
// must be dropped. A regression that loosens the filter would route
// every cross-run PR event to the panel.
func TestApplyPREvent_RunIDFilter(t *testing.T) {
	m := testModel()
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPRPushed, TicketID: "", RunID: "other-run",
		Branch: "x", Timestamp: time.Now(),
	}})
	_, ok := m.PRState()
	assert.False(t, ok, "PR event with mismatched RunID must not allocate m.pr")
}

// TestPRRow_SpinnerStartsOnRunningSubstate pins the live-tick fix: a
// PR-only running substate (triaging, applying, replying) must kick off
// the spinner tick loop even when no configured stage is in
// StateRunning. Without this the row's Braille glyph would freeze on
// the last frame seen during the configured pipeline (or fall back to
// the static "▶" if the panel was hydrated post-pipeline).
func TestPRRow_SpinnerStartsOnRunningSubstate(t *testing.T) {
	cases := []struct {
		name  string
		event broker.BrokerEvent
	}{
		{
			name: "triaging starts spinner",
			event: broker.BrokerEvent{
				Type: broker.EventTriageVerdict, TicketID: "ticket-1",
				PRNumber: 1, Timestamp: time.Now(),
			},
		},
		{
			name: "applying starts spinner",
			event: broker.BrokerEvent{
				Type: broker.EventDispatchSucceeded, TicketID: "ticket-1",
				PRNumber: 1, TriageAction: "APPLY", Timestamp: time.Now(),
			},
		},
		{
			name: "replying starts spinner",
			event: broker.BrokerEvent{
				Type: broker.EventDispatchSucceeded, TicketID: "ticket-1",
				PRNumber: 1, TriageAction: "REPLY", Timestamp: time.Now(),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := testModel()
			require.False(t, m.spinnerActive,
				"fresh model must start with spinnerActive=false")

			var cmd tea.Cmd
			m, cmd = m.Update(BrokerEventMsg{Event: tc.event})
			assert.True(t, m.spinnerActive,
				"PR event landing in a running substate must activate the spinner loop")
			assert.NotNil(t, cmd,
				"PR event landing in a running substate must return a tea.Cmd batch")
			assert.True(t, m.hasRunningPR(),
				"hasRunningPR must report true for triaging/applying/replying")
		})
	}
}

// TestPRRow_SpinnerSkipsForNonRunningSubstates: pushed and opened map
// to the static "↗" glyph, not a Braille spinner, so kicking off the
// 100ms tick loop for them would burn cycles for no visible change.
// The exclusion lives in hasRunningPR — pin it.
func TestPRRow_SpinnerSkipsForNonRunningSubstates(t *testing.T) {
	cases := []struct {
		name  string
		event broker.BrokerEvent
	}{
		{
			name: "pushed does not start spinner",
			event: broker.BrokerEvent{
				Type: broker.EventPRPushed, TicketID: "ticket-1",
				Branch: "honeycomb/run-1", Timestamp: time.Now(),
			},
		},
		{
			name: "opened does not start spinner",
			event: broker.BrokerEvent{
				Type: broker.EventPROpened, TicketID: "ticket-1",
				PRNumber: 1, Timestamp: time.Now(),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := testModel()
			m, _ = m.Update(BrokerEventMsg{Event: tc.event})
			assert.False(t, m.spinnerActive,
				"static-glyph PR substates must not activate the spinner loop")
			assert.False(t, m.hasRunningPR(),
				"hasRunningPR must report false for pushed/opened")
		})
	}
}

// TestPRRow_SpinnerSurvivesStageHandoff exercises the cross-surface
// case the review called out: a configured stage finishes, a PR event
// lands, and the spinner loop must stay in flight for the PR row even
// though no stage is StateRunning anymore. A regression here would
// flash the spinner off for one tick when the stage completed and then
// fail to restart it on the next PR event.
func TestPRRow_SpinnerSurvivesStageHandoff(t *testing.T) {
	now := time.Now()
	m := testModel()

	// Configured stage starts → spinner loop kicks off.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", TaskID: "task-1", Timestamp: now,
	}})
	require.True(t, m.spinnerActive, "stage start must activate the spinner")

	// Stage completes → spinner is still active until the next
	// SpinnerTickMsg lands and finds no running surfaces.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageCompleted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", MessageID: "<r@h.local>", Timestamp: now.Add(time.Second),
	}})

	// PR triage lands BEFORE the next spinner tick — spinnerActive is
	// already true so the PR-event branch shouldn't append a second
	// loop, but the next SpinnerTickMsg must keep ticking because of
	// hasRunningPR.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventTriageVerdict, TicketID: "ticket-1",
		PRNumber: 1, Timestamp: now.Add(2 * time.Second),
	}})
	assert.True(t, m.spinnerActive, "spinner must stay active across stage→PR handoff")

	var cmd tea.Cmd
	m, cmd = m.Update(SpinnerTickMsg{Time: now.Add(3 * time.Second)})
	assert.NotNil(t, cmd, "spinner tick must reschedule while PR is in a running substate")
	assert.True(t, m.spinnerActive, "spinnerActive must remain true while PR runs")
}

// TestPRRow_SpinnerStopsOnPRTerminal confirms the loop tears down once
// the PR reaches a terminal substate and no configured stage is
// running. Without this the 100ms tick would burn until the panel was
// dismissed.
func TestPRRow_SpinnerStopsOnPRTerminal(t *testing.T) {
	now := time.Now()
	m := testModel()

	// Land a triage event so the spinner is active and PR is running.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventTriageVerdict, TicketID: "ticket-1",
		PRNumber: 1, Timestamp: now,
	}})
	require.True(t, m.spinnerActive)
	require.True(t, m.hasRunningPR())

	// Merge → terminal. Next SpinnerTickMsg sees no running surface
	// (no running stages, no running PR) and stops the loop.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPRMerged, TicketID: "ticket-1",
		PRNumber: 1, Timestamp: now.Add(time.Second),
	}})
	assert.False(t, m.hasRunningPR(),
		"merged PR must stop reporting as a running surface")

	var cmd tea.Cmd
	m, cmd = m.Update(SpinnerTickMsg{Time: now.Add(2 * time.Second)})
	assert.Nil(t, cmd, "spinner must stop on the tick after the PR reaches a terminal substate")
	assert.False(t, m.spinnerActive, "spinnerActive must be cleared")
}

// TestPRRow_LoopBackClearsPRState pins the second needs-fix item: when
// an EventStageStarted re-enters a previously-completed stage (the
// loop-back path in findOrInsertStage), the synthetic PR pseudo-stage
// from the prior iteration must be cleared. Without this the overview
// would keep the row visible — and deriveStatusBar would keep
// forwarding "pr/<substate> #N" — silently masking the active stage.
func TestPRRow_LoopBackClearsPRState(t *testing.T) {
	now := time.Now()
	m := testModel()

	// Walk the configured pipeline to completion.
	for i, stage := range []protocol.Stage{protocol.StageRefine, protocol.StageAnalyze, protocol.StageImplement} {
		m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
			Type: broker.EventStageStarted, Stage: stage,
			TicketID: "ticket-1", TaskID: "task-" + strconv.Itoa(i+1),
			Timestamp: now.Add(time.Duration(i) * time.Second),
		}})
		m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
			Type: broker.EventStageCompleted, Stage: stage,
			TicketID: "ticket-1", MessageID: "<r" + strconv.Itoa(i+1) + "@h.local>",
			Timestamp: now.Add(time.Duration(i)*time.Second + 100*time.Millisecond),
		}})
	}

	// PR phase begins and progresses into triaging.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventPROpened, TicketID: "ticket-1",
		PRNumber: 42, Timestamp: now.Add(10 * time.Second),
	}})
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventTriageVerdict, TicketID: "ticket-1",
		PRNumber: 42, Timestamp: now.Add(11 * time.Second),
	}})
	require.True(t, hasPRRow(m), "row must be present after triage")
	pr, ok := m.PRState()
	require.True(t, ok)
	require.Equal(t, PRStateTriaging, pr.Substate)

	// APPLY routes back into a configured stage — this is the loop-back
	// path because every configured stage is already completed. m.pr
	// must clear so the active surface is the new iteration's stage,
	// not the stale PR override.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageImplement,
		TicketID: "ticket-1", TaskID: "task-impl-2",
		Timestamp: now.Add(12 * time.Second),
	}})

	_, ok = m.PRState()
	assert.False(t, ok, "loop-back must clear m.pr so the PR override drops away")
	assert.False(t, hasPRRow(m), "loop-back must drop the synthetic PR row from m.rows")
}

// TestPRRow_ForwardProgressDoesNotClearPRState mirrors the loop-back
// test in the negative: a normal "EventStageStarted matches the next
// pending stage" forward step must NOT clear m.pr. m.pr is normally
// nil during forward progress (PR events fire post-compound), but a
// hydrated panel that adopts a run mid-pipeline can carry a pre-
// existing PR row across one or more stage starts. The clear belongs
// to the loop-back branch only.
func TestPRRow_ForwardProgressDoesNotClearPRState(t *testing.T) {
	now := time.Now()
	m := testModel().HydratePRState(7, "open", "honeycomb/run-1", now)
	require.True(t, hasPRRow(m), "hydration should seed the PR row")

	// Forward progress: the very first stage start matches the first
	// pending entry, so findOrInsertStage takes the forward-progress
	// branch (NOT loop-back) and m.pr must be preserved.
	m, _ = m.Update(BrokerEventMsg{Event: broker.BrokerEvent{
		Type: broker.EventStageStarted, Stage: protocol.StageRefine,
		TicketID: "ticket-1", TaskID: "task-1", Timestamp: now.Add(time.Second),
	}})
	_, ok := m.PRState()
	assert.True(t, ok, "forward progress must preserve a hydrated m.pr")
	assert.True(t, hasPRRow(m), "forward progress must keep the synthetic PR row")
}

// Compile-time check that the package's protocol stage type still
// matches what the tests reference — guards against an upstream rename.
var _ = protocol.StageRefine
