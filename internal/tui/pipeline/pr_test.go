package pipeline

import (
	"strings"
	"testing"
	"time"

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

// Compile-time check that the package's protocol stage type still
// matches what the tests reference — guards against an upstream rename.
var _ = protocol.StageRefine
