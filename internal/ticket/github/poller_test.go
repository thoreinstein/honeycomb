package github

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakePRClient is an in-memory PRClient for the poller tests. It keeps
// per-branch ListPRs responses and per-number ViewPR responses so a
// single test can script a full polling cycle (list → view) without
// touching gh.
type fakePRClient struct {
	listByBranch map[string][]PRSnapshot
	viewByNumber map[int]PRSnapshot
	listErr      error
	viewErr      error
	// listCalls / viewCalls are appended to on every invocation so
	// tests can assert on call count (e.g. short-circuit should not
	// invoke ViewPR).
	listCalls []string
	viewCalls []int
}

func newFakePRClient() *fakePRClient {
	return &fakePRClient{
		listByBranch: make(map[string][]PRSnapshot),
		viewByNumber: make(map[int]PRSnapshot),
	}
}

func (f *fakePRClient) ListPRs(_ context.Context, branch string) ([]PRSnapshot, error) {
	f.listCalls = append(f.listCalls, branch)
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.listByBranch[branch], nil
}

func (f *fakePRClient) ViewPR(_ context.Context, number int) (PRSnapshot, error) {
	f.viewCalls = append(f.viewCalls, number)
	if f.viewErr != nil {
		return PRSnapshot{}, f.viewErr
	}
	return f.viewByNumber[number], nil
}

// fakeStateSink is an in-memory StateSink. It records every Notify
// call as an observation pair (run, snapshot) so tests can assert on
// what the Poller forwarded to the sink. Event-level assertions live
// in the broker-side Translator tests — the github-package tests only
// care about the fetch-and-forward boundary.
type fakeStateSink struct {
	runs          []RunSnapshot
	runsErr       error
	notifyErr     error
	observations  []sinkObservation
	notifyCallIDs []string
}

// sinkObservation captures a single Notify call in order.
type sinkObservation struct {
	Run      RunSnapshot
	Snapshot PRSnapshot
}

func newFakeStateSink(runs ...RunSnapshot) *fakeStateSink {
	return &fakeStateSink{runs: runs}
}

func (f *fakeStateSink) ActiveRuns(_ context.Context) ([]RunSnapshot, error) {
	if f.runsErr != nil {
		return nil, f.runsErr
	}
	return f.runs, nil
}

func (f *fakeStateSink) Notify(_ context.Context, run RunSnapshot, snapshot PRSnapshot) error {
	if f.notifyErr != nil {
		return f.notifyErr
	}
	f.observations = append(f.observations, sinkObservation{Run: run, Snapshot: snapshot})
	f.notifyCallIDs = append(f.notifyCallIDs, run.RunID)
	return nil
}

// basePR is the prototype used across tests; individual tests clone it
// and override specific fields so the common shape stays DRY.
func basePR() PRSnapshot {
	updated := time.Date(2026, 4, 22, 10, 0, 0, 0, time.UTC)
	return PRSnapshot{
		Number:      42,
		State:       PRStateOpen,
		Title:       "Add feature",
		HeadRefName: "honeycomb/run-abc",
		Author:      "alice",
		URL:         "https://example/pull/42",
		CreatedAt:   updated.Add(-time.Hour),
		UpdatedAt:   updated,
	}
}

func TestPoller_NoPR_NoNotify(t *testing.T) {
	// Branch with no PR → ListPRs returns empty → no ViewPR, no
	// Notify. The persisted state stays unchanged.
	client := newFakePRClient()
	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	assert.Empty(t, sink.observations, "no PR => no Notify")
	assert.Empty(t, client.viewCalls, "no PR means no ViewPR needed")
}

func TestPoller_ForwardsSnapshotOnObservation(t *testing.T) {
	// When ListPRs returns a PR whose updatedAt differs from the
	// persisted state, the Poller must fetch the full snapshot via
	// ViewPR and hand it to the sink via Notify. The Notify
	// observation carries the exact run (with prior state) and
	// snapshot the Translator will diff.
	pr := basePR()
	pr.UpdatedAt = pr.UpdatedAt.Add(time.Minute)
	pr.Comments = []PRComment{{ID: "IC_kwDO_7"}}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewByNumber[pr.Number] = pr

	run := RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
		LastObservedPR: PRPersistedState{
			PRNumber:          pr.Number,
			LastState:         pr.State,
			LastObservedUpdAt: pr.UpdatedAt.Add(-time.Hour),
		},
	}
	sink := newFakeStateSink(run)

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	require.Len(t, sink.observations, 1)
	got := sink.observations[0]
	assert.Equal(t, "run-abc", got.Run.RunID)
	// Prior state must round-trip to the sink so the Translator can
	// diff against it.
	assert.Equal(t, run.LastObservedPR.LastObservedUpdAt,
		got.Run.LastObservedPR.LastObservedUpdAt)
	// Snapshot must be the ViewPR-fetched full PR.
	assert.Equal(t, pr.Number, got.Snapshot.Number)
	require.Len(t, got.Snapshot.Comments, 1)
	assert.Equal(t, "IC_kwDO_7", got.Snapshot.Comments[0].ID)
}

func TestPoller_ShortCircuit_UpdatedAtUnchanged(t *testing.T) {
	// When both the PR's updatedAt and the set of terminally-completed
	// check names match the persisted state, the Poller must stay on
	// the cheap path: no ViewPR, no Notify.
	pr := basePR()
	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	// Intentionally misconfigure viewByNumber so if the poller falls
	// through to ViewPR despite the short-circuit, the test fails.
	client.viewErr = errors.New("ViewPR should not be called when updatedAt is unchanged")

	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
		LastObservedPR: PRPersistedState{
			PRNumber:          pr.Number,
			LastState:         pr.State,
			LastObservedUpdAt: pr.UpdatedAt,
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	assert.Empty(t, sink.observations, "unchanged updatedAt should not Notify")
	assert.Empty(t, client.viewCalls, "short-circuit must bypass ViewPR")
}

func TestPoller_ShortCircuit_BypassedWhenStatusRollupChanges(t *testing.T) {
	// GitHub's PR updatedAt does NOT bump when a status check reaches
	// a terminal conclusion on the head commit. If we short-circuit on
	// updatedAt alone, a newly-green (or newly-red) check is silently
	// dropped. The short-circuit must also consider the terminal-check
	// name set carried in ListPRs' statusCheckRollup.
	pr := basePR()
	// UpdatedAt intentionally equal to the persisted value — the bug
	// case. A newly-terminal "build" check appears on this poll that
	// was not in the persisted CompletedCheckNames set.
	pr.StatusChecks = []PRStatusCheck{
		{Name: "build", Conclusion: PRCheckSuccess},
	}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewByNumber[pr.Number] = pr

	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
		LastObservedPR: PRPersistedState{
			PRNumber:          pr.Number,
			LastState:         pr.State,
			LastObservedUpdAt: pr.UpdatedAt,
			// CompletedCheckNames empty: "build" has not been seen before.
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	require.Len(t, sink.observations, 1,
		"newly-terminal check must force Notify even when updatedAt matches")
	assert.NotEmpty(t, client.viewCalls,
		"status-check change should force ViewPR despite matching updatedAt")
}

func TestPoller_ShortCircuit_HoldsWhenRollupUnchanged(t *testing.T) {
	// Complement of BypassedWhenStatusRollupChanges: if both updatedAt
	// AND the terminal-check set match the persisted snapshot, the
	// poller must stay on the cheap path (no ViewPR, no Notify).
	// Guards against an over-eager fix that always fetches when any
	// status check is present.
	pr := basePR()
	pr.StatusChecks = []PRStatusCheck{
		{Name: "build", Conclusion: PRCheckSuccess},
	}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewErr = errors.New("ViewPR must not be called when rollup is unchanged")

	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
		LastObservedPR: PRPersistedState{
			PRNumber:            pr.Number,
			LastState:           pr.State,
			LastObservedUpdAt:   pr.UpdatedAt,
			CompletedCheckNames: []string{"build"},
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	assert.Empty(t, sink.observations, "unchanged updatedAt + unchanged rollup => no Notify")
	assert.Empty(t, client.viewCalls, "short-circuit must still bypass ViewPR")
}

func TestPoller_PerRunErrorsDoNotAbortLoop(t *testing.T) {
	// Run A fails in ListPRs; Run B should still be processed.
	client := &conditionalClient{
		listByBranch: map[string][]PRSnapshot{
			"honeycomb/run-ok": {basePR()},
		},
		listErrBranch: "honeycomb/run-bad",
		listErr:       errors.New("gh network blip"),
		viewByNumber: map[int]PRSnapshot{
			42: basePR(),
		},
	}

	sink := newFakeStateSink(
		RunSnapshot{RunID: "run-bad", Branch: "honeycomb/run-bad"},
		RunSnapshot{RunID: "run-ok", Branch: "honeycomb/run-ok"},
	)

	poller := NewPoller(client, sink)
	err := poller.Poll(t.Context())
	require.Error(t, err, "failing runs should surface a joined error")
	assert.Contains(t, err.Error(), "run-bad")

	// run-ok must still have been processed end-to-end.
	assert.Contains(t, sink.notifyCallIDs, "run-ok",
		"run-ok should have been Notify'd despite run-bad failing")
}

// conditionalClient fails list calls only for a designated branch so
// we can assert that the poller continues past transient errors.
type conditionalClient struct {
	listByBranch  map[string][]PRSnapshot
	listErrBranch string
	listErr       error
	viewByNumber  map[int]PRSnapshot
}

func (c *conditionalClient) ListPRs(_ context.Context, branch string) ([]PRSnapshot, error) {
	if branch == c.listErrBranch {
		return nil, c.listErr
	}
	return c.listByBranch[branch], nil
}
func (c *conditionalClient) ViewPR(_ context.Context, number int) (PRSnapshot, error) {
	return c.viewByNumber[number], nil
}

func TestPoller_NilClientOrSink_ReturnsError(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		p := NewPoller(nil, newFakeStateSink())
		err := p.Poll(t.Context())
		require.Error(t, err)
	})
	t.Run("nil sink", func(t *testing.T) {
		p := NewPoller(newFakePRClient(), nil)
		err := p.Poll(t.Context())
		require.Error(t, err)
	})
}

func TestPoller_ContextCancelled(t *testing.T) {
	// With a cancelled context, Poll should return quickly without
	// invoking any client methods beyond the ActiveRuns call.
	client := newFakePRClient()
	sink := newFakeStateSink(
		RunSnapshot{RunID: "run-1", Branch: "honeycomb/run-1"},
		RunSnapshot{RunID: "run-2", Branch: "honeycomb/run-2"},
	)

	ctx, cancel := context.WithCancel(t.Context())
	cancel() // cancelled before Poll even begins

	poller := NewPoller(client, sink)
	err := poller.Poll(ctx)
	// Either "context canceled" surfaces directly or ActiveRuns short-circuits
	// before we even reach the loop; both are acceptable outcomes.
	if err != nil {
		assert.Contains(t, err.Error(), "context canceled")
	}
	assert.Empty(t, client.listCalls, "cancelled context should not invoke ListPRs")
}

func TestPoller_EmptyBranch_Skipped(t *testing.T) {
	client := newFakePRClient()
	sink := newFakeStateSink(
		RunSnapshot{RunID: "run-1", Branch: ""},
		RunSnapshot{RunID: "run-2", Branch: "honeycomb/run-2"},
	)
	client.listByBranch["honeycomb/run-2"] = []PRSnapshot{basePR()}
	client.viewByNumber[42] = basePR()

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))
	require.Len(t, client.listCalls, 1, "empty-branch runs should be skipped")
	assert.Equal(t, "honeycomb/run-2", client.listCalls[0])
}

func TestPoller_ListPRs_PicksMostRecentlyUpdated(t *testing.T) {
	// When multiple PRs share a head branch (rare but possible after
	// a force-push and reopen), the Poller must pick the PR with the
	// latest UpdatedAt — that's the one the broker and reviewer see
	// as "current". Notify receives that PR, not the stale one.
	older := basePR()
	older.Number = 10
	older.UpdatedAt = time.Date(2026, 4, 22, 9, 0, 0, 0, time.UTC)

	newer := basePR()
	newer.Number = 20
	newer.UpdatedAt = time.Date(2026, 4, 22, 11, 0, 0, 0, time.UTC)

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{older, newer}
	client.viewByNumber[newer.Number] = newer

	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	require.Len(t, sink.observations, 1)
	assert.Equal(t, 20, sink.observations[0].Snapshot.Number,
		"Notify should carry the most-recently-updated PR")
}

func TestPoller_NotifyError_SurfacedAsPerRunError(t *testing.T) {
	// A sink-side Notify error must be propagated through Poll's
	// joined error so the broker can log WARN and metricise. It must
	// NOT abort the outer loop — other runs keep flowing.
	prOK := basePR()
	prOK.Number = 42
	prOK.UpdatedAt = prOK.UpdatedAt.Add(time.Minute)

	prBad := basePR()
	prBad.Number = 99
	prBad.UpdatedAt = prBad.UpdatedAt.Add(time.Minute)

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-bad"] = []PRSnapshot{prBad}
	client.listByBranch["honeycomb/run-ok"] = []PRSnapshot{prOK}
	client.viewByNumber[prBad.Number] = prBad
	client.viewByNumber[prOK.Number] = prOK

	runBad := RunSnapshot{
		RunID:  "run-bad",
		Branch: "honeycomb/run-bad",
		LastObservedPR: PRPersistedState{
			PRNumber:          prBad.Number,
			LastState:         prBad.State,
			LastObservedUpdAt: prBad.UpdatedAt.Add(-time.Hour),
		},
	}
	runOK := RunSnapshot{
		RunID:  "run-ok",
		Branch: "honeycomb/run-ok",
		LastObservedPR: PRPersistedState{
			PRNumber:          prOK.Number,
			LastState:         prOK.State,
			LastObservedUpdAt: prOK.UpdatedAt.Add(-time.Hour),
		},
	}

	var badNotify, okNotify bool
	sink := &selectiveSink{
		runs: []RunSnapshot{runBad, runOK},
		onNotify: func(run RunSnapshot, _ PRSnapshot) error {
			switch run.RunID {
			case "run-bad":
				badNotify = true
				return errors.New("runstore unavailable")
			case "run-ok":
				okNotify = true
			}
			return nil
		},
	}

	poller := NewPoller(client, sink)
	err := poller.Poll(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "runstore unavailable")
	assert.True(t, badNotify, "run-bad Notify must have been attempted")
	assert.True(t, okNotify, "run-ok Notify must still run after run-bad fails")
}

// selectiveSink is a StateSink whose Notify behavior is driven by a
// callback per run. Used to simulate a partial failure path where one
// run's persistence layer is down while the other is healthy.
type selectiveSink struct {
	runs     []RunSnapshot
	onNotify func(RunSnapshot, PRSnapshot) error
}

func (s *selectiveSink) ActiveRuns(_ context.Context) ([]RunSnapshot, error) {
	return s.runs, nil
}
func (s *selectiveSink) Notify(_ context.Context, run RunSnapshot, snapshot PRSnapshot) error {
	return s.onNotify(run, snapshot)
}
