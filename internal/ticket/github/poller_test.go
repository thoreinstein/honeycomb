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

// fakeStateSink is an in-memory StateSink. It captures emitted events
// in order and exposes the last-persisted state per run.
type fakeStateSink struct {
	runs       []RunSnapshot
	runsErr    error
	events     []PollerEvent
	saved      map[string]PRPersistedState
	saveErr    error
	savedOrder []string
}

func newFakeStateSink(runs ...RunSnapshot) *fakeStateSink {
	return &fakeStateSink{
		runs:  runs,
		saved: make(map[string]PRPersistedState),
	}
}

func (f *fakeStateSink) ActiveRuns(_ context.Context) ([]RunSnapshot, error) {
	if f.runsErr != nil {
		return nil, f.runsErr
	}
	return f.runs, nil
}

func (f *fakeStateSink) SaveState(_ context.Context, runID string, state PRPersistedState) error {
	if f.saveErr != nil {
		return f.saveErr
	}
	f.saved[runID] = state
	f.savedOrder = append(f.savedOrder, runID)
	return nil
}

func (f *fakeStateSink) EmitEvent(_ context.Context, ev PollerEvent) {
	f.events = append(f.events, ev)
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

func TestPoller_ColdStart_EmitsOpenedOnly(t *testing.T) {
	pr := basePR()
	// Even when the cold-start observation includes historical comments
	// and reviews, we should NOT emit per-item events — only the single
	// PREventOpened baseline.
	pr.Comments = []PRComment{{ID: 1, Author: "x", CreatedAt: pr.UpdatedAt}}
	pr.Reviews = []PRReview{{ID: 100, Author: "y", State: PRReviewApproved, SubmittedAt: pr.UpdatedAt}}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewByNumber[42] = pr

	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	require.Len(t, sink.events, 1, "cold-start should emit exactly one PREventOpened")
	assert.Equal(t, PREventOpened, sink.events[0].Type)
	assert.Equal(t, "run-abc", sink.events[0].RunID)
	assert.Equal(t, 42, sink.events[0].PRNumber)

	saved := sink.saved["run-abc"]
	assert.Equal(t, 42, saved.PRNumber)
	assert.Equal(t, PRStateOpen, saved.LastState)
	assert.True(t, pr.UpdatedAt.Equal(saved.LastObservedUpdAt))
	assert.Equal(t, []int64{1}, saved.SeenCommentIDs, "cold-start comments should be marked seen")
	assert.Equal(t, []int64{100}, saved.SeenReviewIDs, "cold-start reviews should be marked seen")
}

func TestPoller_NoPR_NoEvents(t *testing.T) {
	client := newFakePRClient()
	// no PR configured for the branch
	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	assert.Empty(t, sink.events)
	assert.Empty(t, sink.saved, "no PR should mean no state save")
	assert.Empty(t, client.viewCalls, "no PR means no ViewPR needed")
}

func TestPoller_ShortCircuit_UpdatedAtUnchanged(t *testing.T) {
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

	assert.Empty(t, sink.events, "unchanged updatedAt should emit no events")
	assert.Empty(t, sink.saved, "unchanged updatedAt should persist nothing new")
	assert.Empty(t, client.viewCalls, "short-circuit must bypass ViewPR")
}

func TestPoller_NewComments_EmitsPerID(t *testing.T) {
	pr := basePR()
	pr.UpdatedAt = pr.UpdatedAt.Add(time.Minute) // triggers the non-short-circuit path
	pr.Comments = []PRComment{
		{ID: 1, Author: "a", Body: "old", CreatedAt: pr.UpdatedAt.Add(-time.Hour)},
		{ID: 2, Author: "b", Body: "new1", CreatedAt: pr.UpdatedAt.Add(-time.Minute)},
		{ID: 3, Author: "c", Body: "new2", CreatedAt: pr.UpdatedAt},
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
			LastObservedUpdAt: pr.UpdatedAt.Add(-time.Hour),
			SeenCommentIDs:    []int64{1},
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	// Expect one event per NEW comment (IDs 2 and 3); ID 1 was seen.
	var commentEvents []int64
	for _, ev := range sink.events {
		if ev.Type == PREventComment {
			commentEvents = append(commentEvents, ev.CommentID)
		}
	}
	assert.ElementsMatch(t, []int64{2, 3}, commentEvents)

	saved := sink.saved["run-abc"]
	assert.Equal(t, []int64{1, 2, 3}, saved.SeenCommentIDs, "all three comment IDs should be marked seen")
}

func TestPoller_NewReviews_EmitsPerID(t *testing.T) {
	pr := basePR()
	pr.UpdatedAt = pr.UpdatedAt.Add(time.Minute)
	pr.Reviews = []PRReview{
		{ID: 100, Author: "a", State: PRReviewCommented, SubmittedAt: pr.UpdatedAt},
		{ID: 101, Author: "b", State: PRReviewApproved, SubmittedAt: pr.UpdatedAt},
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
			LastObservedUpdAt: pr.UpdatedAt.Add(-time.Hour),
			SeenReviewIDs:     []int64{100},
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	var reviewEvents []int64
	for _, ev := range sink.events {
		if ev.Type == PREventReview {
			reviewEvents = append(reviewEvents, ev.ReviewID)
		}
	}
	assert.Equal(t, []int64{101}, reviewEvents, "only the new review ID should emit")

	saved := sink.saved["run-abc"]
	assert.Equal(t, []int64{100, 101}, saved.SeenReviewIDs)
}

func TestPoller_StateTransitions(t *testing.T) {
	tests := []struct {
		name      string
		prior     PRState
		current   PRState
		wantEvent PollerEventType
		noEvent   bool
	}{
		{name: "open to merged", prior: PRStateOpen, current: PRStateMerged, wantEvent: PREventMerged},
		{name: "open to closed", prior: PRStateOpen, current: PRStateClosed, wantEvent: PREventClosed},
		{name: "closed to open (reopen)", prior: PRStateClosed, current: PRStateOpen, wantEvent: PREventReopened},
		{name: "open stays open", prior: PRStateOpen, current: PRStateOpen, noEvent: true},
		{name: "merged stays merged", prior: PRStateMerged, current: PRStateMerged, noEvent: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pr := basePR()
			pr.State = tt.current
			pr.UpdatedAt = pr.UpdatedAt.Add(time.Minute)

			client := newFakePRClient()
			client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
			client.viewByNumber[pr.Number] = pr

			sink := newFakeStateSink(RunSnapshot{
				RunID:  "run-abc",
				Branch: "honeycomb/run-abc",
				LastObservedPR: PRPersistedState{
					PRNumber:          pr.Number,
					LastState:         tt.prior,
					LastObservedUpdAt: pr.UpdatedAt.Add(-time.Hour),
				},
			})

			poller := NewPoller(client, sink)
			require.NoError(t, poller.Poll(t.Context()))

			var kinds []PollerEventType
			for _, ev := range sink.events {
				kinds = append(kinds, ev.Type)
			}
			if tt.noEvent {
				assert.Empty(t, kinds, "same-state observation should emit no transition")
				return
			}
			assert.Contains(t, kinds, tt.wantEvent)
		})
	}
}

func TestPoller_EmitsEventsBeforeSaveState(t *testing.T) {
	// Regression guard for the idempotency contract in hc-4ni.1:
	// events MUST be emitted before the new snapshot is persisted, so a
	// crash between the two re-emits rather than silently dropping.
	pr := basePR()
	pr.UpdatedAt = pr.UpdatedAt.Add(time.Minute)
	pr.Comments = []PRComment{{ID: 7, Author: "a", Body: "new", CreatedAt: pr.UpdatedAt}}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewByNumber[pr.Number] = pr

	// Custom sink that records the order of calls so we can assert
	// emit-before-save explicitly.
	type call struct {
		kind string
		id   int64
	}
	var calls []call
	sink := &orderedSink{
		runs: []RunSnapshot{{
			RunID:  "run-abc",
			Branch: "honeycomb/run-abc",
			LastObservedPR: PRPersistedState{
				PRNumber:          pr.Number,
				LastState:         pr.State,
				LastObservedUpdAt: pr.UpdatedAt.Add(-time.Hour),
				SeenCommentIDs:    []int64{},
			},
		}},
		record: func(kind string, id int64) {
			calls = append(calls, call{kind, id})
		},
	}

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	require.GreaterOrEqual(t, len(calls), 2)
	assert.Equal(t, "emit", calls[0].kind, "first call should be EmitEvent")
	assert.Equal(t, "save", calls[len(calls)-1].kind, "final call should be SaveState")
}

// orderedSink records emit/save in call order so the ordering guarantee
// can be asserted explicitly.
type orderedSink struct {
	runs   []RunSnapshot
	record func(kind string, id int64)
}

func (o *orderedSink) ActiveRuns(_ context.Context) ([]RunSnapshot, error) {
	return o.runs, nil
}
func (o *orderedSink) SaveState(_ context.Context, _ string, _ PRPersistedState) error {
	o.record("save", 0)
	return nil
}
func (o *orderedSink) EmitEvent(_ context.Context, ev PollerEvent) {
	o.record("emit", ev.CommentID)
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
	_, ok := sink.saved["run-ok"]
	assert.True(t, ok, "run-ok should have been saved despite run-bad failing")
	assert.NotEmpty(t, sink.events)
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

func TestPoller_MergedTransition_CarriesMergeCommitOID(t *testing.T) {
	// hc-4ni.1 requires that pr_merged events carry the merge commit
	// OID gh reports — downstream consumers (worktree reaper, knowledge
	// stage) need it to pin to the exact landed commit rather than
	// re-deriving it from the moving branch tip.
	pr := basePR()
	pr.State = PRStateMerged
	pr.MergeCommitOID = "deadbeefcafe1234"
	pr.UpdatedAt = pr.UpdatedAt.Add(time.Minute)

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewByNumber[pr.Number] = pr

	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
		LastObservedPR: PRPersistedState{
			PRNumber:          pr.Number,
			LastState:         PRStateOpen,
			LastObservedUpdAt: pr.UpdatedAt.Add(-time.Hour),
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	var merged *PollerEvent
	for i := range sink.events {
		if sink.events[i].Type == PREventMerged {
			merged = &sink.events[i]
			break
		}
	}
	require.NotNil(t, merged, "open->merged should emit PREventMerged")
	assert.Equal(t, "deadbeefcafe1234", merged.MergeCommitOID,
		"merge events must surface the gh-reported merge commit OID")
}

func TestPoller_StatusCheck_EmitsOnFirstTerminalConclusion(t *testing.T) {
	// A check that newly transitions to a terminal Conclusion should
	// emit one PREventStatusCheck. A check still in flight (empty
	// Conclusion) should emit nothing.
	completedAt := time.Date(2026, 4, 22, 10, 30, 0, 0, time.UTC)
	pr := basePR()
	pr.UpdatedAt = pr.UpdatedAt.Add(time.Minute)
	pr.StatusChecks = []PRStatusCheck{
		{Name: "build", Conclusion: PRCheckSuccess, DetailsURL: "https://ci/1", CompletedAt: completedAt},
		{Name: "test", Conclusion: ""}, // in flight: should NOT emit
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
			LastObservedUpdAt: pr.UpdatedAt.Add(-time.Hour),
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	var checkEvents []PollerEvent
	for _, ev := range sink.events {
		if ev.Type == PREventStatusCheck {
			checkEvents = append(checkEvents, ev)
		}
	}
	require.Len(t, checkEvents, 1, "only the terminal check should emit")
	assert.Equal(t, "build", checkEvents[0].CheckName)
	assert.Equal(t, PRCheckSuccess, checkEvents[0].CheckConclusion)
	assert.Equal(t, "https://ci/1", checkEvents[0].CheckDetailsURL)
	assert.True(t, completedAt.Equal(checkEvents[0].Timestamp),
		"event timestamp should track completedAt when present")

	saved := sink.saved["run-abc"]
	assert.Equal(t, []string{"build"}, saved.CompletedCheckNames,
		"only terminally-completed checks belong in the dedup set")
}

func TestPoller_StatusCheck_DedupesAcrossPolls(t *testing.T) {
	// Same terminal conclusion observed twice should emit exactly once.
	pr := basePR()
	pr.UpdatedAt = pr.UpdatedAt.Add(time.Minute)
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
			PRNumber:            pr.Number,
			LastState:           pr.State,
			LastObservedUpdAt:   pr.UpdatedAt.Add(-time.Hour),
			CompletedCheckNames: []string{"build"}, // already emitted
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	for _, ev := range sink.events {
		assert.NotEqual(t, PREventStatusCheck, ev.Type,
			"already-completed checks must not re-emit")
	}
}

func TestPoller_StatusCheck_RerunResetsAndReFires(t *testing.T) {
	// A check that flips back to in-flight (gh emits empty Conclusion
	// during a rerun) should drop out of the persisted set so a fresh
	// terminal conclusion fires the event again on the next poll.
	pr := basePR()
	pr.UpdatedAt = pr.UpdatedAt.Add(time.Minute)
	// Currently in-flight: empty Conclusion
	pr.StatusChecks = []PRStatusCheck{
		{Name: "build", Conclusion: ""},
	}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewByNumber[pr.Number] = pr

	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
		LastObservedPR: PRPersistedState{
			PRNumber:            pr.Number,
			LastState:           pr.State,
			LastObservedUpdAt:   pr.UpdatedAt.Add(-time.Hour),
			CompletedCheckNames: []string{"build"}, // was completed previously
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	saved := sink.saved["run-abc"]
	assert.Empty(t, saved.CompletedCheckNames,
		"a check that flipped back to in-flight should drop out of the dedup set")
}

func TestPoller_StatusCheck_ColdStartDoesNotEmit(t *testing.T) {
	// Cold-start: capture the baseline without spamming events for
	// every historical CI run.
	pr := basePR()
	pr.StatusChecks = []PRStatusCheck{
		{Name: "build", Conclusion: PRCheckSuccess},
		{Name: "test", Conclusion: PRCheckFailure},
	}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewByNumber[pr.Number] = pr

	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	for _, ev := range sink.events {
		assert.NotEqual(t, PREventStatusCheck, ev.Type,
			"cold-start should not emit status-check events")
	}
	saved := sink.saved["run-abc"]
	assert.ElementsMatch(t, []string{"build", "test"}, saved.CompletedCheckNames,
		"cold-start should still mark historical checks as seen")
}

func TestPoller_StatusCheck_EmitsWhenUpdatedAtUnchanged(t *testing.T) {
	// Regression guard: gh's PR updatedAt does NOT bump when a status
	// check reaches a terminal conclusion on the head commit. If the
	// poller short-circuits on updatedAt alone, a newly-green (or
	// newly-red) check is silently dropped and PREventStatusCheck never
	// fires. The short-circuit must also consider the terminal-check
	// name set carried in ListPRs' statusCheckRollup.
	pr := basePR()
	// NOTE: UpdatedAt is left EQUAL to what the persisted state records.
	// A newly-terminal "build" check appears on this poll that was not
	// in the persisted CompletedCheckNames set.
	pr.StatusChecks = []PRStatusCheck{
		{Name: "build", Conclusion: PRCheckSuccess, DetailsURL: "https://ci/42"},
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
			LastObservedUpdAt: pr.UpdatedAt, // intentionally equal — the bug case
			// CompletedCheckNames empty: "build" has not been seen before.
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	var checkEvents []PollerEvent
	for _, ev := range sink.events {
		if ev.Type == PREventStatusCheck {
			checkEvents = append(checkEvents, ev)
		}
	}
	require.Len(t, checkEvents, 1,
		"a newly-terminal check must emit even when the PR's updatedAt is unchanged")
	assert.Equal(t, "build", checkEvents[0].CheckName)
	assert.Equal(t, PRCheckSuccess, checkEvents[0].CheckConclusion)
	assert.Equal(t, "https://ci/42", checkEvents[0].CheckDetailsURL)

	assert.NotEmpty(t, client.viewCalls,
		"status-check change should force ViewPR even when updatedAt matches")
	saved := sink.saved["run-abc"]
	assert.Equal(t, []string{"build"}, saved.CompletedCheckNames,
		"the newly-emitted check must be persisted in the dedup set")
}

func TestPoller_StatusCheck_ShortCircuitsWhenRollupUnchanged(t *testing.T) {
	// Complement of EmitsWhenUpdatedAtUnchanged: if both updatedAt AND
	// the terminal-check set match the persisted snapshot, the poller
	// must stay on the cheap path (no ViewPR, no events, no save).
	// Guards against an over-eager fix that always fetches when any
	// status check is present.
	pr := basePR()
	pr.StatusChecks = []PRStatusCheck{
		{Name: "build", Conclusion: PRCheckSuccess},
	}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	// Intentionally unset viewByNumber so a stray ViewPR fails loudly.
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

	assert.Empty(t, sink.events, "unchanged updatedAt + unchanged rollup => no events")
	assert.Empty(t, sink.saved, "unchanged updatedAt + unchanged rollup => no state save")
	assert.Empty(t, client.viewCalls, "short-circuit must still bypass ViewPR")
}

func TestPoller_StatusCheck_LegacyPendingDoesNotDedupLaterTerminal(t *testing.T) {
	// Regression guard for the legacy-commit-status PENDING bug:
	//
	//   - Tick 1: gh reports a legacy status with state=PENDING. After
	//     client normalisation this must arrive at the poller with an
	//     empty Conclusion (the in-flight signal), so diffAndEmit must
	//     NOT persist the check name in CompletedCheckNames and must
	//     NOT emit a pr_status_check event.
	//
	//   - Tick 2 (simulated by running a fresh Poll against the state
	//     Tick 1 saved): the legacy status is now SUCCESS. The check
	//     name is absent from CompletedCheckNames, so dedup doesn't
	//     suppress it, and a single pr_status_check event fires.
	//
	// Before the toPRStatusCheck fix, Tick 1 would have leaked
	// Conclusion="PENDING" through and persisted the name as
	// "completed", silently dropping the Tick-2 SUCCESS event.
	prPending := basePR()
	prPending.UpdatedAt = prPending.UpdatedAt.Add(time.Minute)
	prPending.StatusChecks = []PRStatusCheck{
		// This mirrors the client's normalised output for a gh legacy
		// status with state=PENDING: empty Conclusion == in-flight.
		{Name: "legacy/lint", Conclusion: ""},
	}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{prPending}
	client.viewByNumber[prPending.Number] = prPending

	// Prior state deliberately reflects a cold baseline where the PR is
	// already known (so the comment / review baselines don't fire), but
	// no checks have terminally completed yet.
	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
		LastObservedPR: PRPersistedState{
			PRNumber:          prPending.Number,
			LastState:         prPending.State,
			LastObservedUpdAt: prPending.UpdatedAt.Add(-time.Hour),
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	// Tick 1 invariants: nothing terminal observed, nothing persisted.
	for _, ev := range sink.events {
		assert.NotEqual(t, PREventStatusCheck, ev.Type,
			"legacy PENDING must not emit a status-check event on its own")
	}
	savedAfterPending := sink.saved["run-abc"]
	assert.Empty(t, savedAfterPending.CompletedCheckNames,
		"legacy PENDING must not be persisted as a completed check")

	// Tick 2: the same check now reports SUCCESS. Feed the new state
	// through a fresh Poll and reuse the Tick-1 persisted state as the
	// snapshot baseline (mirrors how the broker hands observations to
	// the poller across ticks).
	prSuccess := prPending
	prSuccess.StatusChecks = []PRStatusCheck{
		{Name: "legacy/lint", Conclusion: PRCheckSuccess, DetailsURL: "https://legacy/lint"},
	}
	prSuccess.UpdatedAt = prPending.UpdatedAt.Add(time.Minute)
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{prSuccess}
	client.viewByNumber[prSuccess.Number] = prSuccess

	sink.runs = []RunSnapshot{{
		RunID:          "run-abc",
		Branch:         "honeycomb/run-abc",
		LastObservedPR: savedAfterPending,
	}}
	// Reset event/save buffers so the Tick-2 assertions are unambiguous.
	sink.events = nil
	sink.saved = make(map[string]PRPersistedState)

	require.NoError(t, poller.Poll(t.Context()))

	var checkEvents []PollerEvent
	for _, ev := range sink.events {
		if ev.Type == PREventStatusCheck {
			checkEvents = append(checkEvents, ev)
		}
	}
	require.Len(t, checkEvents, 1,
		"legacy PENDING -> SUCCESS transition must emit exactly one status-check event")
	assert.Equal(t, "legacy/lint", checkEvents[0].CheckName)
	assert.Equal(t, PRCheckSuccess, checkEvents[0].CheckConclusion)
	savedAfterSuccess := sink.saved["run-abc"]
	assert.Equal(t, []string{"legacy/lint"}, savedAfterSuccess.CompletedCheckNames)
}

func TestPoller_StatusCheck_EmitsOnFlipBackToInFlight(t *testing.T) {
	// When a previously-terminal check re-enters the in-flight state
	// (empty Conclusion after a rerun), the terminal-check set shrinks
	// relative to persisted state. The poller must detect this even
	// when updatedAt is unchanged and update the dedup set so a fresh
	// terminal conclusion on the next poll fires the event again.
	pr := basePR()
	pr.StatusChecks = []PRStatusCheck{
		{Name: "build", Conclusion: ""}, // in-flight after rerun
	}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewByNumber[pr.Number] = pr

	sink := newFakeStateSink(RunSnapshot{
		RunID:  "run-abc",
		Branch: "honeycomb/run-abc",
		LastObservedPR: PRPersistedState{
			PRNumber:            pr.Number,
			LastState:           pr.State,
			LastObservedUpdAt:   pr.UpdatedAt, // intentionally equal — the bug case
			CompletedCheckNames: []string{"build"},
		},
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	for _, ev := range sink.events {
		assert.NotEqual(t, PREventStatusCheck, ev.Type,
			"flip-back to in-flight should drop the name but not emit a new event")
	}
	saved := sink.saved["run-abc"]
	assert.Empty(t, saved.CompletedCheckNames,
		"a check that flipped back to in-flight must drop out of the dedup set")
}

func TestPoller_MultipleRuns_DeterministicSavedIDs(t *testing.T) {
	// A tick over two runs should save both and the seen-id lists
	// should be sorted and stable across repeated polls.
	prA := basePR()
	prA.Number = 10
	prA.HeadRefName = "honeycomb/run-A"
	prA.Comments = []PRComment{{ID: 3}, {ID: 1}, {ID: 2}}

	prB := basePR()
	prB.Number = 20
	prB.HeadRefName = "honeycomb/run-B"
	prB.Reviews = []PRReview{{ID: 300, State: PRReviewApproved}, {ID: 100, State: PRReviewCommented}}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-A"] = []PRSnapshot{prA}
	client.listByBranch["honeycomb/run-B"] = []PRSnapshot{prB}
	client.viewByNumber[10] = prA
	client.viewByNumber[20] = prB

	sink := newFakeStateSink(
		RunSnapshot{RunID: "run-A", Branch: "honeycomb/run-A"},
		RunSnapshot{RunID: "run-B", Branch: "honeycomb/run-B"},
	)

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	assert.Equal(t, []int64{1, 2, 3}, sink.saved["run-A"].SeenCommentIDs)
	assert.Equal(t, []int64{100, 300}, sink.saved["run-B"].SeenReviewIDs)
}

// TestPoller_RetargetsToDifferentPR pins the Copilot nit on the
// baseline-reset predicate. If a run's branch previously tracked PR X
// and now points at PR Y (force-push to a new PR, or gh pr list
// picking a different matching PR after the original closed), the
// poller must treat the new PR as a cold-start for this run: emit
// PREventOpened for Y, mark current comments/reviews/checks as the
// baseline without per-item events. Without the PRNumber!=PRNumber
// branch in baselineReset, the new PR's activity would be diffed
// against X's SeenCommentIDs / SeenReviewIDs / CompletedCheckNames —
// historical activity on Y would leak out as fresh events, and the
// expected PREventOpened for Y would be skipped because prior is
// non-zero.
func TestPoller_RetargetsToDifferentPR(t *testing.T) {
	// Prior state: saw PR #42 with some history.
	priorUpdated := time.Date(2026, 4, 22, 9, 0, 0, 0, time.UTC)
	prior := PRPersistedState{
		PRNumber:            42,
		LastState:           PRStateClosed,
		LastObservedUpdAt:   priorUpdated,
		SeenCommentIDs:      []int64{1, 2, 3},
		SeenReviewIDs:       []int64{100, 101},
		CompletedCheckNames: []string{"ci"},
	}

	// Current observation: branch now maps to a different PR #99, with
	// its own historical comments / reviews / status checks (shared IDs
	// with the previous PR to prove dedup-by-prior-set would leak).
	pr := basePR()
	pr.Number = 99
	pr.UpdatedAt = priorUpdated.Add(time.Hour)
	pr.Comments = []PRComment{
		{ID: 1, Author: "a", CreatedAt: pr.UpdatedAt},
		{ID: 2, Author: "b", CreatedAt: pr.UpdatedAt},
	}
	pr.Reviews = []PRReview{
		{ID: 100, Author: "c", State: PRReviewApproved, SubmittedAt: pr.UpdatedAt},
	}
	pr.StatusChecks = []PRStatusCheck{
		{Name: "ci", Conclusion: "SUCCESS", CompletedAt: pr.UpdatedAt},
	}

	client := newFakePRClient()
	client.listByBranch["honeycomb/run-abc"] = []PRSnapshot{pr}
	client.viewByNumber[99] = pr

	sink := newFakeStateSink(RunSnapshot{
		RunID:          "run-abc",
		Branch:         "honeycomb/run-abc",
		LastObservedPR: prior,
	})

	poller := NewPoller(client, sink)
	require.NoError(t, poller.Poll(t.Context()))

	// Exactly one event must fire: PREventOpened for the new PR.
	// Per-item events for comments / reviews / status checks must be
	// suppressed on a baseline reset, identical to the cold-start
	// contract — otherwise retargeting would flood observers with
	// historical activity on the new PR.
	require.Len(t, sink.events, 1,
		"re-targeting to a different PR must emit exactly one PREventOpened baseline event")
	assert.Equal(t, PREventOpened, sink.events[0].Type)
	assert.Equal(t, 99, sink.events[0].PRNumber,
		"PREventOpened must carry the NEW PR number, not the previously tracked one")

	// Persisted state must reflect the new PR's full observation.
	saved := sink.saved["run-abc"]
	assert.Equal(t, 99, saved.PRNumber)
	assert.Equal(t, []int64{1, 2}, saved.SeenCommentIDs,
		"seen comments must be the new PR's set, not inherited from the old one")
	assert.Equal(t, []int64{100}, saved.SeenReviewIDs)
	assert.Equal(t, []string{"ci"}, saved.CompletedCheckNames)
}
