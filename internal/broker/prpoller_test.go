package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// memRunStore is a minimal in-memory RunStore used by the sink tests.
// Only the methods the sink exercises are implemented; the rest return
// nil/zero so the interface is satisfied without accidentally covering
// behaviour that isn't under test.
type memRunStore struct {
	records map[string]RunRecord
	getErr  error
	upErr   error
}

func newMemStore(records ...RunRecord) *memRunStore {
	m := &memRunStore{records: make(map[string]RunRecord)}
	for _, r := range records {
		m.records[r.RunID] = r
	}
	return m
}

func (m *memRunStore) Upsert(_ context.Context, r RunRecord) error {
	if m.upErr != nil {
		return m.upErr
	}
	m.records[r.RunID] = r
	return nil
}

func (m *memRunStore) Active(_ context.Context) ([]RunRecord, error) {
	out := make([]RunRecord, 0, len(m.records))
	for _, r := range m.records {
		if !isTerminalState(r.State) {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memRunStore) Get(_ context.Context, id string) (RunRecord, error) {
	if m.getErr != nil {
		return RunRecord{}, m.getErr
	}
	r, ok := m.records[id]
	if !ok {
		return RunRecord{}, ErrRunNotFound
	}
	return r, nil
}

func (m *memRunStore) List(context.Context, RunFilter) ([]RunRecord, error) {
	return nil, nil
}

func (m *memRunStore) RecordStage(context.Context, StageRecord) error { return nil }
func (m *memRunStore) StageHistory(context.Context, string) ([]StageRecord, error) {
	return nil, nil
}
func (m *memRunStore) RecordVerdict(context.Context, Verdict) error { return nil }
func (m *memRunStore) GateVerdict(context.Context, string, protocol.Stage, int) (Verdict, error) {
	return Verdict{}, ErrVerdictNotFound
}
func (m *memRunStore) RunVerdicts(context.Context, string) ([]Verdict, error) {
	return nil, nil
}

func TestPRPollerSink_ActiveRuns_SkipsTerminal(t *testing.T) {
	store := newMemStore(
		RunRecord{RunID: "run-active", TicketID: "t1", State: task.StateRunning},
		RunRecord{RunID: "run-done", TicketID: "t2", State: task.StateCompleted},
		RunRecord{RunID: "run-fail", TicketID: "t3", State: task.StateFailed},
	)

	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snaps, err := sink.ActiveRuns(t.Context())
	require.NoError(t, err)
	require.Len(t, snaps, 1, "terminal runs should be skipped")
	assert.Equal(t, "run-active", snaps[0].RunID)
	assert.Equal(t, "honeycomb/run-active", snaps[0].Branch)
}

func TestPRPollerSink_ActiveRuns_ProjectsPRState(t *testing.T) {
	observed := time.Date(2026, 4, 22, 10, 0, 0, 0, time.UTC)
	store := newMemStore(RunRecord{
		RunID: "run-1", TicketID: "t1",
		State: task.StateRunning,
		PRState: PRState{
			PRNumber:          42,
			LastState:         "open",
			LastObservedUpdAt: observed,
			SeenCommentIDs:    []int64{1, 2},
			SeenReviewIDs:     []int64{100},
		},
	})

	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	snaps, err := sink.ActiveRuns(t.Context())
	require.NoError(t, err)
	require.Len(t, snaps, 1)
	got := snaps[0].LastObservedPR
	assert.Equal(t, 42, got.PRNumber)
	assert.Equal(t, github.PRStateOpen, got.LastState)
	assert.True(t, got.LastObservedUpdAt.Equal(observed))
	assert.Equal(t, []int64{1, 2}, got.SeenCommentIDs)
	assert.Equal(t, []int64{100}, got.SeenReviewIDs)
}

func TestPRPollerSink_SaveState_PreservesOtherFields(t *testing.T) {
	// Setting PRState on an existing record must NOT wipe stage, ticket,
	// or the current-slot message IDs. This is the regression the sink's
	// Get-then-Upsert dance prevents.
	store := newMemStore(RunRecord{
		RunID:                "run-1",
		TicketID:             "ticket-42",
		State:                task.StateRunning,
		Stage:                protocol.StageImplement,
		GateIndex:            2,
		RetryCount:           1,
		CurrentStageResultID: "<stage-1@local>",
		CurrentGateResultID:  "<gate-1@local>",
	})

	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	newState := github.PRPersistedState{
		PRNumber:          99,
		LastState:         github.PRStateMerged,
		LastObservedUpdAt: time.Now(),
	}
	require.NoError(t, sink.SaveState(t.Context(), "run-1", newState))

	got := store.records["run-1"]
	// PRState updated
	assert.Equal(t, 99, got.PRState.PRNumber)
	assert.Equal(t, "merged", got.PRState.LastState)
	// Other fields preserved
	assert.Equal(t, "ticket-42", got.TicketID)
	assert.Equal(t, protocol.StageImplement, got.Stage)
	assert.Equal(t, 2, got.GateIndex)
	assert.Equal(t, 1, got.RetryCount)
	assert.Equal(t, "<stage-1@local>", got.CurrentStageResultID)
	assert.Equal(t, "<gate-1@local>", got.CurrentGateResultID)
}

func TestPRPollerSink_SaveState_SwallowsRunNotFound(t *testing.T) {
	// A run pruned between ActiveRuns and SaveState should not fail the
	// tick — the poller's joined error would surface it at WARN for a
	// perfectly expected race.
	store := newMemStore()
	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	err := sink.SaveState(t.Context(), "run-missing", github.PRPersistedState{PRNumber: 1})
	assert.NoError(t, err)
}

func TestPRPollerSink_SaveState_PropagatesOtherGetErrors(t *testing.T) {
	store := newMemStore()
	store.getErr = errors.New("dolt down")
	sink := NewPRPollerSink(store, func(BrokerEvent) {})
	err := sink.SaveState(t.Context(), "run-1", github.PRPersistedState{PRNumber: 1})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dolt down")
}

func TestPRPollerSink_EmitEvent_MapsEveryEventType(t *testing.T) {
	store := newMemStore(RunRecord{
		RunID: "run-1", TicketID: "t1",
		State: task.StateRunning, Stage: protocol.StageImplement,
	})

	tests := []struct {
		name       string
		pollerType github.PollerEventType
		brokerType BrokerEventType
	}{
		{"opened", github.PREventOpened, EventPROpened},
		{"merged", github.PREventMerged, EventPRMerged},
		{"closed", github.PREventClosed, EventPRClosed},
		{"reopened", github.PREventReopened, EventPRReopened},
		{"commented", github.PREventComment, EventPRCommented},
		{"reviewed", github.PREventReview, EventPRReviewed},
		{"status_check", github.PREventStatusCheck, EventPRStatusCheck},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured BrokerEvent
			sink := NewPRPollerSink(store, func(e BrokerEvent) { captured = e })
			sink.EmitEvent(t.Context(), github.PollerEvent{
				Type:     tt.pollerType,
				RunID:    "run-1",
				PRNumber: 42,
				PR:       github.PRSnapshot{URL: "https://example/pull/42"},
			})
			assert.Equal(t, tt.brokerType, captured.Type)
			assert.Equal(t, "run-1", captured.TaskID)
			assert.Equal(t, "t1", captured.TicketID, "TicketID should be enriched from RunStore")
			assert.Equal(t, protocol.StageImplement, captured.Stage)
			assert.Equal(t, 42, captured.PRNumber)
			assert.Equal(t, "https://example/pull/42", captured.PRURL)
		})
	}
}

func TestPRPollerSink_EmitEvent_CommentAndReviewIDs(t *testing.T) {
	store := newMemStore(RunRecord{RunID: "run-1", TicketID: "t1"})
	var events []BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) { events = append(events, e) })

	sink.EmitEvent(t.Context(), github.PollerEvent{
		Type:      github.PREventComment,
		RunID:     "run-1",
		PRNumber:  1,
		CommentID: 99,
	})
	sink.EmitEvent(t.Context(), github.PollerEvent{
		Type:     github.PREventReview,
		RunID:    "run-1",
		PRNumber: 1,
		ReviewID: 200,
	})

	require.Len(t, events, 2)
	assert.Equal(t, int64(99), events[0].PRCommentID)
	assert.Zero(t, events[0].PRReviewID, "non-review event should not set PRReviewID")
	assert.Equal(t, int64(200), events[1].PRReviewID)
	assert.Zero(t, events[1].PRCommentID)
}

func TestPRPollerSink_EmitEvent_MergeCommitOIDPropagated(t *testing.T) {
	// Regression guard for the hc-4ni.1 review finding: pr_merged events
	// must carry the merge commit OID through to the broker observer.
	store := newMemStore(RunRecord{RunID: "run-1", TicketID: "t1"})
	var captured BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) { captured = e })

	sink.EmitEvent(t.Context(), github.PollerEvent{
		Type:           github.PREventMerged,
		RunID:          "run-1",
		PRNumber:       42,
		MergeCommitOID: "abcdef0123456789",
	})

	assert.Equal(t, EventPRMerged, captured.Type)
	assert.Equal(t, "abcdef0123456789", captured.PRMergeCommitOID,
		"merge events must surface the merge commit OID on the broker event")
}

func TestPRPollerSink_EmitEvent_StatusCheckFieldsPropagated(t *testing.T) {
	// pr_status_check events should round-trip the check name,
	// conclusion, and details URL so observers can render them
	// without re-fetching gh.
	store := newMemStore(RunRecord{RunID: "run-1", TicketID: "t1"})
	var captured BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) { captured = e })

	sink.EmitEvent(t.Context(), github.PollerEvent{
		Type:            github.PREventStatusCheck,
		RunID:           "run-1",
		PRNumber:        42,
		CheckName:       "build",
		CheckConclusion: github.PRCheckSuccess,
		CheckDetailsURL: "https://ci/build/1",
	})

	assert.Equal(t, EventPRStatusCheck, captured.Type)
	assert.Equal(t, "build", captured.PRCheckName)
	assert.Equal(t, "SUCCESS", captured.PRCheckConclusion,
		"check conclusion should round-trip as the gh-emitted uppercase string")
	assert.Equal(t, "https://ci/build/1", captured.PRCheckDetailsURL)
}

func TestPRPollerSink_EmitEvent_MissingRunStillEmits(t *testing.T) {
	// A PR event for a run that no longer exists in the store should
	// still emit (the broker may have already pruned the run). We want
	// the observer to see the event; enrichment is best-effort.
	store := newMemStore()
	var captured BrokerEvent
	sink := NewPRPollerSink(store, func(e BrokerEvent) { captured = e })

	sink.EmitEvent(t.Context(), github.PollerEvent{
		Type:     github.PREventMerged,
		RunID:    "run-gone",
		PRNumber: 7,
	})
	assert.Equal(t, EventPRMerged, captured.Type)
	assert.Equal(t, "run-gone", captured.TaskID)
	assert.Empty(t, captured.TicketID)
}

func TestBranchForRun(t *testing.T) {
	assert.Equal(t, "", branchForRun(""))
	assert.Equal(t, "honeycomb/run-abc", branchForRun("run-abc"))
}

func TestIsTerminalState(t *testing.T) {
	assert.True(t, isTerminalState(task.StateCompleted))
	assert.True(t, isTerminalState(task.StateFailed))
	assert.True(t, isTerminalState(task.StateCancelled))
	assert.False(t, isTerminalState(task.StateRunning))
	assert.False(t, isTerminalState(task.StateGated))
	assert.False(t, isTerminalState(task.StateQueued))
}

type fakeGithubRateLimit struct {
	rl  github.RateLimit
	err error
}

func (f *fakeGithubRateLimit) RateLimit(_ context.Context) (github.RateLimit, error) {
	return f.rl, f.err
}

func TestPRRateLimitProbeAdapter_ProjectsFields(t *testing.T) {
	resetAt := time.Date(2026, 4, 22, 12, 0, 0, 0, time.UTC)
	a := NewPRRateLimitProbeAdapter(&fakeGithubRateLimit{
		rl: github.RateLimit{
			Resource:  "core",
			Limit:     5000,
			Remaining: 4321,
			ResetAt:   resetAt,
		},
	})
	got, err := a.RateLimit(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "core", got.Resource)
	assert.Equal(t, 5000, got.Limit)
	assert.Equal(t, 4321, got.Remaining)
	assert.True(t, resetAt.Equal(got.ResetAt))
}

func TestPRRateLimitProbeAdapter_PropagatesError(t *testing.T) {
	a := NewPRRateLimitProbeAdapter(&fakeGithubRateLimit{err: errors.New("forbidden")})
	_, err := a.RateLimit(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "forbidden")
}

func TestPollerEventTypeToBroker_UnknownReturnsEmpty(t *testing.T) {
	// Regression guard: an unknown poller event type should round-trip
	// as empty string so observers can detect drift rather than
	// silently mapping to a plausible-looking default.
	got := pollerEventTypeToBroker(github.PollerEventType("pr_mystery"))
	assert.Empty(t, string(got))
}
