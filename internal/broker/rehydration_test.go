package broker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// fakePRViewer records every ViewPR call and returns a canned response
// keyed by PR number. A number with no entry returns errNoSuchPR so the
// rehydrator's error path is exercisable without spawning a real gh.
type fakePRViewer struct {
	mu        sync.Mutex
	byNumber  map[int]github.PRSnapshot
	errByNum  map[int]error
	callCount int
}

func (f *fakePRViewer) ViewPR(_ context.Context, number int) (github.PRSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.callCount++
	if err, ok := f.errByNum[number]; ok {
		return github.PRSnapshot{}, err
	}
	if snap, ok := f.byNumber[number]; ok {
		return snap, nil
	}
	return github.PRSnapshot{}, errNoSuchPR
}

var errNoSuchPR = errors.New("fake viewer: pr not found")

// fakeRehydrateStore is a minimal RunStore for rehydration tests. It
// tracks RunsNeedingCleanup and SetPRState calls so we can assert the
// rehydrator's reads and writes without pulling in the full DoltStore.
type fakeRehydrateStore struct {
	mu           sync.Mutex
	pending      []RunRecord
	setCalls     []setPRStateCall
	setErrByID   map[string]error
	listErr      error
	notFoundByID map[string]bool
}

type setPRStateCall struct {
	runID  string
	number int
	state  string
}

func (f *fakeRehydrateStore) RunsNeedingCleanup(context.Context) ([]RunRecord, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	out := make([]RunRecord, len(f.pending))
	copy(out, f.pending)
	return out, nil
}

func (f *fakeRehydrateStore) SetPRState(_ context.Context, runID string, number int, state string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.notFoundByID[runID] {
		return ErrRunNotFound
	}
	if err := f.setErrByID[runID]; err != nil {
		return err
	}
	f.setCalls = append(f.setCalls, setPRStateCall{runID: runID, number: number, state: state})
	return nil
}

// Remaining RunStore methods are no-ops: the rehydrator only touches
// RunsNeedingCleanup and SetPRState, but the interface requires the
// full surface.
func (*fakeRehydrateStore) Upsert(context.Context, RunRecord) error     { return nil }
func (*fakeRehydrateStore) Active(context.Context) ([]RunRecord, error) { return nil, nil }
func (*fakeRehydrateStore) Get(context.Context, string) (RunRecord, error) {
	return RunRecord{}, ErrRunNotFound
}
func (*fakeRehydrateStore) List(context.Context, RunFilter) ([]RunRecord, error) { return nil, nil }
func (*fakeRehydrateStore) RecordStage(context.Context, StageRecord) error       { return nil }
func (*fakeRehydrateStore) StageHistory(context.Context, string) ([]StageRecord, error) {
	return nil, nil
}
func (*fakeRehydrateStore) RecordVerdict(context.Context, Verdict) error { return nil }
func (*fakeRehydrateStore) GateVerdict(context.Context, string, protocol.Stage, int) (Verdict, error) {
	return Verdict{}, ErrVerdictNotFound
}
func (*fakeRehydrateStore) RunVerdicts(context.Context, string) ([]Verdict, error) {
	return nil, nil
}
func (*fakeRehydrateStore) AppendSeenCommentIDs(context.Context, string, []string) error {
	return nil
}
func (*fakeRehydrateStore) AppendSeenReviewIDs(context.Context, string, []string) error {
	return nil
}
func (*fakeRehydrateStore) BumpCommentIteration(context.Context, string, string) error {
	return nil
}
func (*fakeRehydrateStore) BumpCheckIteration(context.Context, string, string) error {
	return nil
}
func (*fakeRehydrateStore) SetMergeCleanupState(context.Context, string, CleanupState) error {
	return nil
}
func (*fakeRehydrateStore) RunsWithOpenPR(context.Context) ([]RunRecord, error) {
	return nil, nil
}

func TestRehydrate_PromotesMergedPR(t *testing.T) {
	store := &fakeRehydrateStore{
		pending: []RunRecord{{
			RunID:             "run-1",
			TicketID:          "hc-1",
			State:             task.StateCompleted,
			Stage:             protocol.StageCompound,
			MergeCleanupState: CleanupStatePending,
			PRState:           PRState{PRNumber: 42, LastState: string(github.PRStateOpen)},
			UpdatedAt:         time.Now(),
		}},
	}
	viewer := &fakePRViewer{
		byNumber: map[int]github.PRSnapshot{
			42: {Number: 42, State: github.PRStateMerged, Merged: true},
		},
	}
	res, err := Rehydrate(t.Context(), RehydrateOptions{
		Repo:   "myapp",
		Store:  store,
		Viewer: viewer,
	})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Inspected)
	assert.Equal(t, 1, res.Promoted)
	assert.Equal(t, 0, res.Errored)
	require.Len(t, store.setCalls, 1)
	assert.Equal(t, "run-1", store.setCalls[0].runID)
	assert.Equal(t, 42, store.setCalls[0].number)
	assert.Equal(t, string(github.PRStateMerged), store.setCalls[0].state)
}

func TestRehydrate_SkipsIneligibleRuns(t *testing.T) {
	store := &fakeRehydrateStore{
		pending: []RunRecord{
			// Already merged — cleanup agent owns this one.
			{RunID: "already-merged", TicketID: "hc-1", MergeCleanupState: CleanupStateTicketClosed,
				PRState: PRState{PRNumber: 1, LastState: string(github.PRStateMerged)}},
			// Cleanup complete — nothing to do.
			{RunID: "done", TicketID: "hc-2", MergeCleanupState: CleanupStateComplete,
				PRState: PRState{PRNumber: 2, LastState: string(github.PRStateMerged)}},
			// No PR number — never opened a PR.
			{RunID: "no-pr", TicketID: "hc-3", MergeCleanupState: CleanupStatePending,
				PRState: PRState{PRNumber: 0, LastState: ""}},
			// Empty run id — defensive.
			{RunID: "", TicketID: "hc-4", MergeCleanupState: CleanupStatePending,
				PRState: PRState{PRNumber: 99}},
		},
	}
	viewer := &fakePRViewer{} // no canned responses — any ViewPR call would error
	res, err := Rehydrate(t.Context(), RehydrateOptions{
		Repo:   "myapp",
		Store:  store,
		Viewer: viewer,
	})
	require.NoError(t, err)
	assert.Equal(t, 0, res.Inspected)
	assert.Equal(t, 0, res.Promoted)
	assert.Equal(t, 0, viewer.callCount, "viewer must not be called for ineligible runs")
	assert.Empty(t, store.setCalls)
}

func TestRehydrate_OpenPRLeftAlone(t *testing.T) {
	store := &fakeRehydrateStore{
		pending: []RunRecord{{
			RunID:             "run-1",
			MergeCleanupState: CleanupStatePending,
			PRState:           PRState{PRNumber: 42, LastState: string(github.PRStateOpen)},
		}},
	}
	viewer := &fakePRViewer{
		byNumber: map[int]github.PRSnapshot{
			42: {Number: 42, State: github.PRStateOpen},
		},
	}
	res, err := Rehydrate(t.Context(), RehydrateOptions{
		Repo:   "myapp",
		Store:  store,
		Viewer: viewer,
	})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Inspected)
	assert.Equal(t, 0, res.Promoted)
	assert.Empty(t, store.setCalls, "open PR must not trigger SetPRState")
}

func TestRehydrate_ViewErrorCountedNotFatal(t *testing.T) {
	store := &fakeRehydrateStore{
		pending: []RunRecord{
			{RunID: "flaky", MergeCleanupState: CleanupStatePending,
				PRState: PRState{PRNumber: 7, LastState: string(github.PRStateOpen)}},
			{RunID: "good", MergeCleanupState: CleanupStatePending,
				PRState: PRState{PRNumber: 8, LastState: string(github.PRStateOpen)}},
		},
	}
	viewer := &fakePRViewer{
		errByNum: map[int]error{7: errors.New("gh: transient")},
		byNumber: map[int]github.PRSnapshot{
			8: {Number: 8, State: github.PRStateMerged},
		},
	}
	res, err := Rehydrate(t.Context(), RehydrateOptions{
		Repo:   "myapp",
		Store:  store,
		Viewer: viewer,
	})
	require.NoError(t, err)
	assert.Equal(t, 2, res.Inspected)
	assert.Equal(t, 1, res.Promoted, "good run must still promote despite flaky sibling")
	assert.Equal(t, 1, res.Errored)
}

func TestRehydrate_ListErrorSurfaces(t *testing.T) {
	store := &fakeRehydrateStore{listErr: errors.New("dolt down")}
	viewer := &fakePRViewer{}
	_, err := Rehydrate(t.Context(), RehydrateOptions{
		Repo:   "myapp",
		Store:  store,
		Viewer: viewer,
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "list runs needing cleanup")
	assert.Equal(t, 0, viewer.callCount)
}

func TestRehydrate_ValidatesOptions(t *testing.T) {
	_, err := Rehydrate(t.Context(), RehydrateOptions{})
	require.Error(t, err)

	_, err = Rehydrate(t.Context(), RehydrateOptions{Store: &fakeRehydrateStore{}})
	require.Error(t, err)

	_, err = Rehydrate(t.Context(), RehydrateOptions{Store: &fakeRehydrateStore{}, Viewer: &fakePRViewer{}})
	require.Error(t, err, "empty repo must be rejected")
}

func TestRehydrate_ConcurrentPrunedRunIsNotAnError(t *testing.T) {
	store := &fakeRehydrateStore{
		pending: []RunRecord{{
			RunID:             "vanishing",
			MergeCleanupState: CleanupStatePending,
			PRState:           PRState{PRNumber: 99, LastState: string(github.PRStateOpen)},
		}},
		notFoundByID: map[string]bool{"vanishing": true},
	}
	viewer := &fakePRViewer{
		byNumber: map[int]github.PRSnapshot{
			99: {Number: 99, State: github.PRStateMerged},
		},
	}
	res, err := Rehydrate(t.Context(), RehydrateOptions{
		Repo:   "myapp",
		Store:  store,
		Viewer: viewer,
	})
	require.NoError(t, err)
	// Disappearing runs don't count as promoted OR errored: the
	// race is benign — the run was pruned between list and write.
	assert.Equal(t, 1, res.Inspected)
	assert.Equal(t, 0, res.Promoted)
	assert.Equal(t, 0, res.Errored)
}
