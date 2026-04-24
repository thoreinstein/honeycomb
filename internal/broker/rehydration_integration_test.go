//go:build integration

package broker_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/testutil"
	"github.com/theappiary/honeycomb/internal/testutil/dolttest"
	"github.com/theappiary/honeycomb/internal/ticket/github"
)

// integrationViewer is a minimal PRStateViewer usable inside the
// integration test without shelling out to gh. It hands back a canned
// snapshot keyed by PR number.
type integrationViewer struct {
	byNumber map[int]github.PRSnapshot
}

func (v *integrationViewer) ViewPR(_ context.Context, number int) (github.PRSnapshot, error) {
	if s, ok := v.byNumber[number]; ok {
		return s, nil
	}
	return github.PRSnapshot{}, assertNotFound{number: number}
}

type assertNotFound struct{ number int }

func (a assertNotFound) Error() string { return "pr not found in test viewer" }

// TestRehydrate_DoltIntegration_PromotesMergedRunsOnRestart is the
// end-to-end integration test for the daemon's boot-time rehydration.
// It simulates the crash/restart scenario the plan calls out:
//
//  1. Seed the Dolt store with a run whose PRState says "PR open,
//     cleanup pending" — the state a pre-daemon-downtime run would
//     be in on disk.
//  2. Call Rehydrate with a viewer that reports the PR as MERGED,
//     modelling what gh would return on daemon boot if the PR merged
//     while the daemon was offline.
//  3. Assert that the run's persisted PRState.LastState advanced to
//     "merged" so MergeCleanupAgent.reprocessStuck picks it up on
//     its next retry tick.
//
// Covered against the real DoltStore (not a fake) so the SetPRState
// path — which the plan called out as race-prone — is exercised
// alongside the rehydrator's control flow.
func TestRehydrate_DoltIntegration_PromotesMergedRunsOnRestart(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	// Seed: a completed run with an open PR and no cleanup progress.
	// A broker restart before merge leaves exactly this row on disk.
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID:    "run-rehydrate",
		TicketID: "hc-integration",
		State:    task.StateCompleted,
		Stage:    protocol.StageCompound,
		// CleanupStatePending — default (empty string).
		PRState: broker.PRState{
			PRNumber:  1234,
			LastState: string(github.PRStateOpen),
		},
		CreatedAt: now,
		UpdatedAt: now,
	}))

	viewer := &integrationViewer{
		byNumber: map[int]github.PRSnapshot{
			1234: {
				Number: 1234,
				State:  github.PRStateMerged,
				Merged: true,
			},
		},
	}

	res, err := broker.Rehydrate(ctx, broker.RehydrateOptions{
		Repo:   "honeycomb",
		Store:  store,
		Viewer: viewer,
	})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Inspected,
		"the seeded run must be the only eligible one")
	assert.Equal(t, 1, res.Promoted,
		"merged PR must advance the run's PRState")
	assert.Equal(t, 0, res.Errored)

	// Read the run back and assert the merged state landed.
	got, err := store.Get(ctx, "run-rehydrate")
	require.NoError(t, err)
	assert.Equal(t, string(github.PRStateMerged), got.PRState.LastState,
		"PRState.LastState must advance to merged so the cleanup agent resumes on its own ticker")
	assert.Equal(t, 1234, got.PRState.PRNumber,
		"PR number must survive the rehydration write")
	// MergeCleanupState must stay empty; rehydration only touches
	// pr_state, not merge_cleanup_state.
	assert.Equal(t, broker.CleanupStatePending, got.MergeCleanupState,
		"rehydration must not clobber cleanup state; the agent owns that column")
}

// TestRehydrate_DoltIntegration_OpenPRStaysOpen is the negative case:
// a PR that is still open on GitHub must NOT be promoted. Guards
// against a future bug where the viewer's success is accidentally
// treated as "always merged" — the test viewer returns a non-merged
// snapshot and the run's LastState must stay "open".
func TestRehydrate_DoltIntegration_OpenPRStaysOpen(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID:    "run-still-open",
		TicketID: "hc-open",
		State:    task.StateCompleted,
		Stage:    protocol.StageCompound,
		PRState: broker.PRState{
			PRNumber:  99,
			LastState: string(github.PRStateOpen),
		},
		CreatedAt: now,
		UpdatedAt: now,
	}))

	viewer := &integrationViewer{
		byNumber: map[int]github.PRSnapshot{
			99: {Number: 99, State: github.PRStateOpen},
		},
	}

	res, err := broker.Rehydrate(ctx, broker.RehydrateOptions{
		Repo:   "honeycomb",
		Store:  store,
		Viewer: viewer,
	})
	require.NoError(t, err)
	assert.Equal(t, 1, res.Inspected)
	assert.Equal(t, 0, res.Promoted, "open PR must not promote LastState")

	got, err := store.Get(ctx, "run-still-open")
	require.NoError(t, err)
	assert.Equal(t, string(github.PRStateOpen), got.PRState.LastState,
		"an open PR must leave LastState untouched")
}

// TestRehydrate_DoltIntegration_AlreadyMergedSkipped guards the
// eligibility filter: runs that already show LastState=merged on disk
// must be left alone, because MergeCleanupAgent's own retry ticker is
// the right owner for re-driving their cleanup. Double-writing here
// would be a correctness bug (no-op today, but forward-compatibility
// would be lost).
func TestRehydrate_DoltIntegration_AlreadyMergedSkipped(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID:             "run-already-merged",
		TicketID:          "hc-merged",
		State:             task.StateCompleted,
		Stage:             protocol.StageCompound,
		MergeCleanupState: broker.CleanupStateTicketClosed,
		PRState: broker.PRState{
			PRNumber:  42,
			LastState: string(github.PRStateMerged),
		},
		CreatedAt: now,
		UpdatedAt: now,
	}))

	// The viewer has no entry — if rehydration called ViewPR for this
	// run, the test would surface that as an errored increment.
	viewer := &integrationViewer{byNumber: nil}

	res, err := broker.Rehydrate(ctx, broker.RehydrateOptions{
		Repo:   "honeycomb",
		Store:  store,
		Viewer: viewer,
	})
	require.NoError(t, err)
	assert.Equal(t, 0, res.Inspected,
		"runs with LastState=merged must not be inspected")
	assert.Equal(t, 0, res.Errored)
}
