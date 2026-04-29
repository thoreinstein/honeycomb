//go:build integration

package broker_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/testutil"
	"github.com/theappiary/honeycomb/internal/testutil/dolttest"
)

func TestDoltStore_UpsertAndActive(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	// Write a row with GateIndex=1 AND the new slot columns populated so
	// the whole RunRecord surface is exercised on the round-trip.
	err := store.Upsert(ctx, broker.RunRecord{
		RunID: "run-abc", TicketID: "ticket-42",
		State: task.StateGated, Stage: protocol.StageReview,
		GateIndex:            1,
		CurrentStageResultID: "<stage-abc@honeycomb.local>",
		CurrentGateResultID:  "<gate-abc@honeycomb.local>",
		CreatedAt:            now, UpdatedAt: now,
	})
	require.NoError(t, err)

	active, err := store.Active(ctx)
	require.NoError(t, err)
	require.Len(t, active, 1)
	assert.Equal(t, "run-abc", active[0].RunID)
	assert.Equal(t, task.StateGated, active[0].State)
	assert.Equal(t, 1, active[0].GateIndex, "gate_index should persist and read back")
	assert.Equal(t, "<stage-abc@honeycomb.local>", active[0].CurrentStageResultID)
	assert.Equal(t, "<gate-abc@honeycomb.local>", active[0].CurrentGateResultID)

	err = store.Upsert(ctx, broker.RunRecord{
		RunID: "run-abc", TicketID: "ticket-42",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		CreatedAt: now, UpdatedAt: time.Now().Truncate(time.Second),
	})
	require.NoError(t, err)

	active, err = store.Active(ctx)
	require.NoError(t, err)
	assert.Empty(t, active)
}

func TestDoltStore_Get(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	t.Run("missing row returns ErrRunNotFound", func(t *testing.T) {
		_, err := store.Get(ctx, "run-missing")
		require.Error(t, err)
		assert.True(t, errors.Is(err, broker.ErrRunNotFound),
			"expected ErrRunNotFound, got %v", err)
	})

	t.Run("roundtrips populated record", func(t *testing.T) {
		require.NoError(t, store.Upsert(ctx, broker.RunRecord{
			RunID: "run-get", TicketID: "ticket-1",
			State: task.StateRunning, Stage: protocol.StageImplement,
			GateIndex:            0,
			RetryCount:           2,
			CurrentStageResultID: "<stage-get@honeycomb.local>",
			CreatedAt:            now, UpdatedAt: now,
		}))

		got, err := store.Get(ctx, "run-get")
		require.NoError(t, err)
		assert.Equal(t, "run-get", got.RunID)
		assert.Equal(t, "ticket-1", got.TicketID)
		assert.Equal(t, task.StateRunning, got.State)
		assert.Equal(t, protocol.StageImplement, got.Stage)
		assert.Equal(t, 2, got.RetryCount)
		assert.Equal(t, "<stage-get@honeycomb.local>", got.CurrentStageResultID)
		assert.Empty(t, got.CurrentGateResultID, "unset gate slot should round-trip as empty string")
	})
}

func TestDoltStore_List(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()

	// Seed three runs with distinct ticket / state / stage / updated_at
	// so each filter predicate gets an independent assertion target.
	base := time.Now().Truncate(time.Second)
	runs := []broker.RunRecord{
		{
			RunID: "run-1", TicketID: "ticket-A",
			State: task.StateRunning, Stage: protocol.StageImplement,
			CreatedAt: base.Add(-3 * time.Minute), UpdatedAt: base.Add(-3 * time.Minute),
		},
		{
			RunID: "run-2", TicketID: "ticket-A",
			State: task.StateGated, Stage: protocol.StageReview,
			CreatedAt: base.Add(-2 * time.Minute), UpdatedAt: base.Add(-2 * time.Minute),
		},
		{
			RunID: "run-3", TicketID: "ticket-B",
			State: task.StateCompleted, Stage: protocol.StageCompound,
			CreatedAt: base.Add(-1 * time.Minute), UpdatedAt: base.Add(-1 * time.Minute),
		},
	}
	for _, r := range runs {
		require.NoError(t, store.Upsert(ctx, r))
	}

	t.Run("empty filter returns all, newest first", func(t *testing.T) {
		got, err := store.List(ctx, broker.RunFilter{})
		require.NoError(t, err)
		require.Len(t, got, 3)
		assert.Equal(t, "run-3", got[0].RunID, "updated_at DESC puts run-3 first")
		assert.Equal(t, "run-2", got[1].RunID)
		assert.Equal(t, "run-1", got[2].RunID)
	})

	t.Run("ticket filter", func(t *testing.T) {
		got, err := store.List(ctx, broker.RunFilter{TicketID: "ticket-A"})
		require.NoError(t, err)
		require.Len(t, got, 2)
		for _, r := range got {
			assert.Equal(t, "ticket-A", r.TicketID)
		}
	})

	t.Run("state filter with multiple values", func(t *testing.T) {
		got, err := store.List(ctx, broker.RunFilter{
			States: []task.State{task.StateRunning, task.StateGated},
		})
		require.NoError(t, err)
		require.Len(t, got, 2)
		// Ordering still newest first.
		assert.Equal(t, "run-2", got[0].RunID)
		assert.Equal(t, "run-1", got[1].RunID)
	})

	t.Run("stage filter", func(t *testing.T) {
		got, err := store.List(ctx, broker.RunFilter{Stage: protocol.StageReview})
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, "run-2", got[0].RunID)
	})

	t.Run("since_updated filter", func(t *testing.T) {
		got, err := store.List(ctx, broker.RunFilter{
			SinceUpdated: base.Add(-90 * time.Second),
		})
		require.NoError(t, err)
		require.Len(t, got, 1, "only run-3's updated_at is within the last 90s")
		assert.Equal(t, "run-3", got[0].RunID)
	})

	t.Run("limit caps returned rows", func(t *testing.T) {
		got, err := store.List(ctx, broker.RunFilter{Limit: 2})
		require.NoError(t, err)
		require.Len(t, got, 2)
		// DESC ordering + LIMIT 2 → the two newest runs.
		assert.Equal(t, "run-3", got[0].RunID)
		assert.Equal(t, "run-2", got[1].RunID)
	})

	t.Run("combined filter", func(t *testing.T) {
		got, err := store.List(ctx, broker.RunFilter{
			TicketID: "ticket-A",
			States:   []task.State{task.StateGated},
		})
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, "run-2", got[0].RunID)
	})
}

func TestDoltStore_StageHistory(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	base := time.Now().Truncate(time.Second)

	// Two dispatches of the same stage (retry scenario) plus a later
	// stage, so the DESC-by-StartedAt ordering is observable.
	records := []broker.StageRecord{
		{
			RunID: "run-hist", Stage: protocol.StageImplement,
			ResultMessageID: "<impl-1@honeycomb.local>",
			ExitCode:        1,
			StartedAt:       base.Add(-3 * time.Minute),
			EndedAt:         base.Add(-2*time.Minute - 30*time.Second),
		},
		{
			RunID: "run-hist", Stage: protocol.StageImplement,
			ResultMessageID: "<impl-2@honeycomb.local>",
			ExitCode:        0,
			StartedAt:       base.Add(-2 * time.Minute),
			EndedAt:         base.Add(-1*time.Minute - 30*time.Second),
		},
		{
			RunID: "run-hist", Stage: protocol.StageReview,
			ResultMessageID: "<review-1@honeycomb.local>",
			ExitCode:        0,
			StartedAt:       base.Add(-1 * time.Minute),
			EndedAt:         base.Add(-30 * time.Second),
		},
	}
	for _, r := range records {
		require.NoError(t, store.RecordStage(ctx, r))
	}

	got, err := store.StageHistory(ctx, "run-hist")
	require.NoError(t, err)
	require.Len(t, got, 3)

	// DESC by StartedAt: review, implement#2, implement#1.
	assert.Equal(t, protocol.StageReview, got[0].Stage)
	assert.Equal(t, protocol.StageImplement, got[1].Stage)
	assert.Equal(t, "<impl-2@honeycomb.local>", got[1].ResultMessageID,
		"second implement dispatch (newer) should come before the first")
	assert.Equal(t, protocol.StageImplement, got[2].Stage)
	assert.Equal(t, "<impl-1@honeycomb.local>", got[2].ResultMessageID)

	// Ended-at round-trips for completed dispatches.
	assert.False(t, got[0].EndedAt.IsZero(), "completed dispatch should carry ended_at")

	// Unknown run returns an empty slice, not an error.
	none, err := store.StageHistory(ctx, "run-missing")
	require.NoError(t, err)
	assert.Empty(t, none)
}

func TestDoltStore_StageHistory_InFlight(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	base := time.Now().Truncate(time.Second)

	// Only EndedAt-zero case — in-flight dispatches store NULL in
	// ended_at and should read back as a zero time.
	require.NoError(t, store.RecordStage(ctx, broker.StageRecord{
		RunID: "run-inflight", Stage: protocol.StageAnalyze,
		ResultMessageID: "<analyze@honeycomb.local>",
		ExitCode:        -1,
		StartedAt:       base,
	}))

	got, err := store.StageHistory(ctx, "run-inflight")
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, -1, got[0].ExitCode)
	assert.True(t, got[0].EndedAt.IsZero(), "in-flight dispatch should leave ended_at zero")
}

func TestDoltStore_GateVerdict(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	base := time.Now().Truncate(time.Second)

	t.Run("missing verdict returns ErrVerdictNotFound", func(t *testing.T) {
		_, err := store.GateVerdict(ctx, "run-none", protocol.StageReview, 0)
		require.Error(t, err)
		assert.True(t, errors.Is(err, broker.ErrVerdictNotFound),
			"expected ErrVerdictNotFound, got %v", err)
	})

	t.Run("latest-wins on re-dispatched gate", func(t *testing.T) {
		// First verdict: FAIL with rationale.
		require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
			RunID: "run-v", Stage: protocol.StageReview, GateIndex: 0,
			ResultMessageID: "<v1@honeycomb.local>",
			Result:          "FAIL",
			Rationale:       "needs more tests",
			RecordedAt:      base.Add(-2 * time.Minute),
		}))
		// Second verdict on the same gate (retry cycle): PASS with
		// operator rationale. GateVerdict must return this one.
		require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
			RunID: "run-v", Stage: protocol.StageReview, GateIndex: 0,
			ResultMessageID: "<v2@honeycomb.local>",
			Result:          "PASS",
			Rationale:       "tests added, approved",
			RecordedAt:      base.Add(-1 * time.Minute),
		}))

		got, err := store.GateVerdict(ctx, "run-v", protocol.StageReview, 0)
		require.NoError(t, err)
		assert.Equal(t, "PASS", got.Result)
		assert.Equal(t, "tests added, approved", got.Rationale)
		assert.Equal(t, "<v2@honeycomb.local>", got.ResultMessageID)
	})
}

// TestDoltStore_RunVerdicts pins the chronological-all-rows contract
// RunVerdicts adds on top of GateVerdict's latest-wins lookup. The
// diagnostic viewer's retry-binding path needs every verdict in
// recorded order to attach each to the correct dispatch; this test
// ensures the store returns both the FAIL and the later PASS, in
// ascending RecordedAt order, for a gate that re-dispatched.
func TestDoltStore_RunVerdicts(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	base := time.Now().Truncate(time.Second)

	t.Run("empty run returns nil", func(t *testing.T) {
		got, err := store.RunVerdicts(ctx, "run-empty")
		require.NoError(t, err, "missing run is not an error — just no rows")
		assert.Empty(t, got)
	})

	t.Run("retried gate returns every row in chronological order", func(t *testing.T) {
		// First verdict: FAIL.
		require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
			RunID: "run-rv", Stage: protocol.StageReview, GateIndex: 0,
			ResultMessageID: "<rv1@honeycomb.local>",
			Result:          "FAIL",
			Rationale:       "needs more tests",
			RecordedAt:      base.Add(-3 * time.Minute),
		}))
		// Second verdict on same tuple (retry cycle): PASS.
		require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
			RunID: "run-rv", Stage: protocol.StageReview, GateIndex: 0,
			ResultMessageID: "<rv2@honeycomb.local>",
			Result:          "PASS",
			Rationale:       "tests added, approved",
			RecordedAt:      base.Add(-1 * time.Minute),
		}))
		// Different gate index on the same run: must also appear.
		require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
			RunID: "run-rv", Stage: protocol.StageReview, GateIndex: 1,
			ResultMessageID: "<rv3@honeycomb.local>",
			Result:          "PASS",
			Rationale:       "",
			RecordedAt:      base.Add(-30 * time.Second),
		}))

		got, err := store.RunVerdicts(ctx, "run-rv")
		require.NoError(t, err)
		require.Len(t, got, 3, "every verdict row for the run must be returned")

		// Ascending RecordedAt: FAIL (gate 0, -3m), PASS (gate 0, -1m),
		// PASS (gate 1, -30s).
		assert.Equal(t, "FAIL", got[0].Result, "earliest verdict must come first")
		assert.Equal(t, "<rv1@honeycomb.local>", got[0].ResultMessageID)
		assert.Equal(t, 0, got[0].GateIndex)
		assert.Equal(t, "PASS", got[1].Result, "middle verdict is the gate 0 retry PASS")
		assert.Equal(t, "<rv2@honeycomb.local>", got[1].ResultMessageID)
		assert.Equal(t, 0, got[1].GateIndex)
		assert.Equal(t, "PASS", got[2].Result, "last verdict is the gate 1 PASS")
		assert.Equal(t, "<rv3@honeycomb.local>", got[2].ResultMessageID)
		assert.Equal(t, 1, got[2].GateIndex)

		// Stage round-trips as a protocol.Stage, not a raw string.
		for i, v := range got {
			assert.Equal(t, protocol.StageReview, v.Stage,
				"Stage field must round-trip as protocol.Stage (row %d)", i)
		}
	})

	t.Run("scoped to the requested run", func(t *testing.T) {
		// A second run's verdicts must not leak into RunVerdicts for
		// the first. We populate a distinct run here and re-query the
		// original so a missing WHERE clause would fail loudly.
		require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
			RunID: "run-other", Stage: protocol.StageReview, GateIndex: 0,
			ResultMessageID: "<other@honeycomb.local>",
			Result:          "PASS",
			RecordedAt:      base,
		}))
		got, err := store.RunVerdicts(ctx, "run-rv")
		require.NoError(t, err)
		for _, v := range got {
			assert.NotEqual(t, "run-other", v.RunID,
				"RunVerdicts must not leak rows from a different run")
		}
	})
}

// TestDoltStore_MultiStagePersistence simulates a full pipeline run's
// worth of writes — the broker would emit these over the course of a
// real task — and then verifies every accessor the plan added returns
// the expected data. This is the "runs a multi-stage task and verifies
// all metadata is correctly persisted and retrievable" check that lives
// here (rather than in substrate) because broker is the producer and
// pulling substrate into broker's test graph would invert the import
// direction the test util helpers already establish.
func TestDoltStore_MultiStagePersistence(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	base := time.Now().Truncate(time.Second)
	runID := "run-multi"

	// Stage 1: refine succeeds.
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: runID, TicketID: "ticket-multi",
		State: task.StateRunning, Stage: protocol.StageRefine,
		CurrentStageResultID: "<refine-res@honeycomb.local>",
		CreatedAt:            base, UpdatedAt: base,
	}))
	require.NoError(t, store.RecordStage(ctx, broker.StageRecord{
		RunID: runID, Stage: protocol.StageRefine,
		ResultMessageID: "<refine-res@honeycomb.local>",
		ExitCode:        0,
		StartedAt:       base,
		EndedAt:         base.Add(30 * time.Second),
	}))
	require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
		RunID: runID, Stage: protocol.StageRefine, GateIndex: 0,
		ResultMessageID: "<refine-gate@honeycomb.local>",
		Result:          "PASS",
		Rationale:       "",
		RecordedAt:      base.Add(31 * time.Second),
	}))

	// Stage 2: analyze fails once, succeeds on retry.
	require.NoError(t, store.RecordStage(ctx, broker.StageRecord{
		RunID: runID, Stage: protocol.StageAnalyze,
		ResultMessageID: "<analyze-1@honeycomb.local>",
		ExitCode:        1,
		StartedAt:       base.Add(1 * time.Minute),
		EndedAt:         base.Add(1*time.Minute + 20*time.Second),
	}))
	require.NoError(t, store.RecordStage(ctx, broker.StageRecord{
		RunID: runID, Stage: protocol.StageAnalyze,
		ResultMessageID: "<analyze-2@honeycomb.local>",
		ExitCode:        0,
		StartedAt:       base.Add(2 * time.Minute),
		EndedAt:         base.Add(2*time.Minute + 30*time.Second),
	}))
	// Analyze gate rejected the first attempt, approved the retry.
	require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
		RunID: runID, Stage: protocol.StageAnalyze, GateIndex: 0,
		ResultMessageID: "<analyze-gate-1@honeycomb.local>",
		Result:          "FAIL",
		Rationale:       "missing edge case",
		RecordedAt:      base.Add(1*time.Minute + 25*time.Second),
	}))
	require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
		RunID: runID, Stage: protocol.StageAnalyze, GateIndex: 0,
		ResultMessageID: "<analyze-gate-2@honeycomb.local>",
		Result:          "PASS",
		Rationale:       "edge case handled",
		RecordedAt:      base.Add(2*time.Minute + 35*time.Second),
	}))

	// Task completes on compound.
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: runID, TicketID: "ticket-multi",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		CurrentStageResultID: "<compound-res@honeycomb.local>",
		CreatedAt:            base, UpdatedAt: base.Add(3 * time.Minute),
	}))

	// Verify Get reflects the terminal snapshot.
	run, err := store.Get(ctx, runID)
	require.NoError(t, err)
	assert.Equal(t, task.StateCompleted, run.State)
	assert.Equal(t, protocol.StageCompound, run.Stage)
	assert.Equal(t, "<compound-res@honeycomb.local>", run.CurrentStageResultID)

	// Verify StageHistory ordering + count.
	history, err := store.StageHistory(ctx, runID)
	require.NoError(t, err)
	require.Len(t, history, 3, "one refine + two analyze dispatches")
	assert.Equal(t, protocol.StageAnalyze, history[0].Stage)
	assert.Equal(t, "<analyze-2@honeycomb.local>", history[0].ResultMessageID,
		"newest analyze dispatch comes first")
	assert.Equal(t, 0, history[0].ExitCode)
	assert.Equal(t, protocol.StageAnalyze, history[1].Stage)
	assert.Equal(t, 1, history[1].ExitCode, "first analyze dispatch had exit 1")
	assert.Equal(t, protocol.StageRefine, history[2].Stage)

	// Verify GateVerdict returns the latest verdict for analyze gate 0.
	verdict, err := store.GateVerdict(ctx, runID, protocol.StageAnalyze, 0)
	require.NoError(t, err)
	assert.Equal(t, "PASS", verdict.Result)
	assert.Equal(t, "edge case handled", verdict.Rationale)

	// Refine's verdict still discoverable.
	refineVerdict, err := store.GateVerdict(ctx, runID, protocol.StageRefine, 0)
	require.NoError(t, err)
	assert.Equal(t, "PASS", refineVerdict.Result)
}

// TestDoltStore_StageHistory_SameSecondRetry guards the primary key on
// pipeline_stages against second-precision truncation. Two RecordStage
// calls for the same (run_id, stage) pair inside one wall-clock second
// — the broker's cascading auto-approve/failure-routing paths can fire
// this fast — must both persist. A TIMESTAMP-typed started_at would
// collide on insert; DATETIME(6) preserves microsecond resolution so
// both rows survive.
func TestDoltStore_StageHistory_SameSecondRetry(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	// Anchor the pair inside a known second so the test is deterministic
	// regardless of wall-clock drift during execution.
	base := time.Date(2026, 4, 19, 12, 0, 0, 0, time.UTC)

	require.NoError(t, store.RecordStage(ctx, broker.StageRecord{
		RunID: "run-fast", Stage: protocol.StageImplement,
		ResultMessageID: "<fast-1@honeycomb.local>",
		ExitCode:        1,
		StartedAt:       base.Add(10 * time.Millisecond),
		EndedAt:         base.Add(100 * time.Millisecond),
	}))
	require.NoError(t, store.RecordStage(ctx, broker.StageRecord{
		RunID: "run-fast", Stage: protocol.StageImplement,
		ResultMessageID: "<fast-2@honeycomb.local>",
		ExitCode:        0,
		StartedAt:       base.Add(200 * time.Millisecond),
		EndedAt:         base.Add(900 * time.Millisecond),
	}))

	got, err := store.StageHistory(ctx, "run-fast")
	require.NoError(t, err)
	require.Len(t, got, 2, "both same-second dispatches must persist")
	// DESC by StartedAt — the later (200ms) row comes first.
	assert.Equal(t, "<fast-2@honeycomb.local>", got[0].ResultMessageID)
	assert.Equal(t, "<fast-1@honeycomb.local>", got[1].ResultMessageID)
}

// TestDoltStore_GateVerdict_SameSecondRetry is the same-second guard for
// gate_verdicts. Two verdicts for the same (run_id, stage, gate_index)
// with sub-second RecordedAt spacing must both persist, and GateVerdict
// must still resolve to the latter.
func TestDoltStore_GateVerdict_SameSecondRetry(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	base := time.Date(2026, 4, 19, 12, 0, 0, 0, time.UTC)

	require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
		RunID: "run-gv", Stage: protocol.StageReview, GateIndex: 0,
		ResultMessageID: "<gv-1@honeycomb.local>",
		Result:          "FAIL",
		Rationale:       "initial",
		RecordedAt:      base.Add(50 * time.Millisecond),
	}))
	require.NoError(t, store.RecordVerdict(ctx, broker.Verdict{
		RunID: "run-gv", Stage: protocol.StageReview, GateIndex: 0,
		ResultMessageID: "<gv-2@honeycomb.local>",
		Result:          "PASS",
		Rationale:       "override",
		RecordedAt:      base.Add(750 * time.Millisecond),
	}))

	got, err := store.GateVerdict(ctx, "run-gv", protocol.StageReview, 0)
	require.NoError(t, err)
	assert.Equal(t, "PASS", got.Result, "latest same-second verdict must win")
	assert.Equal(t, "<gv-2@honeycomb.local>", got.ResultMessageID)
	assert.Equal(t, "override", got.Rationale)
}

// TestDoltStore_PRState_RoundTrip exercises the JSON-backed pr_state
// column end-to-end: a zero-valued state upserts as SQL NULL and reads
// back as zero, a populated state round-trips through JSON encode /
// decode, and overwriting a populated snapshot with an empty one
// clears the column back to NULL. This guards against regressions in
// marshalPRState / unmarshalPRState and in the 0004 schema.
func TestDoltStore_PRState_RoundTrip(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	t.Run("zero PRState round-trips as zero", func(t *testing.T) {
		require.NoError(t, store.Upsert(ctx, broker.RunRecord{
			RunID: "run-pr-zero", TicketID: "ticket-1",
			State: task.StateRunning, Stage: protocol.StageImplement,
			CreatedAt: now, UpdatedAt: now,
		}))
		got, err := store.Get(ctx, "run-pr-zero")
		require.NoError(t, err)
		assert.True(t, got.PRState.IsZero(), "unset pr_state should round-trip as zero PRState")
	})

	t.Run("populated PRState round-trips through JSON", func(t *testing.T) {
		observed := time.Date(2026, 4, 22, 10, 0, 0, 0, time.UTC)
		require.NoError(t, store.Upsert(ctx, broker.RunRecord{
			RunID: "run-pr-full", TicketID: "ticket-2",
			State: task.StateRunning, Stage: protocol.StageImplement,
			PRState: broker.PRState{
				PRNumber:          42,
				LastState:         "open",
				LastObservedUpdAt: observed,
				SeenCommentIDs:    []string{"IC_1", "IC_2", "IC_3"},
				SeenReviewIDs:     []string{"PRR_100", "PRR_200"},
			},
			CreatedAt: now, UpdatedAt: now,
		}))
		got, err := store.Get(ctx, "run-pr-full")
		require.NoError(t, err)
		assert.Equal(t, 42, got.PRState.PRNumber)
		assert.Equal(t, "open", got.PRState.LastState)
		assert.True(t, got.PRState.LastObservedUpdAt.Equal(observed))
		assert.Equal(t, []string{"IC_1", "IC_2", "IC_3"}, got.PRState.SeenCommentIDs)
		assert.Equal(t, []string{"PRR_100", "PRR_200"}, got.PRState.SeenReviewIDs)
	})

	t.Run("upsert with zero PRState preserves the existing column", func(t *testing.T) {
		// Contract changed from the pre-fix behaviour: a zero-valued
		// PRState on a subsequent Upsert now preserves the persisted
		// column (via COALESCE in the ON DUPLICATE KEY UPDATE clause),
		// rather than clearing it. Rationale: every non-poller write
		// path in the broker (stage transitions, gate decisions, …)
		// calls Upsert with a zero RunRecord.PRState, so clear-on-zero
		// semantics would let any incidental write nuke the poller's
		// dedup/baseline snapshot and force re-emission of historical
		// PR events on the next tick. See
		// TestDoltStore_UpsertPreservesPRStateOnZeroIncoming for the
		// full poller-vs-stage-transition scenario.
		require.NoError(t, store.Upsert(ctx, broker.RunRecord{
			RunID: "run-pr-clear", TicketID: "ticket-3",
			State: task.StateRunning, Stage: protocol.StageImplement,
			PRState:   broker.PRState{PRNumber: 7},
			CreatedAt: now, UpdatedAt: now,
		}))
		require.NoError(t, store.Upsert(ctx, broker.RunRecord{
			RunID: "run-pr-clear", TicketID: "ticket-3",
			State: task.StateRunning, Stage: protocol.StageImplement,
			CreatedAt: now, UpdatedAt: now.Add(time.Second),
		}))
		got, err := store.Get(ctx, "run-pr-clear")
		require.NoError(t, err)
		assert.Equal(t, 7, got.PRState.PRNumber,
			"pr_state must survive a subsequent Upsert that carries zero PRState — the stored snapshot is the poller's, not the current caller's")
	})
}

// TestDoltStore_RunsWithOpenPR pins the JSON-aware filter the daemon's
// boot-time adoption pass depends on: only runs whose PRState carries a
// non-zero PRNumber AND a LastState of "open" or "closed" should
// surface, and the result must exclude terminal pipeline states so a
// completed/cancelled run with a still-open PR is left to the
// MergeCleanupAgent rather than re-adopted as if its pipeline were
// live.
//
// Seeds a deliberately-mixed set: zero-PR active runs, populated-but-
// terminal runs, merged runs (cleanup-agent's territory), and the
// active-with-open-PR / active-with-closed-PR shapes the adoption pass
// must surface. Asserting on the returned ID set rather than slice
// position keeps the test resilient to ORDER BY drift.
func TestDoltStore_RunsWithOpenPR(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	seed := []broker.RunRecord{
		// Active run with no PR yet — JSON_EXTRACT on a NULL pr_state
		// yields NULL and fails both predicates, so this row must be
		// excluded.
		{
			RunID: "run-no-pr", TicketID: "t1",
			State: task.StateRunning, Stage: protocol.StageImplement,
			CreatedAt: now, UpdatedAt: now,
		},
		// Active with an OPEN PR — the canonical adoption candidate.
		{
			RunID: "run-active-open", TicketID: "t2",
			State: task.StateRunning, Stage: protocol.StageReview,
			PRState:   broker.PRState{PRNumber: 42, LastState: "open"},
			CreatedAt: now, UpdatedAt: now,
		},
		// Gated with a CLOSED-but-not-merged PR — must surface so a
		// reviewer comment after the daemon restart still drives the
		// run forward instead of being silently dropped.
		{
			RunID: "run-gated-closed", TicketID: "t3",
			State: task.StateGated, Stage: protocol.StageReview,
			PRState:   broker.PRState{PRNumber: 43, LastState: "closed"},
			CreatedAt: now, UpdatedAt: now,
		},
		// Completed run with an OPEN PR — the MergeCleanupAgent owns
		// post-pipeline lifecycle; re-adopting would wedge the daemon
		// in PendingMerge waiting for a transition that already fired.
		{
			RunID: "run-done-open", TicketID: "t4",
			State: task.StateCompleted, Stage: protocol.StageCompound,
			PRState:   broker.PRState{PRNumber: 44, LastState: "open"},
			CreatedAt: now, UpdatedAt: now,
		},
		// Failed run with an OPEN PR — same exclusion rationale.
		{
			RunID: "run-failed-open", TicketID: "t5",
			State: task.StateFailed, Stage: protocol.StageImplement,
			PRState:   broker.PRState{PRNumber: 45, LastState: "open"},
			CreatedAt: now, UpdatedAt: now,
		},
		// Active with a MERGED PR — the cleanup-agent's territory.
		// Adoption would re-park the run in a pipeline state that no
		// longer exists.
		{
			RunID: "run-active-merged", TicketID: "t6",
			State: task.StateRunning, Stage: protocol.StageReview,
			PRState:   broker.PRState{PRNumber: 46, LastState: "merged"},
			CreatedAt: now, UpdatedAt: now,
		},
	}
	for _, r := range seed {
		require.NoError(t, store.Upsert(ctx, r))
	}

	got, err := store.RunsWithOpenPR(ctx)
	require.NoError(t, err)

	ids := make(map[string]bool, len(got))
	for _, r := range got {
		ids[r.RunID] = true
	}

	assert.True(t, ids["run-active-open"],
		"active run with PRNumber>0 and LastState=open must be adopted")
	assert.True(t, ids["run-gated-closed"],
		"gated run with PRNumber>0 and LastState=closed must be adopted — closed-not-merged means a reviewer can still reopen the PR")

	assert.False(t, ids["run-no-pr"],
		"a run that never reached the PR stage has no PR state to adopt")
	assert.False(t, ids["run-done-open"],
		"completed runs are the MergeCleanupAgent's territory; adoption would wedge them")
	assert.False(t, ids["run-failed-open"],
		"failed runs are terminal; the operator must re-trigger them explicitly")
	assert.False(t, ids["run-active-merged"],
		"merged PRs flow through RunsNeedingCleanup, not the adoption pass")

	require.Len(t, got, 2, "exactly the two active+open/closed-PR rows should be returned")
}

// TestDoltStore_UpsertPreservesPRStateOnZeroIncoming pins the Copilot
// nit on pr_state clobbering: the broker's stage/gate write paths all
// go through Upsert with a zero-valued RunRecord.PRState, which
// marshals to SQL NULL. The pre-fix query wrote `pr_state =
// VALUES(pr_state)` unconditionally, so any non-poller Upsert
// (running → gated → completed transitions, gate decisions, …) would
// nuke the poller's persisted PRState snapshot — forcing the poller
// to re-emit historical PR events on the next tick. The fix uses
// COALESCE(VALUES(pr_state), pr_state) so a NULL incoming value
// preserves whatever the poller persisted. This test writes a full
// PRState via the poller-shape Upsert, then simulates a stage
// transition Upsert that doesn't carry PRState, and verifies the
// PRState round-trips unchanged.
func TestDoltStore_UpsertPreservesPRStateOnZeroIncoming(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	// Seed: the poller's SaveState path does Get-then-Upsert, so both
	// the task fields and the PRState are carried. Simulate that here.
	prSnapshot := broker.PRState{
		PRNumber:            42,
		LastState:           "OPEN",
		LastObservedUpdAt:   now,
		SeenCommentIDs:      []string{"IC_1", "IC_2", "IC_3"},
		SeenReviewIDs:       []string{"PRR_100"},
		CompletedCheckNames: []string{"ci"},
	}
	err := store.Upsert(ctx, broker.RunRecord{
		RunID: "run-preserve", TicketID: "ticket-1",
		State: task.StateRunning, Stage: protocol.StageImplement,
		PRState:   prSnapshot,
		CreatedAt: now, UpdatedAt: now,
	})
	require.NoError(t, err)

	// Now a non-poller write path — e.g., the stage transition from
	// running → gated — calls Upsert with a zero PRState. Before the
	// fix, this would write SQL NULL into pr_state via VALUES(...),
	// erasing the poller's snapshot. With the COALESCE fix, the
	// existing column stays put.
	err = store.Upsert(ctx, broker.RunRecord{
		RunID: "run-preserve", TicketID: "ticket-1",
		State: task.StateGated, Stage: protocol.StageImplement,
		GateIndex: 1,
		// PRState intentionally left zero — the shape every non-poller
		// caller produces.
		CreatedAt: now, UpdatedAt: now.Add(time.Second),
	})
	require.NoError(t, err)

	// Read back and verify the PRState survived.
	got, err := store.Get(ctx, "run-preserve")
	require.NoError(t, err)
	assert.Equal(t, task.StateGated, got.State, "stage transition must land")
	assert.Equal(t, 1, got.GateIndex, "gate index must land")
	assert.Equal(t, 42, got.PRState.PRNumber,
		"pr_state must survive a non-poller Upsert that carries a zero PRState")
	assert.Equal(t, []string{"IC_1", "IC_2", "IC_3"}, got.PRState.SeenCommentIDs,
		"poller's comment dedup set must not be clobbered by stage transitions")
	assert.Equal(t, []string{"ci"}, got.PRState.CompletedCheckNames,
		"poller's check dedup set must not be clobbered by stage transitions")
}

// TestDoltStore_SetMergeCleanupState exercises the narrow cleanup-state
// setter the MergeCleanupAgent uses to advance its phase marker without
// re-Upserting the whole record. The test walks the full state machine
// — pending → ticket_closed → knowledge_persisted → complete — then
// verifies the ErrRunNotFound path for an unknown run.
func TestDoltStore_SetMergeCleanupState(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: "run-cleanup", TicketID: "ticket-42",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		CreatedAt: now, UpdatedAt: now,
	}))

	// Initial state is pending (the zero value).
	got, err := store.Get(ctx, "run-cleanup")
	require.NoError(t, err)
	assert.Equal(t, broker.CleanupStatePending, got.MergeCleanupState,
		"fresh run should start with no cleanup progress")

	// Phase 1 complete.
	require.NoError(t, store.SetMergeCleanupState(ctx, "run-cleanup", broker.CleanupStateTicketClosed))
	got, err = store.Get(ctx, "run-cleanup")
	require.NoError(t, err)
	assert.Equal(t, broker.CleanupStateTicketClosed, got.MergeCleanupState)

	// Phase 2 complete.
	require.NoError(t, store.SetMergeCleanupState(ctx, "run-cleanup", broker.CleanupStateKnowledgePersisted))
	got, err = store.Get(ctx, "run-cleanup")
	require.NoError(t, err)
	assert.Equal(t, broker.CleanupStateKnowledgePersisted, got.MergeCleanupState)

	// Terminal.
	require.NoError(t, store.SetMergeCleanupState(ctx, "run-cleanup", broker.CleanupStateComplete))
	got, err = store.Get(ctx, "run-cleanup")
	require.NoError(t, err)
	assert.Equal(t, broker.CleanupStateComplete, got.MergeCleanupState)

	// Writing the same state twice must not error (idempotency).
	require.NoError(t, store.SetMergeCleanupState(ctx, "run-cleanup", broker.CleanupStateComplete))

	// Missing run surfaces ErrRunNotFound so the agent can abandon
	// stale references instead of silently no-op'ing.
	err = store.SetMergeCleanupState(ctx, "run-missing", broker.CleanupStateTicketClosed)
	require.Error(t, err)
	assert.True(t, errors.Is(err, broker.ErrRunNotFound),
		"expected ErrRunNotFound, got %v", err)
}

// TestDoltStore_UpsertPreservesCleanupStateOnZeroIncoming mirrors the
// pr_state preservation guarantee for the merge_cleanup_state column.
// The MergeCleanupAgent advances the marker out-of-band via
// SetMergeCleanupState; a concurrent Upsert from the broker's event
// loop (carrying a zero CleanupState) must not clobber the agent's
// progress — otherwise the agent would redo every phase after a stage
// transition landed between its writes.
func TestDoltStore_UpsertPreservesCleanupStateOnZeroIncoming(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: "run-cleanup-preserve", TicketID: "ticket-1",
		State: task.StateRunning, Stage: protocol.StageImplement,
		CreatedAt: now, UpdatedAt: now,
	}))

	// Agent advances to phase 1.
	require.NoError(t, store.SetMergeCleanupState(ctx, "run-cleanup-preserve", broker.CleanupStateTicketClosed))

	// Broker posts a stage-transition Upsert with a zero CleanupState —
	// the shape every non-cleanup caller produces.
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: "run-cleanup-preserve", TicketID: "ticket-1",
		State: task.StateGated, Stage: protocol.StageImplement,
		CreatedAt: now, UpdatedAt: now.Add(time.Second),
	}))

	got, err := store.Get(ctx, "run-cleanup-preserve")
	require.NoError(t, err)
	assert.Equal(t, task.StateGated, got.State, "stage transition must land")
	assert.Equal(t, broker.CleanupStateTicketClosed, got.MergeCleanupState,
		"merge_cleanup_state must survive a non-cleanup Upsert that carries a zero CleanupState")
}

// TestDoltStore_SetPRState walks the narrow PR-state setter through a
// realistic sequence and pins each property the new contract makes
// load-bearing:
//
//  1. Writing sets the pr_state columns verbatim on a row that had a
//     zero PRState.
//  2. A second SetPRState merges number/state into the existing blob,
//     preserving the poller-owned dedup slices (SeenCommentIDs,
//     SeenReviewIDs, CompletedCheckNames) that a prior poller tick had
//     already persisted.
//  3. An empty `state` string is a "do not touch LastState" signal —
//     so a caller that only wants to set PRNumber cannot accidentally
//     erase a previously-observed lifecycle state.
//  4. A missing run surfaces ErrRunNotFound so callers can abandon
//     stale references instead of silently no-op'ing.
//  5. The load-bearing concurrency property: SetPRState does NOT read
//     or write merge_cleanup_state, so a prior SetMergeCleanupState
//     advance survives the PR-state write. This is the exact clobber
//     the prior correctness review flagged on the Get→Upsert
//     implementation.
func TestDoltStore_SetPRState(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: "run-set-pr", TicketID: "ticket-1",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		CreatedAt: now, UpdatedAt: now,
	}))

	// First write: zero baseline → populated.
	require.NoError(t, store.SetPRState(ctx, "run-set-pr", 42, "open"))
	got, err := store.Get(ctx, "run-set-pr")
	require.NoError(t, err)
	assert.Equal(t, 42, got.PRState.PRNumber)
	assert.Equal(t, "open", got.PRState.LastState)

	// Seed poller-owned fields via the broker's Upsert path so the next
	// SetPRState has something to preserve. Upsert's COALESCE keeps the
	// merge_cleanup_state alone; we haven't set one yet so it remains
	// pending.
	pollerSnapshot := broker.PRState{
		PRNumber:            42,
		LastState:           "open",
		LastObservedUpdAt:   now,
		SeenCommentIDs:      []string{"IC_1", "IC_2", "IC_3"},
		SeenReviewIDs:       []string{"PRR_100"},
		CompletedCheckNames: []string{"ci"},
	}
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: "run-set-pr", TicketID: "ticket-1",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		PRState:   pollerSnapshot,
		CreatedAt: now, UpdatedAt: now,
	}))

	// Now advance the cleanup state out-of-band — the same shape the
	// MergeCleanupAgent would use in production. The PR-state writer
	// must not clobber this when it next fires.
	require.NoError(t, store.SetMergeCleanupState(
		ctx, "run-set-pr", broker.CleanupStateTicketClosed))

	// SetPRState re-writes PRNumber + LastState to simulate an opener
	// re-discovering the PR. The implementation must (a) preserve the
	// poller-owned dedup slices and (b) NOT touch merge_cleanup_state.
	require.NoError(t, store.SetPRState(ctx, "run-set-pr", 42, "merged"))
	got, err = store.Get(ctx, "run-set-pr")
	require.NoError(t, err)
	assert.Equal(t, 42, got.PRState.PRNumber)
	assert.Equal(t, "merged", got.PRState.LastState,
		"LastState must advance to the fresh value")
	assert.Equal(t, []string{"IC_1", "IC_2", "IC_3"}, got.PRState.SeenCommentIDs,
		"poller-owned SeenCommentIDs must survive the narrow SetPRState write")
	assert.Equal(t, []string{"PRR_100"}, got.PRState.SeenReviewIDs,
		"poller-owned SeenReviewIDs must survive the narrow SetPRState write")
	assert.Equal(t, []string{"ci"}, got.PRState.CompletedCheckNames,
		"poller-owned CompletedCheckNames must survive the narrow SetPRState write")
	// The load-bearing assertion: merge_cleanup_state is untouched.
	// A Get→Upsert implementation would have pulled "ticket_closed"
	// into memory at Get time and written it back verbatim at Upsert
	// time; in a real run a concurrent SetMergeCleanupState advancing
	// to "knowledge_persisted" in between would be clobbered. The
	// narrow setter simply never names the column, so no clobber is
	// possible regardless of interleaving.
	assert.Equal(t, broker.CleanupStateTicketClosed, got.MergeCleanupState,
		"merge_cleanup_state must survive SetPRState verbatim — "+
			"the setter must not read or write this column")

	// Empty state string: do not touch LastState.
	require.NoError(t, store.SetPRState(ctx, "run-set-pr", 77, ""))
	got, err = store.Get(ctx, "run-set-pr")
	require.NoError(t, err)
	assert.Equal(t, 77, got.PRState.PRNumber)
	assert.Equal(t, "merged", got.PRState.LastState,
		"empty state string must leave LastState untouched")

	// Missing run → ErrRunNotFound.
	err = store.SetPRState(ctx, "run-missing", 1, "open")
	require.Error(t, err)
	assert.True(t, errors.Is(err, broker.ErrRunNotFound),
		"expected ErrRunNotFound, got %v", err)
}

// TestDoltStore_SetPRState_ConcurrentWithUpsert is the load-bearing
// concurrency test that pins the race the prior review flagged: with a
// plain-SELECT + UPDATE implementation wrapped in a transaction, a
// concurrent Upsert on the same row can commit between the SELECT and
// the UPDATE, so poller-owned JSON keys (seen_comment_ids,
// seen_review_ids, completed_check_names, comment_iterations,
// last_observed_updated_at) get reverted to the stale value the setter
// had read. The production fix uses atomic JSON_SET so there is no
// read-modify-write window at all — the two target keys are mutated
// server-side and every other key is preserved by JSON_SET's
// definition.
//
// The test mirrors the production contention surface: one simulated
// PRPollerSink.Notify loop doing Get → append a unique comment ID →
// Upsert, racing against a burst of PRAutoOpener.SetPRState writes on
// the same row. Dolt uses optimistic concurrency control and surfaces
// a MySQL 1213 / SQLSTATE 40001 "serialization failure" when two
// transactions modify the same row — the test treats that as retryable
// for the simulated poller (which in production would retry on the
// next poll tick anyway) so the property under test is the only thing
// the assertions check: SetPRState must never drop a poller Upsert
// that successfully committed.
//
// The buggy pre-fix implementation would have SetPRState read the
// blob before the poller Upsert, the poller would Upsert its
// [seed...ID] slice, and then SetPRState's UPDATE would write the
// stale [seed] blob back — dropping the ID. With atomic JSON_SET the
// opener never reads or writes seen_comment_ids at all, so there is
// no stale read to write back and no drop is possible regardless of
// interleaving.
func TestDoltStore_SetPRState_ConcurrentWithUpsert(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	const runID = "run-race"
	// Seed a row with a non-zero PRState so the scenario matches
	// production: ActiveRuns has admitted the run (PRNumber>0), the
	// poller is already polling it, and the opener is about to
	// re-write pr_number/last_state from a re-discovery path.
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: runID, TicketID: "ticket-race",
		State: task.StateRunning, Stage: protocol.StageCompound,
		PRState: broker.PRState{
			PRNumber:       42,
			LastState:      "open",
			SeenCommentIDs: []string{"IC_1", "IC_2", "IC_3"},
		},
		CreatedAt: now, UpdatedAt: now,
	}))

	// isSerializationFailure delegates to the store's authoritative
	// classifier (*mysql.MySQLError Error 1213 / SQLSTATE 40001) so
	// the test and production agree on what counts as a retryable
	// Dolt conflict. The earlier string-fragment match on
	// "serialization failure" was brittle across Dolt versions and
	// did not match production semantics; errors.As on the structured
	// MySQL error inside broker.IsDoltSerializationFailure is stable.
	isSerializationFailure := broker.IsDoltSerializationFailure

	// Contention levels chosen to stress-test the race while staying
	// in the realistic neighbourhood of what production sees. In
	// production there is exactly one PRPollerSink loop and at most a
	// handful of PRAutoOpener completions racing it; the test adds a
	// few more of each to ensure interleavings are actually exercised
	// in the CI environment without pushing the workload into
	// pathological retry-exhaustion territory.
	const openers = 3
	const openerIterations = 3
	const pollerIterations = 12

	var wg sync.WaitGroup
	wg.Add(openers + 1)

	// persistedIDs records the comment IDs that actually landed in a
	// successful Upsert write-back. The final SeenCommentIDs slice
	// must be a superset of this set — SetPRState must never revert
	// an Upsert that has already committed.
	var persistedIDs sync.Map
	var upsertsCommitted atomic.Int64

	// Single simulated poller loop: mirrors PRPollerSink.Notify's
	// Get→modify→Upsert cycle, which is serialised in production by
	// the poll ticker. Retries on serialization failure the same way
	// the real poller's outer loop effectively retries on the next
	// tick.
	go func() {
		defer wg.Done()
		for i := 0; i < pollerIterations; i++ {
			commentID := fmt.Sprintf("IC_kwDO_%d", 100+i)
			committed := false
			for attempt := 0; attempt < 10 && !committed; attempt++ {
				rec, err := store.Get(ctx, runID)
				if err != nil {
					t.Errorf("simulated poller Get iter=%d: %v", i, err)
					return
				}
				rec.PRState.SeenCommentIDs = append(rec.PRState.SeenCommentIDs, commentID)
				rec.UpdatedAt = time.Now()
				if err := store.Upsert(ctx, rec); err != nil {
					if isSerializationFailure(err) {
						// Dolt rolled back our write because an
						// opener committed first. Re-read and retry.
						continue
					}
					t.Errorf("simulated poller Upsert iter=%d: %v", i, err)
					return
				}
				committed = true
			}
			if !committed {
				// Contention was pathological — all 10 attempts lost
				// the race to SetPRState writes. This is rare but
				// possible; skip the iteration rather than fail the
				// test because the property under test (SetPRState
				// never drops committed poller writes) is orthogonal
				// to how many poller writes land.
				continue
			}
			persistedIDs.Store(commentID, struct{}{})
			upsertsCommitted.Add(1)
		}
	}()

	// Opener goroutines: fire SetPRState calls concurrently with the
	// poller. Each opener uses a distinct PRNumber so the surviving
	// value is observable; only one will win the last-writer race on
	// those two keys, which is acceptable — the property under test
	// is that none of the poller-owned keys are touched.
	for i := 0; i < openers; i++ {
		prNumber := 1000 + i
		go func() {
			defer wg.Done()
			// Each opener writes a handful of times to maximise the
			// opportunity for interleaving with the poller loop.
			// SetPRState has its own internal retry loop for
			// serialization failures, so each call either succeeds
			// or returns a non-retryable error.
			for j := 0; j < openerIterations; j++ {
				if err := store.SetPRState(ctx, runID, prNumber, "merged"); err != nil {
					t.Errorf("simulated opener SetPRState i=%d j=%d: %v", prNumber, j, err)
					return
				}
			}
		}()
	}

	wg.Wait()

	final, err := store.Get(ctx, runID)
	require.NoError(t, err)

	// Seed values are inviolate: the setter must never drop them and
	// no Upsert in this test removed them (every simulated poller
	// only appended).
	assert.Contains(t, final.PRState.SeenCommentIDs, "IC_1",
		"seed SeenCommentIDs must survive the concurrent workload")
	assert.Contains(t, final.PRState.SeenCommentIDs, "IC_2")
	assert.Contains(t, final.PRState.SeenCommentIDs, "IC_3")

	// The load-bearing assertion: every comment ID that a poller
	// Upsert SUCCESSFULLY committed must still be present. With the
	// pre-fix read-modify-write implementation, a SetPRState that
	// interleaved between a poller's Get and its Upsert could cause
	// the opener's UPDATE to clobber the poller's write — dropping
	// the ID. With atomic JSON_SET the opener never reads or writes
	// seen_comment_ids at all, so no drop is possible.
	seen := make(map[string]struct{}, len(final.PRState.SeenCommentIDs))
	for _, id := range final.PRState.SeenCommentIDs {
		seen[id] = struct{}{}
	}

	var missing []string
	persistedIDs.Range(func(key, _ any) bool {
		id := key.(string)
		if _, ok := seen[id]; !ok {
			missing = append(missing, id)
		}
		return true
	})

	require.Positive(t, upsertsCommitted.Load(),
		"at least one simulated poller Upsert must have committed for this test to be meaningful")
	assert.Empty(t, missing,
		"every SeenCommentID that a poller Upsert committed must survive SetPRState interleaving — "+
			"a missing ID proves SetPRState read a stale JSON blob and wrote it back, "+
			"clobbering the poller's committed write. Got missing=%v, final=%v",
		missing, final.PRState.SeenCommentIDs)

	// LastState must be the value the last-winning opener wrote —
	// "merged" for every opener goroutine, so regardless of ordering
	// the final value is "merged". This pins that SetPRState is
	// actually writing its target keys, not only protecting others.
	assert.Equal(t, "merged", final.PRState.LastState,
		"SetPRState must still write its target last_state key")
	assert.GreaterOrEqual(t, final.PRState.PRNumber, 1000,
		"SetPRState must still write its target pr_number key")
	assert.Less(t, final.PRState.PRNumber, 1000+openers,
		"final PRNumber must be one of the values the openers wrote")
}

// TestDoltStore_AppendSeenCommentIDs walks the new batch-append setter
// through the contract the PRCommentsAgent's APPLY-batch flush
// depends on:
//
//  1. Appending to a row whose SeenCommentIDs is empty produces the
//     supplied set, sorted.
//  2. A second append unions with the existing slice, dedupes
//     repeats, and re-sorts the result.
//  3. Other PRState fields (LastState, SeenReviewIDs,
//     CompletedCheckNames, CommentIterations) and the merge_cleanup_state
//     column are NEVER touched on the way through — the setter must be
//     as narrow as SetPRState about what it writes.
//  4. Empty / nil commentIDs is a successful no-op (so the agent can
//     call this unconditionally on a flush).
//  5. A missing run surfaces ErrRunNotFound so callers can abandon
//     stale references.
func TestDoltStore_AppendSeenCommentIDs(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	// Seed a run with poller-owned PRState fields populated and a
	// non-pending merge_cleanup_state so we can verify those survive
	// every AppendSeenCommentIDs call below.
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: "run-append", TicketID: "ticket-1",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		PRState: broker.PRState{
			PRNumber:            42,
			LastState:           "open",
			LastObservedUpdAt:   now,
			SeenReviewIDs:       []string{"PRR_100"},
			CompletedCheckNames: []string{"ci"},
			CommentIterations:   map[string]int{"IC_root": 1},
		},
		CreatedAt: now, UpdatedAt: now,
	}))
	require.NoError(t, store.SetMergeCleanupState(
		ctx, "run-append", broker.CleanupStateTicketClosed))

	// 1. Empty baseline → first batch lands sorted.
	require.NoError(t, store.AppendSeenCommentIDs(ctx, "run-append",
		[]string{"IC_3", "IC_1", "IC_2"}))
	got, err := store.Get(ctx, "run-append")
	require.NoError(t, err)
	assert.Equal(t, []string{"IC_1", "IC_2", "IC_3"}, got.PRState.SeenCommentIDs)

	// 2. Second batch unions with the persisted slice and dedupes
	// duplicates supplied alongside genuinely new IDs.
	require.NoError(t, store.AppendSeenCommentIDs(ctx, "run-append",
		[]string{"IC_2", "IC_4", "IC_5", "IC_5"}))
	got, err = store.Get(ctx, "run-append")
	require.NoError(t, err)
	assert.Equal(t, []string{"IC_1", "IC_2", "IC_3", "IC_4", "IC_5"},
		got.PRState.SeenCommentIDs,
		"AppendSeenCommentIDs must produce a deduplicated, sorted union")

	// 3. Every other PRState field and the merge_cleanup_state column
	// must survive untouched. These are the load-bearing assertions —
	// a Get→Upsert implementation that wrote a full RunRecord back
	// would risk clobbering any of them under poller / cleanup
	// concurrency. The narrow JSON_SET path NEVER reads or writes
	// these columns, so no clobber is possible regardless of
	// interleaving.
	assert.Equal(t, 42, got.PRState.PRNumber,
		"PRNumber must survive AppendSeenCommentIDs")
	assert.Equal(t, "open", got.PRState.LastState,
		"LastState must survive AppendSeenCommentIDs")
	assert.Equal(t, []string{"PRR_100"}, got.PRState.SeenReviewIDs,
		"SeenReviewIDs must survive AppendSeenCommentIDs")
	assert.Equal(t, []string{"ci"}, got.PRState.CompletedCheckNames,
		"CompletedCheckNames must survive AppendSeenCommentIDs")
	assert.Equal(t, map[string]int{"IC_root": 1}, got.PRState.CommentIterations,
		"CommentIterations must survive AppendSeenCommentIDs")
	assert.Equal(t, broker.CleanupStateTicketClosed, got.MergeCleanupState,
		"merge_cleanup_state must survive AppendSeenCommentIDs verbatim — "+
			"the setter must not read or write this column")

	// 4. Empty / nil inputs are no-ops — neither must be an error
	// path the caller has to special-case.
	require.NoError(t, store.AppendSeenCommentIDs(ctx, "run-append", nil))
	require.NoError(t, store.AppendSeenCommentIDs(ctx, "run-append", []string{}))
	got, err = store.Get(ctx, "run-append")
	require.NoError(t, err)
	assert.Equal(t, []string{"IC_1", "IC_2", "IC_3", "IC_4", "IC_5"},
		got.PRState.SeenCommentIDs,
		"empty / nil input must leave SeenCommentIDs unchanged")

	// 5. Missing run → ErrRunNotFound so the agent's flush can drop
	// the batch instead of retrying forever against a pruned run.
	err = store.AppendSeenCommentIDs(ctx, "run-missing", []string{"IC_1"})
	require.Error(t, err)
	assert.True(t, errors.Is(err, broker.ErrRunNotFound),
		"expected ErrRunNotFound, got %v", err)
}

// TestDoltStore_AppendSeenReviewIDs is the EventPRReviewed mirror of
// TestDoltStore_AppendSeenCommentIDs. It exercises the same contract
// against a real Dolt row so a regression in the review-namespace
// setter is caught independently of the in-memory test stores —
// otherwise a JSON_SET path that silently targeted seen_comment_ids
// (or wrote the wrong slice back) would only surface in production:
//
//  1. Appending to a row whose SeenReviewIDs is empty produces the
//     supplied set, sorted.
//  2. A second append unions with the existing slice, dedupes
//     repeats, and re-sorts the result.
//  3. Other PRState fields (LastState, SeenCommentIDs,
//     CompletedCheckNames, CommentIterations) and the merge_cleanup_state
//     column are NEVER touched on the way through.
//  4. Empty / nil reviewIDs is a successful no-op.
//  5. A missing run surfaces ErrRunNotFound so callers can abandon
//     stale references.
func TestDoltStore_AppendSeenReviewIDs(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	// Seed a run with poller-owned PRState fields populated and a
	// non-pending merge_cleanup_state so we can verify those survive
	// every AppendSeenReviewIDs call below. SeenCommentIDs is the
	// sibling slice that must NOT be touched by the review-namespace
	// setter.
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: "run-append-review", TicketID: "ticket-1",
		State: task.StateCompleted, Stage: protocol.StageCompound,
		PRState: broker.PRState{
			PRNumber:            42,
			LastState:           "open",
			LastObservedUpdAt:   now,
			SeenCommentIDs:      []string{"IC_100"},
			CompletedCheckNames: []string{"ci"},
			CommentIterations:   map[string]int{"IC_root": 1},
		},
		CreatedAt: now, UpdatedAt: now,
	}))
	require.NoError(t, store.SetMergeCleanupState(
		ctx, "run-append-review", broker.CleanupStateTicketClosed))

	// 1. Empty baseline → first batch lands sorted.
	require.NoError(t, store.AppendSeenReviewIDs(ctx, "run-append-review",
		[]string{"PRR_3", "PRR_1", "PRR_2"}))
	got, err := store.Get(ctx, "run-append-review")
	require.NoError(t, err)
	assert.Equal(t, []string{"PRR_1", "PRR_2", "PRR_3"}, got.PRState.SeenReviewIDs)

	// 2. Second batch unions with the persisted slice and dedupes
	// duplicates supplied alongside genuinely new IDs.
	require.NoError(t, store.AppendSeenReviewIDs(ctx, "run-append-review",
		[]string{"PRR_2", "PRR_4", "PRR_5", "PRR_5"}))
	got, err = store.Get(ctx, "run-append-review")
	require.NoError(t, err)
	assert.Equal(t, []string{"PRR_1", "PRR_2", "PRR_3", "PRR_4", "PRR_5"},
		got.PRState.SeenReviewIDs,
		"AppendSeenReviewIDs must produce a deduplicated, sorted union")

	// 3. Every other PRState field and the merge_cleanup_state column
	// must survive untouched. SeenCommentIDs is the load-bearing one —
	// a JSON_SET path that targeted the wrong slice would clobber the
	// comment-namespace history and the agent would re-emit every
	// previously seen comment.
	assert.Equal(t, 42, got.PRState.PRNumber,
		"PRNumber must survive AppendSeenReviewIDs")
	assert.Equal(t, "open", got.PRState.LastState,
		"LastState must survive AppendSeenReviewIDs")
	assert.Equal(t, []string{"IC_100"}, got.PRState.SeenCommentIDs,
		"SeenCommentIDs must survive AppendSeenReviewIDs")
	assert.Equal(t, []string{"ci"}, got.PRState.CompletedCheckNames,
		"CompletedCheckNames must survive AppendSeenReviewIDs")
	assert.Equal(t, map[string]int{"IC_root": 1}, got.PRState.CommentIterations,
		"CommentIterations must survive AppendSeenReviewIDs")
	assert.Equal(t, broker.CleanupStateTicketClosed, got.MergeCleanupState,
		"merge_cleanup_state must survive AppendSeenReviewIDs verbatim — "+
			"the setter must not read or write this column")

	// 4. Empty / nil inputs are no-ops — neither must be an error
	// path the caller has to special-case.
	require.NoError(t, store.AppendSeenReviewIDs(ctx, "run-append-review", nil))
	require.NoError(t, store.AppendSeenReviewIDs(ctx, "run-append-review", []string{}))
	got, err = store.Get(ctx, "run-append-review")
	require.NoError(t, err)
	assert.Equal(t, []string{"PRR_1", "PRR_2", "PRR_3", "PRR_4", "PRR_5"},
		got.PRState.SeenReviewIDs,
		"empty / nil input must leave SeenReviewIDs unchanged")

	// 5. Missing run → ErrRunNotFound so the agent's flush can drop
	// the batch instead of retrying forever against a pruned run.
	err = store.AppendSeenReviewIDs(ctx, "run-missing", []string{"PRR_1"})
	require.Error(t, err)
	assert.True(t, errors.Is(err, broker.ErrRunNotFound),
		"expected ErrRunNotFound, got %v", err)
}

// TestDoltStore_BumpCommentIteration walks the loop-guard bumper through
// the contract the PRCommentsAgent's per-thread loop guard depends on:
//
//  1. Bumping a thread root with no prior count initialises the map and
//     persists count=1.
//  2. A second bump on the same root persists count=2 and a third
//     persists count=3 (idempotency is not the contract — the agent
//     calls this once per dispatch, so the counter must monotonically
//     increase).
//  3. Bumping a different root in the same map leaves the first root's
//     count untouched: each thread tracks independently.
//  4. Every other PRState field (LastState, SeenCommentIDs,
//     SeenReviewIDs, CompletedCheckNames, CheckFixIterations) and the
//     merge_cleanup_state column are NEVER touched on the way through —
//     the setter must be as narrow as AppendSeenCommentIDs about what it
//     writes.
//  5. A missing run surfaces ErrRunNotFound so callers can abandon
//     stale references.
func TestDoltStore_BumpCommentIteration(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	// Seed a run with poller-owned PRState fields populated and a
	// non-pending merge_cleanup_state so we can verify those survive
	// every BumpCommentIteration call below. CheckFixIterations is the
	// sibling map that must NOT be touched by the comment-namespace
	// bumper.
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: "run-bump-comment", TicketID: "ticket-1",
		State: task.StateRunning, Stage: protocol.StageImplement,
		PRState: broker.PRState{
			PRNumber:            42,
			LastState:           "open",
			LastObservedUpdAt:   now,
			SeenCommentIDs:      []string{"IC_100"},
			SeenReviewIDs:       []string{"PRR_100"},
			CompletedCheckNames: []string{"ci"},
			CheckFixIterations:  map[string]int{"build": 2},
		},
		CreatedAt: now, UpdatedAt: now,
	}))
	require.NoError(t, store.SetMergeCleanupState(
		ctx, "run-bump-comment", broker.CleanupStateTicketClosed))

	// 1. First bump initialises the map at count=1.
	require.NoError(t, store.BumpCommentIteration(ctx, "run-bump-comment", "IC_root_a"))
	got, err := store.Get(ctx, "run-bump-comment")
	require.NoError(t, err)
	assert.Equal(t, 1, got.PRState.CommentIterations["IC_root_a"],
		"first bump must persist count=1")

	// 2. Subsequent bumps monotonically increase.
	require.NoError(t, store.BumpCommentIteration(ctx, "run-bump-comment", "IC_root_a"))
	require.NoError(t, store.BumpCommentIteration(ctx, "run-bump-comment", "IC_root_a"))
	got, err = store.Get(ctx, "run-bump-comment")
	require.NoError(t, err)
	assert.Equal(t, 3, got.PRState.CommentIterations["IC_root_a"],
		"three bumps must persist count=3")

	// 3. Bumping a different root tracks independently.
	require.NoError(t, store.BumpCommentIteration(ctx, "run-bump-comment", "IC_root_b"))
	got, err = store.Get(ctx, "run-bump-comment")
	require.NoError(t, err)
	assert.Equal(t, 3, got.PRState.CommentIterations["IC_root_a"],
		"first root count must survive bumps on a different root")
	assert.Equal(t, 1, got.PRState.CommentIterations["IC_root_b"],
		"second root must initialise independently at count=1")

	// 4. Every other PRState field and the merge_cleanup_state column
	// must survive untouched. CheckFixIterations is the load-bearing
	// one — a JSON_SET path that targeted the wrong sibling map would
	// silently reset the per-check retry budget on every comment bump.
	assert.Equal(t, 42, got.PRState.PRNumber,
		"PRNumber must survive BumpCommentIteration")
	assert.Equal(t, "open", got.PRState.LastState,
		"LastState must survive BumpCommentIteration")
	assert.Equal(t, []string{"IC_100"}, got.PRState.SeenCommentIDs,
		"SeenCommentIDs must survive BumpCommentIteration")
	assert.Equal(t, []string{"PRR_100"}, got.PRState.SeenReviewIDs,
		"SeenReviewIDs must survive BumpCommentIteration")
	assert.Equal(t, []string{"ci"}, got.PRState.CompletedCheckNames,
		"CompletedCheckNames must survive BumpCommentIteration")
	assert.Equal(t, map[string]int{"build": 2}, got.PRState.CheckFixIterations,
		"CheckFixIterations must survive BumpCommentIteration verbatim — "+
			"the setter must not write the sibling iteration map")
	assert.Equal(t, broker.CleanupStateTicketClosed, got.MergeCleanupState,
		"merge_cleanup_state must survive BumpCommentIteration verbatim — "+
			"the setter must not read or write this column")

	// 5. Missing run → ErrRunNotFound so the agent's loop-guard write
	// can drop instead of retrying forever against a pruned run.
	err = store.BumpCommentIteration(ctx, "run-missing", "IC_root")
	require.Error(t, err)
	assert.True(t, errors.Is(err, broker.ErrRunNotFound),
		"expected ErrRunNotFound, got %v", err)
}

// TestDoltStore_BumpCheckIteration is the CheckFixIterations counterpart
// to TestDoltStore_BumpCommentIteration. It exercises the same contract
// against a real Dolt row so a regression in the check-namespace bumper
// is caught independently of the in-memory test stores — otherwise a
// JSON_SET path that silently targeted comment_iterations (or wrote the
// wrong map back) would only surface in production:
//
//  1. Bumping a check name with no prior count initialises the map and
//     persists count=1.
//  2. Subsequent bumps monotonically increase the per-check counter.
//  3. Bumping a different check tracks independently of the first.
//  4. Other PRState fields (LastState, SeenCommentIDs, SeenReviewIDs,
//     CompletedCheckNames, CommentIterations) and the merge_cleanup_state
//     column are NEVER touched on the way through.
//  5. A missing run surfaces ErrRunNotFound so callers can abandon
//     stale references.
func TestDoltStore_BumpCheckIteration(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	// Seed a run with poller-owned PRState fields populated and a
	// non-pending merge_cleanup_state so we can verify those survive
	// every BumpCheckIteration call below. CommentIterations is the
	// sibling map that must NOT be touched by the check-namespace bumper.
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: "run-bump-check", TicketID: "ticket-1",
		State: task.StateRunning, Stage: protocol.StageImplement,
		PRState: broker.PRState{
			PRNumber:            42,
			LastState:           "open",
			LastObservedUpdAt:   now,
			SeenCommentIDs:      []string{"IC_100"},
			SeenReviewIDs:       []string{"PRR_100"},
			CompletedCheckNames: []string{"ci"},
			CommentIterations:   map[string]int{"IC_root": 2},
		},
		CreatedAt: now, UpdatedAt: now,
	}))
	require.NoError(t, store.SetMergeCleanupState(
		ctx, "run-bump-check", broker.CleanupStateTicketClosed))

	// 1. First bump initialises the map at count=1.
	require.NoError(t, store.BumpCheckIteration(ctx, "run-bump-check", "build"))
	got, err := store.Get(ctx, "run-bump-check")
	require.NoError(t, err)
	assert.Equal(t, 1, got.PRState.CheckFixIterations["build"],
		"first bump must persist count=1")

	// 2. Subsequent bumps monotonically increase.
	require.NoError(t, store.BumpCheckIteration(ctx, "run-bump-check", "build"))
	require.NoError(t, store.BumpCheckIteration(ctx, "run-bump-check", "build"))
	got, err = store.Get(ctx, "run-bump-check")
	require.NoError(t, err)
	assert.Equal(t, 3, got.PRState.CheckFixIterations["build"],
		"three bumps must persist count=3")

	// 3. Bumping a different check tracks independently.
	require.NoError(t, store.BumpCheckIteration(ctx, "run-bump-check", "lint"))
	got, err = store.Get(ctx, "run-bump-check")
	require.NoError(t, err)
	assert.Equal(t, 3, got.PRState.CheckFixIterations["build"],
		"first check count must survive bumps on a different check")
	assert.Equal(t, 1, got.PRState.CheckFixIterations["lint"],
		"second check must initialise independently at count=1")

	// 4. Every other PRState field and the merge_cleanup_state column
	// must survive untouched. CommentIterations is the load-bearing
	// one — a JSON_SET path that targeted the wrong sibling map would
	// silently reset the per-thread loop guard on every check bump.
	assert.Equal(t, 42, got.PRState.PRNumber,
		"PRNumber must survive BumpCheckIteration")
	assert.Equal(t, "open", got.PRState.LastState,
		"LastState must survive BumpCheckIteration")
	assert.Equal(t, []string{"IC_100"}, got.PRState.SeenCommentIDs,
		"SeenCommentIDs must survive BumpCheckIteration")
	assert.Equal(t, []string{"PRR_100"}, got.PRState.SeenReviewIDs,
		"SeenReviewIDs must survive BumpCheckIteration")
	assert.Equal(t, []string{"ci"}, got.PRState.CompletedCheckNames,
		"CompletedCheckNames must survive BumpCheckIteration")
	assert.Equal(t, map[string]int{"IC_root": 2}, got.PRState.CommentIterations,
		"CommentIterations must survive BumpCheckIteration verbatim — "+
			"the setter must not write the sibling iteration map")
	assert.Equal(t, broker.CleanupStateTicketClosed, got.MergeCleanupState,
		"merge_cleanup_state must survive BumpCheckIteration verbatim — "+
			"the setter must not read or write this column")

	// 5. Missing run → ErrRunNotFound so the agent's loop-guard write
	// can drop instead of retrying forever against a pruned run.
	err = store.BumpCheckIteration(ctx, "run-missing", "build")
	require.Error(t, err)
	assert.True(t, errors.Is(err, broker.ErrRunNotFound),
		"expected ErrRunNotFound, got %v", err)
}

// TestDoltStore_BumpCommentIteration_AtomicUnderConcurrency pins the
// load-bearing concurrency property the prior reviewer flagged: with a
// SELECT-then-UPDATE implementation, two concurrent bumps can both
// read the same pre-increment value and both write n+1, dropping one
// increment. Each statement is its own auto-commit transaction with no
// overlapping read+write window, so Dolt does not detect that as a
// serialization failure — the lost update is silent.
//
// The production fix expresses the entire read-compute-write as a
// single UPDATE whose SET expression references the column being
// written. Within one UPDATE the engine reads, computes, and writes
// the matched row's value as a single atomic operation per row;
// concurrent UPDATEs on the same row either serialize behind row
// locks or commit-time conflict and one is aborted with a Dolt
// 1213/40001 that the retry loop replays against the post-commit
// value. Either way no increment is lost.
//
// Without this test, the agent-side fakes (which use a sync.Mutex and
// therefore truly serialize calls) would mask the bug — the unit
// tests would happily pass against a broken read-then-update
// implementation. Running 16 goroutines × 8 bumps each against a real
// Dolt row exercises the contention surface and pins the contract.
func TestDoltStore_BumpCommentIteration_AtomicUnderConcurrency(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	const runID = "run-bump-comment-concurrent"
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: runID, TicketID: "ticket-bump-concurrent",
		State: task.StateRunning, Stage: protocol.StageImplement,
		CreatedAt: now, UpdatedAt: now,
	}))

	// Contention shape: enough goroutines and bumps to make a lost
	// update statistically unmissable on the prior implementation,
	// while staying small enough that the test finishes in the
	// integration-test budget. 16 × 8 = 128 total bumps; an
	// implementation that loses even one increment fails the
	// equality assertion below.
	const goroutines = 16
	const bumpsPerGoroutine = 8
	const threadRoot = "<bump-test@honeycomb.local>"

	var wg sync.WaitGroup
	wg.Add(goroutines)
	errCh := make(chan error, goroutines*bumpsPerGoroutine)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < bumpsPerGoroutine; j++ {
				if err := store.BumpCommentIteration(ctx, runID, threadRoot); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("BumpCommentIteration returned error during concurrent run: %v", err)
	}

	got, err := store.Get(ctx, runID)
	require.NoError(t, err)
	expected := goroutines * bumpsPerGoroutine
	assert.Equal(t, expected, got.PRState.CommentIterations[threadRoot],
		"concurrent BumpCommentIteration calls must not lose increments — "+
			"final count must equal the total number of bump calls (%d). "+
			"A smaller value proves the implementation is read-then-update "+
			"under the hood and concurrent calls can race; the SET clause "+
			"must reference pr_state inside one statement so the engine "+
			"performs the increment atomically per row.", expected)
}

// TestDoltStore_BumpCheckIteration_AtomicUnderConcurrency is the
// CheckFixIterations counterpart to
// TestDoltStore_BumpCommentIteration_AtomicUnderConcurrency. The two
// methods share an implementation strategy but live as separate
// surfaces, so a regression in either's atomicity contract must be
// caught independently — otherwise a JSON_SET path that silently
// targeted the comment_iterations sibling map (or a future refactor
// that re-introduced read-then-update) would only surface in
// production where it would silently undercount remediation attempts
// and let the agent loop forever on a check it should have abandoned.
func TestDoltStore_BumpCheckIteration_AtomicUnderConcurrency(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	const runID = "run-bump-check-concurrent"
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: runID, TicketID: "ticket-bump-check-concurrent",
		State: task.StateRunning, Stage: protocol.StageImplement,
		CreatedAt: now, UpdatedAt: now,
	}))

	const goroutines = 16
	const bumpsPerGoroutine = 8
	const checkName = "build/lint"

	var wg sync.WaitGroup
	wg.Add(goroutines)
	errCh := make(chan error, goroutines*bumpsPerGoroutine)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < bumpsPerGoroutine; j++ {
				if err := store.BumpCheckIteration(ctx, runID, checkName); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("BumpCheckIteration returned error during concurrent run: %v", err)
	}

	got, err := store.Get(ctx, runID)
	require.NoError(t, err)
	expected := goroutines * bumpsPerGoroutine
	assert.Equal(t, expected, got.PRState.CheckFixIterations[checkName],
		"concurrent BumpCheckIteration calls must not lose increments — "+
			"final count must equal the total number of bump calls (%d). "+
			"A smaller value proves the implementation is read-then-update "+
			"and concurrent calls can race.", expected)
}

// TestDoltStore_BumpIterations_DistinctKeysIndependent verifies that
// concurrent bumps on disjoint keys within the same run accumulate
// independently. This is the property that lets the comment loop
// guard track per-thread budgets without locks at the agent level —
// each Message-ID gets its own counter and bumps on different threads
// can interleave freely without either losing increments or clobbering
// the sibling key.
//
// The test also exercises that comment_iterations and
// check_fix_iterations sibling maps remain disjoint under concurrent
// load: a JSON_SET path that accidentally targeted the wrong sibling
// would surface here as a per-key count drop on the unintended map.
func TestDoltStore_BumpIterations_DistinctKeysIndependent(t *testing.T) {
	testutil.RequireDolt(t)
	db := dolttest.DoltDB(t)
	store := broker.NewDoltStore(db)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	const runID = "run-bump-distinct"
	require.NoError(t, store.Upsert(ctx, broker.RunRecord{
		RunID: runID, TicketID: "ticket-distinct",
		State: task.StateRunning, Stage: protocol.StageImplement,
		CreatedAt: now, UpdatedAt: now,
	}))

	commentRoots := []string{"<a@h>", "<b@h>", "<c@h>", "<d@h>"}
	checkNames := []string{"build", "lint", "vet", "test"}
	const bumpsPerKey = 6

	totalGoroutines := len(commentRoots) + len(checkNames)
	var wg sync.WaitGroup
	wg.Add(totalGoroutines)
	errCh := make(chan error, totalGoroutines*bumpsPerKey)
	for _, root := range commentRoots {
		root := root
		go func() {
			defer wg.Done()
			for j := 0; j < bumpsPerKey; j++ {
				if err := store.BumpCommentIteration(ctx, runID, root); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	for _, name := range checkNames {
		name := name
		go func() {
			defer wg.Done()
			for j := 0; j < bumpsPerKey; j++ {
				if err := store.BumpCheckIteration(ctx, runID, name); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("Bump call returned error: %v", err)
	}

	got, err := store.Get(ctx, runID)
	require.NoError(t, err)
	for _, root := range commentRoots {
		assert.Equal(t, bumpsPerKey, got.PRState.CommentIterations[root],
			"comment thread %q should accumulate exactly %d bumps",
			root, bumpsPerKey)
	}
	for _, name := range checkNames {
		assert.Equal(t, bumpsPerKey, got.PRState.CheckFixIterations[name],
			"check %q should accumulate exactly %d bumps",
			name, bumpsPerKey)
	}
	assert.Len(t, got.PRState.CommentIterations, len(commentRoots),
		"comment_iterations must contain exactly the keys we bumped — "+
			"a stray entry proves a check bump leaked into the wrong sibling map")
	assert.Len(t, got.PRState.CheckFixIterations, len(checkNames),
		"check_fix_iterations must contain exactly the keys we bumped — "+
			"a stray entry proves a comment bump leaked into the wrong sibling map")
}
