package broker

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/worktree"
)

func TestApproveGate(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine", "review"})
	obs := NewObserver(16)
	b = b.WithObserver(obs)

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	// Manually advance task to gated state for testing.
	b.mu.Lock()
	tsk := b.tasks[taskID]
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	b.gateResultIDs[taskID] = "<gate-approve@honeycomb.local>"
	b.mu.Unlock()

	err = b.ApproveGate(ctx, taskID, "")
	require.NoError(t, err)

	b.mu.RLock()
	state := b.tasks[taskID].State
	// Approval clears the gate slot so subsequent recordRun snapshots
	// don't advertise a stale gate ID as "currently in flight" after the
	// task has moved on to the next stage. The approved gate's ID is
	// still durable via gate_verdicts and the emitted EventGateApproved.
	_, gateIDExists := b.gateResultIDs[taskID]
	b.mu.RUnlock()
	assert.Equal(t, task.StateQueued, state)
	assert.False(t, gateIDExists, "gate result ID must be cleared on approval — otherwise recordRun leaks it onto later rows")

	// Drain events and verify GateMessageID on the approve event.
	for {
		select {
		case ev := <-obs.Events():
			if ev.Type == EventGateApproved {
				assert.Equal(t, "<gate-approve@honeycomb.local>", ev.GateMessageID,
					"approve event should carry gate message ID captured before the clear")
				return
			}
		default:
			t.Fatal("expected EventGateApproved in observer events")
		}
	}
}

func TestApproveGate_NotGated(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine"})

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	err = b.ApproveGate(ctx, taskID, "")
	require.Error(t, err, "should error when task is not in gated state")
}

func TestApproveGate_NotFound(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine"})

	ctx := context.Background()
	err := b.ApproveGate(ctx, "nonexistent-task", "")
	require.Error(t, err)
	// NewBroker's default store is NoopRunStore, which returns
	// ErrRunNotFound for unknown IDs. The resurrection path wraps that
	// into the approve-gate envelope; the underlying sentinel must
	// remain identifiable so callers can distinguish "no such run"
	// from other resurrection failures.
	assert.True(t, errors.Is(err, ErrRunNotFound),
		"missing run must wrap ErrRunNotFound so the TUI can distinguish absence from other adoption failures")
}

// TestApproveGate_Resurrects covers the post-mortem operator override:
// after retries exhaust at the review gate, the task is pruned from the
// in-memory cohort and persisted as StateFailed. ApproveGate must
// transparently rehydrate the run via AdoptRunByID, look up the last
// gate verdict to confirm the run died at a gate (not at a stage
// process exit), and advance the task — exactly mirroring RetryStage's
// resurrection contract for the gate-approval path.
func TestApproveGate_Resurrects(t *testing.T) {
	repoRoot := t.TempDir()
	mgr := worktree.NewManager(repoRoot, worktree.WithRunner(
		func(_ context.Context, _ string, _ ...string) ([]byte, error) {
			return nil, nil
		},
	))
	branch := "honeycomb/run-resurrect-approve"
	require.NoError(t, os.MkdirAll(mgr.Path(branch), 0o755))

	store := newMemStore(RunRecord{
		RunID:    "run-resurrect-approve",
		TicketID: "ticket-zz",
		State:    task.StateFailed,
		Stage:    protocol.StageReview,
	})
	// Seed the FAIL verdict that retries-exhausted would have written
	// before the task transitioned to StateFailed. Without this row
	// the resurrection path treats the failure as stage-side (no gate
	// to override) and refuses the approval.
	require.NoError(t, store.RecordVerdict(context.Background(), Verdict{
		RunID:           "run-resurrect-approve",
		Stage:           protocol.StageReview,
		GateIndex:       0,
		ResultMessageID: "<gate-fail@honeycomb.local>",
		Result:          "FAIL",
	}))

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithRunStore(store).
		WithWorktreeManager(mgr).
		WithWorktreeStages(map[protocol.Stage]bool{protocol.StageReview: true})
	obs := NewObserver(16)
	b = b.WithObserver(obs)

	err := b.ApproveGate(context.Background(), "run-resurrect-approve", "operator override: env-blocked verification")
	require.NoError(t, err, "ApproveGate must transparently resurrect a pruned terminal-failed gated run")

	b.mu.RLock()
	tsk, ok := b.tasks["run-resurrect-approve"]
	b.mu.RUnlock()
	require.True(t, ok, "resurrection must register the task in the in-memory cohort")
	require.NotNil(t, tsk)
	// Review is the last gated stage in defaultStages followed by Compound.
	// EventGateApproved on a non-final stage advances to the next stage's
	// queue; the side-effect path in Task.Transition runs advanceStage.
	assert.Equal(t, task.StateQueued, tsk.State, "resurrected approval advances state past the failed gate")
	assert.Equal(t, protocol.StageCompound, tsk.Stage, "advanceStage must move past the resurrected gate's stage")

	// Drain events: the resurrection signal must precede the approval so
	// observers can correlate the override with its rehydration.
	var sawResurrect, sawApprove bool
drain:
	for {
		select {
		case ev := <-obs.Events():
			switch ev.Type {
			case EventRunResurrected:
				sawResurrect = true
			case EventGateApproved:
				sawApprove = true
			}
		default:
			break drain
		}
	}
	assert.True(t, sawResurrect, "ApproveGate's resurrection path must emit EventRunResurrected before the approval lands")
	assert.True(t, sawApprove, "EventGateApproved must fire so downstream observers see the post-mortem override")
}

// TestApproveGate_Resurrect_NoVerdict pins the eligibility check: a
// run that died at a stage process exit has no gate verdict for the
// current stage / gateIndex; ApproveGate must refuse the override and
// point the operator at /retry rather than fabricating a PASS verdict
// against a gate that never ran.
func TestApproveGate_Resurrect_NoVerdict(t *testing.T) {
	store := newMemStore(RunRecord{
		RunID:    "run-no-verdict",
		TicketID: "ticket-nv",
		State:    task.StateFailed,
		// StageRefine is intentionally NOT in worktreeStages so the
		// adoption path skips the worktree existence check, keeping
		// this test focused on the verdict-eligibility branch.
		Stage: protocol.StageRefine,
	})

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithRunStore(store)

	err := b.ApproveGate(context.Background(), "run-no-verdict", "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no gate verdict to override",
		"resurrected approval without a recorded verdict must surface the eligibility error so operators get a /retry hint")
}

func TestRejectGate(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine", "review"})
	obs := NewObserver(16)
	b = b.WithObserver(obs)

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	// Manually advance task to gated state.
	b.mu.Lock()
	tsk := b.tasks[taskID]
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	b.gateResultIDs[taskID] = "<gate-reject@honeycomb.local>"
	b.mu.Unlock()

	err = b.RejectGate(ctx, taskID)
	require.NoError(t, err)

	b.mu.RLock()
	tsk = b.tasks[taskID]
	state := tsk.State
	// Gate result ID should survive rejection (cleaned up at terminal prune).
	_, gateIDExists := b.gateResultIDs[taskID]
	b.mu.RUnlock()
	assert.Equal(t, task.StateFailed, state)
	assert.True(t, gateIDExists, "gate result ID should survive rejection")

	// Drain events and verify GateMessageID on the reject event.
	for {
		select {
		case ev := <-obs.Events():
			if ev.Type == EventGateRejected {
				assert.Equal(t, "<gate-reject@honeycomb.local>", ev.GateMessageID,
					"reject event should carry gate message ID")
				return
			}
		default:
			t.Fatal("expected EventGateRejected in observer events")
		}
	}
}

func TestRejectGate_NotGated(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine"})

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	err = b.RejectGate(ctx, taskID)
	require.Error(t, err, "should error when task is not in gated state")
}

// TestRequestChanges_RetryAvailable pins the core semantic split between
// /changes and /reject: when retries remain, the operator path drives the
// task back through the retry loop with the feedback article as the new
// stage input — it does NOT hard-fail like RejectGate would.
func TestRequestChanges_RetryAvailable(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine", "review"})
	// Allow at least one retry so RequestChanges picks the retry branch.
	b = b.WithMaxRetries(func(_ protocol.Stage) int { return 2 })
	obs := NewObserver(16)
	b = b.WithObserver(obs)

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	b.mu.Lock()
	tsk := b.tasks[taskID]
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	b.gateResultIDs[taskID] = "<feedback@honeycomb.local>"
	b.mu.Unlock()

	err = b.RequestChanges(ctx, taskID)
	require.NoError(t, err)

	b.mu.RLock()
	tsk = b.tasks[taskID]
	state := tsk.State
	retryCount := tsk.RetryCount
	parent := tsk.ParentMsgID
	stageName := tsk.Stage
	b.mu.RUnlock()

	// The task must reenter the queued state for a retry — NOT StateFailed,
	// which is what RejectGate would do. This is the whole point of the
	// /changes path.
	assert.Equal(t, task.StateQueued, state,
		"RequestChanges with retries remaining must queue a retry, not fail the task")
	assert.Equal(t, 1, retryCount, "retry counter must advance")
	assert.Equal(t, "<feedback@honeycomb.local>", parent,
		"ParentMsgID must point to the feedback article so the retry reads operator feedback as input")
	assert.Equal(t, protocol.Stage("refine"), stageName,
		"retry happens in place on the gated stage, not a different one")

	// The emitted EventGateRejected must carry the feedback Message-ID so
	// UI layers can link the retry to the feedback article.
	for {
		select {
		case ev := <-obs.Events():
			if ev.Type == EventGateRejected {
				assert.Equal(t, "<feedback@honeycomb.local>", ev.GateMessageID,
					"reject event must carry the feedback article's Message-ID")
				assert.Equal(t, 1, ev.RetryCount,
					"reject event must reflect the post-increment retry count")
				return
			}
		default:
			t.Fatal("expected EventGateRejected in observer events")
		}
	}
}

// TestRequestChanges_RetriesExhausted pins the bounded-failure fallback:
// once retry budget is spent, RequestChanges degrades to RejectGate
// semantics so a runaway /changes loop can't iterate forever.
func TestRequestChanges_RetriesExhausted(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine", "review"})
	// Zero-retry budget forces the retries-exhausted branch on the first
	// /changes call — simpler than advancing RetryCount by hand.
	b = b.WithMaxRetries(func(_ protocol.Stage) int { return 0 })
	obs := NewObserver(16)
	b = b.WithObserver(obs)

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	b.mu.Lock()
	tsk := b.tasks[taskID]
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	b.gateResultIDs[taskID] = "<feedback-exhausted@honeycomb.local>"
	b.mu.Unlock()

	err = b.RequestChanges(ctx, taskID)
	require.NoError(t, err)

	b.mu.RLock()
	state := b.tasks[taskID].State
	b.mu.RUnlock()
	assert.Equal(t, task.StateFailed, state,
		"RequestChanges with no retries remaining must fall through to terminal failure")

	for {
		select {
		case ev := <-obs.Events():
			if ev.Type == EventGateRejected {
				assert.Equal(t, "<feedback-exhausted@honeycomb.local>", ev.GateMessageID)
				return
			}
		default:
			t.Fatal("expected EventGateRejected in observer events")
		}
	}
}

func TestRequestChanges_NotGated(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine"})

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	err = b.RequestChanges(ctx, taskID)
	require.Error(t, err, "should error when task is not in gated state")
}

func TestRequestChanges_NotFound(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine"})

	ctx := context.Background()
	err := b.RequestChanges(ctx, "nonexistent-task")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
}

// TestRequestChanges_RouteEvaluatorMatches pins the reroute branch: when a
// route evaluator is configured and its rule matches the operator exit
// code, /changes must divert to the target stage (emitting EventRouting
// and EventRouteDecided) rather than retry-in-place. This mirrors the
// automated gate-reject path at broker.go handleGateReject, so /changes
// and an automated reject with the same rule set behave symmetrically.
func TestRequestChanges_RouteEvaluatorMatches(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine", "analyze", "review"})
	b = b.WithMaxRetries(func(_ protocol.Stage) int { return 2 })
	b = b.WithRouteEvaluator(&mockEvaluator{
		target:  protocol.Stage("refine"),
		reason:  "operator requested changes → back to refine",
		matched: true,
	})
	obs := NewObserver(16)
	b = b.WithObserver(obs)

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-route")
	require.NoError(t, err)

	// Advance the task through refine → analyze → review so the gated
	// stage is review (giving the router a concrete prior stage to jump
	// back to) and the feedback article is threaded on the gate slot.
	b.mu.Lock()
	tsk := b.tasks[taskID]
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	tsk.Transition(task.EventStageStarted)  //nolint:errcheck
	tsk.Transition(task.EventStageComplete) //nolint:errcheck
	b.gateResultIDs[taskID] = "<reroute-feedback@honeycomb.local>"
	b.mu.Unlock()

	err = b.RequestChanges(ctx, taskID)
	require.NoError(t, err)

	// Drain the observer and look for the three-event signature the
	// routing branch emits: rejected → routing → route decided.
	var sawRejected, sawRouting, sawRouteDecided bool
	var routedTarget protocol.Stage
	for i := 0; i < 16; i++ {
		select {
		case ev := <-obs.Events():
			switch ev.Type {
			case EventGateRejected:
				sawRejected = true
				assert.Equal(t, "<reroute-feedback@honeycomb.local>", ev.GateMessageID,
					"reject event must carry the feedback article's Message-ID")
			case EventRouting:
				sawRouting = true
			case EventRouteDecided:
				sawRouteDecided = true
				routedTarget = ev.Stage
			}
		default:
			// Drained; stop scanning.
			i = 16
		}
	}
	assert.True(t, sawRejected, "routing branch must emit EventGateRejected first")
	assert.True(t, sawRouting, "routing branch must emit EventRouting")
	assert.True(t, sawRouteDecided, "routing branch must emit EventRouteDecided after transition")
	assert.Equal(t, protocol.Stage("refine"), routedTarget,
		"route target must match the evaluator's matched stage")

	// The task itself must now be queued against the target stage (not
	// the gated stage), carrying the feedback Message-ID so the rerouted
	// agent reads the operator's text.
	b.mu.RLock()
	tsk = b.tasks[taskID]
	stageName := tsk.Stage
	state := tsk.State
	b.mu.RUnlock()
	assert.Equal(t, protocol.Stage("refine"), stageName,
		"reroute must land the task on the router's target stage, not the original gated stage")
	assert.Equal(t, task.StateQueued, state,
		"reroute must queue the target stage, not fail the task")
}

func TestRetryStage(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine", "review"})
	obs := NewObserver(16)
	b = b.WithObserver(obs)

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	// Manually advance task to failed state.
	b.mu.Lock()
	tsk := b.tasks[taskID]
	tsk.Transition(task.EventStageStarted) //nolint:errcheck
	tsk.Transition(task.EventStageFailed)  //nolint:errcheck
	b.mu.Unlock()

	err = b.RetryStage(ctx, taskID, "refine")
	require.NoError(t, err)

	b.mu.RLock()
	tsk = b.tasks[taskID]
	state := tsk.State
	b.mu.RUnlock()
	assert.Equal(t, task.StateQueued, state)
}

func TestRetryStage_NotFailed(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine"})

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	// Task is queued, not failed.
	err = b.RetryStage(ctx, taskID, "refine")
	require.Error(t, err, "should error when task is not in failed state")
}

func TestRerouteTask(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine", "review"})
	obs := NewObserver(16)
	b = b.WithObserver(obs)

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	// Manually advance task to failed state.
	b.mu.Lock()
	tsk := b.tasks[taskID]
	tsk.Transition(task.EventStageStarted) //nolint:errcheck
	tsk.Transition(task.EventStageFailed)  //nolint:errcheck
	b.mu.Unlock()

	err = b.RerouteTask(ctx, taskID, "refine")
	require.NoError(t, err)

	b.mu.RLock()
	tsk = b.tasks[taskID]
	state := tsk.State
	stage := tsk.Stage
	b.mu.RUnlock()
	assert.Equal(t, task.StateQueued, state)
	assert.Equal(t, protocol.Stage("refine"), stage)
}

func TestRerouteTask_NotFailedOrRouting(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine", "review"})

	ctx := context.Background()
	taskID, err := b.Submit(ctx, "ticket-1")
	require.NoError(t, err)

	// Task is queued, not failed or routing.
	err = b.RerouteTask(ctx, taskID, "review")
	require.Error(t, err, "should error when task is not in failed or routing state")
}

// TestAdoptRunByID covers the targeted-resurrection contract used by the
// TUI / coordinator to reattach a terminal-failed run to the broker. The
// success path validates that a StateFailed record with an existing
// worktree is rehydrated and surfaces an EventRunResurrected; the
// failure paths pin the safety constraints (run-not-found, ineligible
// state, missing worktree, double-adoption) so a regression there
// surfaces as a structured error rather than silent re-dispatch.
func TestAdoptRunByID(t *testing.T) {
	t.Run("happy path: failed run with worktree is adopted and emits resurrected event", func(t *testing.T) {
		repoRoot := t.TempDir()
		mgr := worktree.NewManager(repoRoot, worktree.WithRunner(
			func(_ context.Context, _ string, _ ...string) ([]byte, error) {
				return nil, nil
			},
		))
		// Pre-create the conventional worktree dir so adoption sees it.
		branch := "honeycomb/run-resurrect-1"
		require.NoError(t, os.MkdirAll(mgr.Path(branch), 0o755))

		store := newMemStore(RunRecord{
			RunID:    "run-resurrect-1",
			TicketID: "ticket-1",
			State:    task.StateFailed,
			Stage:    protocol.StageImplement,
		})

		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).
			WithRunStore(store).
			WithWorktreeManager(mgr).
			WithWorktreeStages(map[protocol.Stage]bool{protocol.StageImplement: true})
		obs := NewObserver(16)
		b = b.WithObserver(obs)

		got, err := b.AdoptRunByID(context.Background(), "run-resurrect-1")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, task.StateFailed, got.State,
			"resurrected task must keep its persisted state so RetryStage's StateFailed guard passes")
		assert.Equal(t, protocol.StageImplement, got.Stage)

		// Drain events looking for the resurrection signal — the
		// observer must see the rehydration land before any
		// downstream caller emits subsequent transitions.
		seen := false
		for !seen {
			select {
			case ev := <-obs.Events():
				if ev.Type == EventRunResurrected {
					assert.Equal(t, "run-resurrect-1", ev.RunID)
					assert.Equal(t, "ticket-1", ev.TicketID)
					seen = true
				}
			default:
				t.Fatal("expected EventRunResurrected on observer channel")
			}
		}
	})

	t.Run("missing worktree on a worktree stage rejects adoption", func(t *testing.T) {
		repoRoot := t.TempDir()
		mgr := worktree.NewManager(repoRoot, worktree.WithRunner(
			func(_ context.Context, _ string, _ ...string) ([]byte, error) {
				return nil, nil
			},
		))

		store := newMemStore(RunRecord{
			RunID:    "run-missing-wt",
			TicketID: "ticket-x",
			State:    task.StateFailed,
			Stage:    protocol.StageImplement,
		})

		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).
			WithRunStore(store).
			WithWorktreeManager(mgr).
			WithWorktreeStages(map[protocol.Stage]bool{protocol.StageImplement: true})

		_, err := b.AdoptRunByID(context.Background(), "run-missing-wt")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "worktree",
			"missing worktree must be called out so the TUI can hint at /run")
	})

	t.Run("non-worktree stage adopts even without worktree dir", func(t *testing.T) {
		store := newMemStore(RunRecord{
			RunID:    "run-refine-failed",
			TicketID: "ticket-r",
			State:    task.StateFailed,
			Stage:    protocol.StageRefine,
		})

		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).
			WithRunStore(store).
			WithWorktreeStages(map[protocol.Stage]bool{protocol.StageImplement: true})

		got, err := b.AdoptRunByID(context.Background(), "run-refine-failed")
		require.NoError(t, err, "non-worktree stages must not gate on worktree existence")
		assert.Equal(t, protocol.StageRefine, got.Stage)
	})

	t.Run("non-failed state is rejected", func(t *testing.T) {
		store := newMemStore(RunRecord{
			RunID: "run-completed",
			State: task.StateCompleted,
			Stage: protocol.StageRefine,
		})

		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithRunStore(store)

		_, err := b.AdoptRunByID(context.Background(), "run-completed")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not eligible")
	})

	t.Run("not found in store surfaces ErrRunNotFound", func(t *testing.T) {
		store := newMemStore()

		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithRunStore(store)

		_, err := b.AdoptRunByID(context.Background(), "run-missing")
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrRunNotFound),
			"underlying ErrRunNotFound must be wrapped (not replaced) so callers can identify the absence")
	})

	t.Run("already-active task is rejected", func(t *testing.T) {
		store := newMemStore(RunRecord{
			RunID: "run-active",
			State: task.StateFailed,
			Stage: protocol.StageRefine,
		})

		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithRunStore(store)

		// First adoption should succeed.
		_, err := b.AdoptRunByID(context.Background(), "run-active")
		require.NoError(t, err)

		// Second adoption must fail rather than clobber the live task.
		_, err = b.AdoptRunByID(context.Background(), "run-active")
		require.Error(t, err)
		require.ErrorIs(t, err, ErrAlreadyInCohort,
			"collision must wrap ErrAlreadyInCohort so callers can match the sentinel via errors.Is rather than the exact message")
	})

	t.Run("empty run id is rejected", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithRunStore(newMemStore())

		_, err := b.AdoptRunByID(context.Background(), "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "empty runID")
	})
}

// TestAdoptRunByID_Concurrency pins the TOCTOU fix: many goroutines
// racing on the same RunID must converge on exactly one successful
// adoption, with every losing caller surfacing the structured
// "already in active cohort" error rather than silently clobbering the
// winner's task in b.tasks. Before the fix, the RLock pre-check ran
// before the store lookup and worktree stat, releasing the lock long
// enough for two callers to both observe "not present" and both reach
// AdoptRun where the second caller's b.tasks[r.RunID] = t silently
// overwrote the first. Anchoring the authoritative collision check
// inside AdoptRun under b.mu.Lock() collapses that window.
//
// Determinism: a naive close(start) channel barrier is unreliable
// because the Go scheduler can let the first-released worker run
// AdoptRunByID end-to-end (RLock pre-check + store.Get + AdoptRun
// b.mu.Lock + AdoptRun b.mu.Unlock) before its siblings ever leave
// the channel receive. When that happens, the losing workers see
// b.tasks already populated at the RLock pre-check and short-circuit
// out — the authoritative AdoptRun gate is never even contended, and
// the test could pass even if the gate were broken.
//
// To force real contention, this test installs a beforeGet hook on
// the memRunStore. Every worker parks inside store.Get on an arrival
// WaitGroup; only after all workers have arrived does the test
// release them via close(release). At that point every worker is
// already past the RLock pre-check (which sees an empty cohort) and
// every worker proceeds to AdoptRun simultaneously — exactly the
// window the lock-tightening fix is meant to close.
func TestAdoptRunByID_Concurrency(t *testing.T) {
	const (
		runID   = "run-race"
		workers = 16
	)

	store := newMemStore(RunRecord{
		RunID:    runID,
		TicketID: "ticket-race",
		State:    task.StateFailed,
		// Refine is not in the configured worktreeStages map, so the
		// strict worktree existence check is skipped — keeping the
		// test focused on the lock-window race rather than worktree
		// setup.
		Stage: protocol.StageRefine,
	})

	// Arrival barrier: every worker signals arrived.Done() and blocks
	// on <-release inside store.Get. The main goroutine waits for all
	// workers to arrive, then closes release to fire them off in the
	// same scheduler window. After close(release) the <-release receive
	// completes instantly — but arrived.Done() would still drive the
	// WaitGroup negative and panic if the hook ever fired more than
	// workers times. The "no-op after close" property therefore assumes
	// no late re-entry; it is NOT a claim that late re-entry would be
	// safe.
	//
	// Safety relies on the call-count invariant: each worker calls
	// AdoptRunByID exactly once, and AdoptRunByID calls store.Get at
	// most once per invocation. With workers=16 the hook fires at most
	// 16 times — exactly matching arrived.Add(workers) — so
	// arrived.Done() never overshoots.
	var arrived sync.WaitGroup
	arrived.Add(workers)
	release := make(chan struct{})
	store.beforeGet = func() {
		arrived.Done()
		<-release
	}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithRunStore(store)

	ctx := context.Background()

	var wg sync.WaitGroup
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := b.AdoptRunByID(ctx, runID)
			errs[idx] = err
		}(i)
	}

	// Wait until every worker is parked inside store.Get, then release
	// them simultaneously so they all converge on AdoptRun's
	// authoritative b.mu.Lock() gate.
	arrived.Wait()
	close(release)
	wg.Wait()

	successes := 0
	collisions := 0
	for _, err := range errs {
		if err == nil {
			successes++
			continue
		}
		// All non-nil errors must be the structured collision sentinel.
		// Any other error shape (store I/O, worktree stat, …) would
		// indicate a regression in the adoption path itself, not the
		// race we're testing.
		if errors.Is(err, ErrAlreadyInCohort) {
			collisions++
			continue
		}
		t.Fatalf("unexpected error from AdoptRunByID: %v", err)
	}

	assert.Equal(t, 1, successes,
		"exactly one goroutine must win the race; more than one means b.tasks was clobbered")
	assert.Equal(t, workers-1, collisions,
		"every losing goroutine must surface the structured collision error")

	// Crosscheck against the broker's actual state: even if the error
	// counts looked right, a buggy adoption path could in principle
	// leave duplicate or zero tasks in the cohort. The Tasks() snapshot
	// is the ground truth.
	statuses := b.Tasks()
	require.Len(t, statuses, 1, "exactly one task must be registered for the contended RunID")
	assert.Equal(t, runID, statuses[0].ID)
}

// TestRetryStage_Resurrects covers the daemon-restart UX hole: when an
// operator targets a terminal-failed run that has been pruned from the
// in-memory cohort, RetryStage transparently rehydrates it via
// AdoptRunByID and clamps RetryCount to maxRetries-1 so the resurrected
// run gets exactly one retry attempt before exhausting the cap. Pins
// both the rehydration AND the retry-counter math: a regression in
// either path either silently exceeds max_retries or fails to retry at
// all.
func TestRetryStage_Resurrects(t *testing.T) {
	const maxRetries = 3

	repoRoot := t.TempDir()
	mgr := worktree.NewManager(repoRoot, worktree.WithRunner(
		func(_ context.Context, _ string, _ ...string) ([]byte, error) {
			return nil, nil
		},
	))
	// Worktree must exist so the strict adoption path passes.
	branch := "honeycomb/run-resurrect-retry"
	require.NoError(t, os.MkdirAll(mgr.Path(branch), 0o755))

	store := newMemStore(RunRecord{
		RunID:    "run-resurrect-retry",
		TicketID: "ticket-z",
		State:    task.StateFailed,
		Stage:    protocol.StageImplement,
		// The previous failure left RetryCount at the cap. Without the
		// resurrection clamp this would either be ignored (silent
		// runaway) or push the next transition past max — the clamp
		// rebases it explicitly to max-1 so the EventStageRetry
		// increment lands at exactly max.
		RetryCount: maxRetries,
	})

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithRunStore(store).
		WithWorktreeManager(mgr).
		WithWorktreeStages(map[protocol.Stage]bool{protocol.StageImplement: true}).
		WithMaxRetries(func(_ protocol.Stage) int { return maxRetries })

	err := b.RetryStage(context.Background(), "run-resurrect-retry", protocol.StageImplement)
	require.NoError(t, err, "RetryStage must transparently resurrect a pruned terminal-failed run")

	b.mu.RLock()
	tsk, ok := b.tasks["run-resurrect-retry"]
	b.mu.RUnlock()
	require.True(t, ok, "resurrection must register the task in the in-memory cohort")
	require.NotNil(t, tsk)
	// EventStageRetry transitions Failed → Queued and increments
	// RetryCount. Pre-set was max-1 (=2); after the transition we
	// expect exactly max (=3) so the next failure terminates immediately.
	assert.Equal(t, task.StateQueued, tsk.State)
	assert.Equal(t, maxRetries, tsk.RetryCount,
		"retry counter must end at max so a single retry is granted and runaway is impossible")
}
