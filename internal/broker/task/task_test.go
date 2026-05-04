package task

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/protocol"
)

var defaultStages = []protocol.Stage{
	protocol.StageRefine,
	protocol.StageAnalyze,
	protocol.StageImplement,
	protocol.StageReview,
	protocol.StageCompound,
}

func TestNewTask(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)

	assert.Equal(t, "run-1", task.ID)
	assert.Equal(t, "ticket-42", task.TicketID)
	assert.Equal(t, StateQueued, task.State)
	assert.Equal(t, protocol.StageRefine, task.Stage)
	assert.Equal(t, 0, task.RetryCount)
	assert.Empty(t, task.History)
	assert.False(t, task.CreatedAt.IsZero())
}

func TestTransition_QueuedToRunning(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)

	err := task.Transition(EventStageStarted)
	require.NoError(t, err)

	assert.Equal(t, StateRunning, task.State)
	assert.Len(t, task.History, 1)
	assert.Equal(t, StateQueued, task.History[0].From)
	assert.Equal(t, StateRunning, task.History[0].To)
	assert.Equal(t, EventStageStarted, task.History[0].Event)
}

func TestTransition_RunningToGated(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, task.Transition(EventStageStarted))

	err := task.Transition(EventStageComplete)
	require.NoError(t, err)

	assert.Equal(t, StateGated, task.State)
}

func TestTransition_RunningToFailed(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, task.Transition(EventStageStarted))

	err := task.Transition(EventStageFailed)
	require.NoError(t, err)

	assert.Equal(t, StateFailed, task.State)
}

func TestTransition_GateApproved_AdvancesStage(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageComplete))

	err := task.Transition(EventGateApproved)
	require.NoError(t, err)

	assert.Equal(t, StateQueued, task.State)
	assert.Equal(t, protocol.StageAnalyze, task.Stage, "should advance to next stage")
}

func TestTransition_GateApproved_FinalStage_Completes(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)

	// Walk through all stages to Compound
	for range defaultStages[:len(defaultStages)-1] {
		require.NoError(t, task.Transition(EventStageStarted))
		require.NoError(t, task.Transition(EventStageComplete))
		require.NoError(t, task.Transition(EventGateApproved))
	}

	// Now at Compound (final stage), QUEUED
	assert.Equal(t, protocol.StageCompound, task.Stage)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageComplete))

	err := task.Transition(EventGateApproved)
	require.NoError(t, err)

	assert.Equal(t, StatePendingMerge, task.State)

	// Transition to completed via cleanup completion
	require.NoError(t, task.Transition(EventCleanupComplete))
	assert.Equal(t, StateCompleted, task.State)
}

// TestTransition_GateApproved_FromFailed pins the post-mortem approval
// path: an operator overrides a terminal-failed gate verdict via
// resurrection (Broker.AdoptRunByID + ApproveGate). EventGateApproved
// must be a legal transition out of StateFailed so the override lands on
// StateQueued (or StatePendingMerge for the final stage) without the
// state machine rejecting the resurrected approval.
func TestTransition_GateApproved_FromFailed(t *testing.T) {
	t.Run("non-final stage advances to queued at next stage", func(t *testing.T) {
		task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
		// Drive to a gate rejection on an early stage so isFinalStage
		// returns false and the post-mortem approval should advance.
		require.NoError(t, task.Transition(EventStageStarted))
		require.NoError(t, task.Transition(EventStageComplete))
		require.NoError(t, task.Transition(EventGateRejected))
		require.Equal(t, StateFailed, task.State)
		preStage := task.Stage

		require.NoError(t, task.Transition(EventGateApproved))
		assert.Equal(t, StateQueued, task.State, "post-mortem approval on a non-final stage advances to next stage's queue")
		assert.NotEqual(t, preStage, task.Stage, "advanceStage must run so the next stage is queued, not the failed one")
	})

	t.Run("final stage approval lands in pending_merge", func(t *testing.T) {
		task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
		// Walk through every stage to land on the final gate, then reject
		// to simulate retries-exhausted on the last stage.
		for range defaultStages[:len(defaultStages)-1] {
			require.NoError(t, task.Transition(EventStageStarted))
			require.NoError(t, task.Transition(EventStageComplete))
			require.NoError(t, task.Transition(EventGateApproved))
		}
		require.NoError(t, task.Transition(EventStageStarted))
		require.NoError(t, task.Transition(EventStageComplete))
		require.NoError(t, task.Transition(EventGateRejected))
		require.Equal(t, StateFailed, task.State)
		require.Equal(t, defaultStages[len(defaultStages)-1], task.Stage)

		require.NoError(t, task.Transition(EventGateApproved))
		assert.Equal(t, StatePendingMerge, task.State, "final-stage isFinalStage branch must redirect resurrected approval to pending_merge")
	})
}

func TestTransition_GateRejected(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageComplete))

	err := task.Transition(EventGateRejected)
	require.NoError(t, err)

	assert.Equal(t, StateFailed, task.State)
}

func TestTransition_FailedToRouting(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageFailed))

	err := task.Transition(EventRouteDecision)
	require.NoError(t, err)

	assert.Equal(t, StateRouting, task.State)
}

func TestTransition_RoutingToQueued_WithTargetStage(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageFailed))
	require.NoError(t, task.Transition(EventRouteDecision))

	err := task.Transition(EventRouteDecision, WithTargetStage(protocol.StageImplement))
	require.NoError(t, err)

	assert.Equal(t, StateQueued, task.State)
	assert.Equal(t, protocol.StageImplement, task.Stage)
	assert.Equal(t, 1, task.RetryCount)
}

func TestTransition_RetryCountIncrements(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)

	// First failure cycle
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageFailed))
	require.NoError(t, task.Transition(EventRouteDecision))
	require.NoError(t, task.Transition(EventRouteDecision, WithTargetStage(protocol.StageRefine)))
	assert.Equal(t, 1, task.RetryCount)

	// Second failure cycle
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageFailed))
	require.NoError(t, task.Transition(EventRouteDecision))
	require.NoError(t, task.Transition(EventRouteDecision, WithTargetStage(protocol.StageRefine)))
	assert.Equal(t, 2, task.RetryCount)
}

func TestTransition_RouteToInvalidStage(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageFailed))
	require.NoError(t, task.Transition(EventRouteDecision))

	err := task.Transition(EventRouteDecision, WithTargetStage("nonexistent"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid target stage")
	assert.Equal(t, StateRouting, task.State, "state should not change on invalid target")
}

func TestTransition_StageRetry_FromFailed(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageFailed))

	err := task.Transition(EventStageRetry)
	require.NoError(t, err)

	assert.Equal(t, StateQueued, task.State)
	assert.Equal(t, protocol.StageRefine, task.Stage, "stage should not change on retry")
	assert.Equal(t, 1, task.RetryCount)
}

func TestTransition_StageRetry_IncrementsRetryCount(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)

	// First retry
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageFailed))
	require.NoError(t, task.Transition(EventStageRetry))
	assert.Equal(t, 1, task.RetryCount)

	// Second retry
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageFailed))
	require.NoError(t, task.Transition(EventStageRetry))
	assert.Equal(t, 2, task.RetryCount)
}

func TestTransition_Gated_StageRetry(t *testing.T) {
	stages := []protocol.Stage{protocol.StageRefine, protocol.StageAnalyze}
	succs := map[protocol.Stage]protocol.Stage{protocol.StageRefine: protocol.StageAnalyze}
	tk := NewTask("run-1", "ticket-1", protocol.StageRefine, stages, succs)

	// QUEUED → RUNNING → GATED
	require.NoError(t, tk.Transition(EventStageStarted))
	require.NoError(t, tk.Transition(EventStageComplete))
	assert.Equal(t, StateGated, tk.State)

	// GATED → QUEUED via retry (same stage, retry count incremented)
	require.NoError(t, tk.Transition(EventStageRetry))
	assert.Equal(t, StateQueued, tk.State)
	assert.Equal(t, protocol.StageRefine, tk.Stage, "stage should not advance on retry")
	assert.Equal(t, 1, tk.RetryCount)
}

// TestTransition_MultiGate_FirstApprovalKeepsGated verifies that approving
// a gate when more gates remain in the sequence keeps the task in
// StateGated and advances GateIndex rather than transitioning to StateQueued.
func TestTransition_MultiGate_FirstApprovalKeepsGated(t *testing.T) {
	tk := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, tk.Transition(EventStageStarted))
	require.NoError(t, tk.Transition(EventStageComplete))
	assert.Equal(t, StateGated, tk.State)
	assert.Equal(t, 0, tk.GateIndex)

	// First gate of three approved — stay gated, bump index.
	require.NoError(t, tk.Transition(EventGateApproved, WithTotalGates(3)))
	assert.Equal(t, StateGated, tk.State, "task should stay gated until last gate")
	assert.Equal(t, 1, tk.GateIndex)
	assert.Equal(t, protocol.StageRefine, tk.Stage, "stage does not change between gates")

	// Second gate approved — still one more to go.
	require.NoError(t, tk.Transition(EventGateApproved, WithTotalGates(3)))
	assert.Equal(t, StateGated, tk.State)
	assert.Equal(t, 2, tk.GateIndex)

	// Final gate approved — advance stage and reset the index.
	require.NoError(t, tk.Transition(EventGateApproved, WithTotalGates(3)))
	assert.Equal(t, StateQueued, tk.State)
	assert.Equal(t, protocol.StageAnalyze, tk.Stage)
	assert.Equal(t, 0, tk.GateIndex, "GateIndex resets when a stage advances")
}

// TestTransition_MultiGate_RetryResetsIndex verifies that a stage retry
// (gate rejection with retries remaining) restarts the gate sequence from
// index 0, not wherever the rejection hit.
func TestTransition_MultiGate_RetryResetsIndex(t *testing.T) {
	tk := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, tk.Transition(EventStageStarted))
	require.NoError(t, tk.Transition(EventStageComplete))

	// Approve first gate of two; now gated on gate 1.
	require.NoError(t, tk.Transition(EventGateApproved, WithTotalGates(2)))
	assert.Equal(t, 1, tk.GateIndex)

	// Retry from gated — index should reset to 0 so the stage starts
	// clean and then must pass the whole gate sequence again.
	require.NoError(t, tk.Transition(EventStageRetry))
	assert.Equal(t, StateQueued, tk.State)
	assert.Equal(t, 0, tk.GateIndex)
	assert.Equal(t, 1, tk.RetryCount)
}

// TestTransition_MultiGate_FinalStageCompletes verifies that multi-gate
// approval on the final stage still reaches StateCompleted once the last
// gate approves, not StateQueued.
func TestTransition_MultiGate_FinalStageCompletes(t *testing.T) {
	// Walk to the last stage via normal single-gate approvals.
	tk := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	for range defaultStages[:len(defaultStages)-1] {
		require.NoError(t, tk.Transition(EventStageStarted))
		require.NoError(t, tk.Transition(EventStageComplete))
		require.NoError(t, tk.Transition(EventGateApproved))
	}
	assert.Equal(t, protocol.StageCompound, tk.Stage)
	require.NoError(t, tk.Transition(EventStageStarted))
	require.NoError(t, tk.Transition(EventStageComplete))

	// Two gates on the final stage.
	require.NoError(t, tk.Transition(EventGateApproved, WithTotalGates(2)))
	assert.Equal(t, StateGated, tk.State, "first of two gates on final stage, still gated")

	require.NoError(t, tk.Transition(EventGateApproved, WithTotalGates(2)))
	assert.Equal(t, StatePendingMerge, tk.State, "final gate on final stage moves task to pending_merge")
}

// TestTransition_MultiGate_RoutingResetsIndex verifies that a routing
// decision from a multi-gate stage resets GateIndex when landing at the
// target — the new stage's gates start at 0 regardless of how far the
// failed stage got in its own gate sequence.
func TestTransition_MultiGate_RoutingResetsIndex(t *testing.T) {
	tk := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, tk.Transition(EventStageStarted))
	require.NoError(t, tk.Transition(EventStageComplete))
	require.NoError(t, tk.Transition(EventGateApproved, WithTotalGates(2)))
	assert.Equal(t, 1, tk.GateIndex)

	// Route from gated (simulate a second-gate rejection handled inline).
	require.NoError(t, tk.Transition(EventRouteDecision))
	require.NoError(t, tk.Transition(EventRouteDecision, WithTargetStage(protocol.StageAnalyze)))
	assert.Equal(t, StateQueued, tk.State)
	assert.Equal(t, protocol.StageAnalyze, tk.Stage)
	assert.Equal(t, 0, tk.GateIndex, "routing to a new stage resets the gate index")
}

func TestTransition_InvalidFromCompleted(t *testing.T) {
	task := NewTask("run-1", "ticket-42", protocol.StageCompound, []protocol.Stage{protocol.StageCompound}, nil)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageComplete))
	require.NoError(t, task.Transition(EventGateApproved))
	assert.Equal(t, StatePendingMerge, task.State)
	require.NoError(t, task.Transition(EventCleanupComplete))
	assert.Equal(t, StateCompleted, task.State)

	err := task.Transition(EventStageStarted)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid transition")
}

func TestTransition_InvalidEvent(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)

	err := task.Transition(EventStageComplete)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid transition")
	assert.Equal(t, StateQueued, task.State, "state should not change on invalid transition")
}

func TestTransition_HistoryRecordsAll(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageComplete))
	require.NoError(t, task.Transition(EventGateApproved))

	assert.Len(t, task.History, 3)
	assert.Equal(t, EventStageStarted, task.History[0].Event)
	assert.Equal(t, EventStageComplete, task.History[1].Event)
	assert.Equal(t, EventGateApproved, task.History[2].Event)
}

func TestTransition_HappyPath_FullPipeline(t *testing.T) {
	task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)

	for i, stage := range defaultStages {
		assert.Equal(t, stage, task.Stage, "stage %d", i)
		require.NoError(t, task.Transition(EventStageStarted))
		require.NoError(t, task.Transition(EventStageComplete))
		require.NoError(t, task.Transition(EventGateApproved))
	}

	assert.Equal(t, StatePendingMerge, task.State)
	require.NoError(t, task.Transition(EventCleanupComplete))
	assert.Equal(t, StateCompleted, task.State)
	assert.Len(t, task.History, 16) // 3 transitions x 5 stages + 1 cleanup completion
}

func TestTransition_Cancel(t *testing.T) {
	tests := []struct {
		name      string
		initState func(*Task)
		fromState State
	}{
		{
			name:      "cancel from queued",
			initState: func(tk *Task) {},
			fromState: StateQueued,
		},
		{
			name: "cancel from running",
			initState: func(tk *Task) {
				require.NoError(t, tk.Transition(EventStageStarted))
			},
			fromState: StateRunning,
		},
		{
			name: "cancel from gated",
			initState: func(tk *Task) {
				require.NoError(t, tk.Transition(EventStageStarted))
				require.NoError(t, tk.Transition(EventStageComplete))
			},
			fromState: StateGated,
		},
		{
			name: "cancel from routing",
			initState: func(tk *Task) {
				require.NoError(t, tk.Transition(EventStageStarted))
				require.NoError(t, tk.Transition(EventStageFailed))
				require.NoError(t, tk.Transition(EventRouteDecision))
			},
			fromState: StateRouting,
		},
		{
			// Shutdown while a task sits in pending_merge must cancel
			// the task cleanly — otherwise the broker's ctx.Done()
			// branch would skip it, emit() would drop the late
			// EventRunComplete via the doneCh guard, and the task
			// would be unreachable. See state.go for the full
			// rationale.
			name: "cancel from pending_merge",
			initState: func(tk *Task) {
				for range defaultStages {
					require.NoError(t, tk.Transition(EventStageStarted))
					require.NoError(t, tk.Transition(EventStageComplete))
					require.NoError(t, tk.Transition(EventGateApproved))
				}
			},
			fromState: StatePendingMerge,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := NewTask("run-1", "ticket-42", defaultStages[0], defaultStages, nil)
			tt.initState(task)

			err := task.Transition(EventCancel)
			require.NoError(t, err)
			assert.Equal(t, StateCancelled, task.State)

			// Verify terminal state: no further transitions allowed
			err = task.Transition(EventStageStarted)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "invalid transition")
		})
	}
}
