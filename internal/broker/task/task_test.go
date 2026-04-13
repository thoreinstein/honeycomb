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

	assert.Equal(t, StateCompleted, task.State)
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

func TestTransition_InvalidFromCompleted(t *testing.T) {
	task := NewTask("run-1", "ticket-42", protocol.StageCompound, []protocol.Stage{protocol.StageCompound}, nil)
	require.NoError(t, task.Transition(EventStageStarted))
	require.NoError(t, task.Transition(EventStageComplete))
	require.NoError(t, task.Transition(EventGateApproved))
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

	assert.Equal(t, StateCompleted, task.State)
	assert.Len(t, task.History, 15) // 3 transitions x 5 stages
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
