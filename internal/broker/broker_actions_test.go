package broker

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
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

	err = b.ApproveGate(ctx, taskID)
	require.NoError(t, err)

	b.mu.RLock()
	state := b.tasks[taskID].State
	// Gate result ID should survive approval (cleaned up at terminal prune).
	_, gateIDExists := b.gateResultIDs[taskID]
	b.mu.RUnlock()
	assert.Equal(t, task.StateQueued, state)
	assert.True(t, gateIDExists, "gate result ID should survive approval")

	// Drain events and verify GateMessageID on the approve event.
	for {
		select {
		case ev := <-obs.Events():
			if ev.Type == EventGateApproved {
				assert.Equal(t, "<gate-approve@honeycomb.local>", ev.GateMessageID,
					"approve event should carry gate message ID")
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

	err = b.ApproveGate(ctx, taskID)
	require.Error(t, err, "should error when task is not in gated state")
}

func TestApproveGate_NotFound(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{"refine"})

	ctx := context.Background()
	err := b.ApproveGate(ctx, "nonexistent-task")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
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
