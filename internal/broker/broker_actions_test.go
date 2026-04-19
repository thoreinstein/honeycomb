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
