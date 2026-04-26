package broker

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// observationStages is the test pipeline used in this file's integration
// tests: an agent entry (refine), an observation middle (watch, pr_merged),
// and an agent terminal (compound). The shape exercises the dispatch path
// (refine launches a process), the substrate-event advancement path
// (watch waits for pr_merged), and the successor advancement (compound
// runs after watch completes).
var observationStages = []protocol.Stage{
	protocol.StageRefine,
	protocol.Stage("watch"),
	protocol.StageCompound,
}

func observationSuccessors() map[protocol.Stage]protocol.Stage {
	return map[protocol.Stage]protocol.Stage{
		protocol.StageRefine:    protocol.Stage("watch"),
		protocol.Stage("watch"): protocol.StageCompound,
	}
}

// TestDispatchStage_ObservationLaunchesNoProcess pins the central runtime
// invariant of kind=observation: when dispatchStage encounters a stage
// classified as observation, it must transition the task to StateRunning
// and emit StageStarted, but it must NOT call stageCmd, mint a worktree,
// post an assignment, or start a process. This is the gap the previous
// review caught — the parser/validator changes were correct but the
// runtime was still defaulting to @hc-agent.
func TestDispatchStage_ObservationLaunchesNoProcess(t *testing.T) {
	procMgr := process.NewManager()
	var stageCmdCalls atomic.Int32
	b := NewBroker(procMgr, observationStages).
		WithSuccessors(observationSuccessors()).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			stageCmdCalls.Add(1)
			return "true", nil
		}).
		WithStageKind(func(stage protocol.Stage) protocol.StageKind {
			if stage == protocol.Stage("watch") {
				return protocol.StageKindObservation
			}
			return protocol.StageKindAgent
		}).
		WithStageObservationEvent(func(stage protocol.Stage) BrokerEventType {
			if stage == protocol.Stage("watch") {
				return EventPRMerged
			}
			return ""
		})

	// Manually inject a task at the watch stage in QUEUED state. This
	// bypasses the entry-stage Submit path so the test exercises
	// dispatchStage directly with no upstream agent process to clean up
	// after.
	tk := task.NewTask("run-obs-1", "ticket-1", protocol.Stage("watch"),
		observationStages, observationSuccessors())
	b.mu.Lock()
	b.tasks[tk.ID] = tk
	b.mu.Unlock()

	b.mu.Lock()
	b.dispatchStage(t.Context(), tk)
	b.mu.Unlock()

	assert.Equal(t, task.StateRunning, tk.State,
		"observation stage must transition QUEUED → RUNNING on dispatch")
	assert.Equal(t, int32(0), stageCmdCalls.Load(),
		"observation stages must not consult stageCmd — that path is for agent dispatch")
	assert.Empty(t, procMgr.Running(),
		"observation stages must not start a process")
	// stageStartedAt must be set so a later recordStageExit produces a
	// usable history row.
	b.mu.RLock()
	startedAt := b.stageStartedAt[tk.ID]
	b.mu.RUnlock()
	assert.False(t, startedAt.IsZero(),
		"stageStartedAt must be populated so the history row gets a non-zero StartedAt")
}

// TestRun_ObservationStage_AdvancesOnMatchingEvent drives the full event
// loop end-to-end: the agent entry stage exits cleanly, the observation
// stage waits, the broker receives the configured BrokerEvent, and the
// task advances through the terminal agent stage to completion.
//
// This is the test the previous review pointed to as missing: it covers
// the actual dispatch path, not just the parser. Without the broker-side
// dispatchStage / handleInternalEvent changes, the observation stage
// would have launched @hc-agent (failing the "no process" invariant)
// or stalled forever in StateRunning (failing the advancement
// invariant).
func TestRun_ObservationStage_AdvancesOnMatchingEvent(t *testing.T) {
	procMgr := process.NewManager()
	obs := NewObserver(64)
	b := NewBroker(procMgr, observationStages).
		WithSuccessors(observationSuccessors()).
		WithAutoCleanup().
		WithObserver(obs).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			// Both agent stages exit cleanly so the only thing that can
			// stall the run is the observation stage waiting for its
			// configured event.
			return "true", nil
		}).
		WithStageKind(func(stage protocol.Stage) protocol.StageKind {
			if stage == protocol.Stage("watch") {
				return protocol.StageKindObservation
			}
			return protocol.StageKindAgent
		}).
		WithStageObservationEvent(func(stage protocol.Stage) BrokerEventType {
			if stage == protocol.Stage("watch") {
				return EventPRMerged
			}
			return ""
		})

	taskID, err := b.Submit(context.Background(), "ticket-obs")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- b.Run(ctx) }()

	// Wait for the watch stage to reach StateRunning. The broker emits
	// StageStarted from dispatchStage's observation branch, so an
	// EventStageStarted event with Stage == "watch" is the canonical
	// signal that the observation branch fired (rather than the agent
	// path that would have dispatched a process).
	waitForObservationRunning(t, obs, "watch")

	// Assert no agent process is currently running for the watch stage —
	// the observation branch must have skipped procMgr.Start.
	assert.Empty(t, procMgr.Running(),
		"observation stage must not have an agent process in flight")

	// Now fire the configured event. The broker should advance the task
	// through gate auto-approval and dispatch the terminal agent stage.
	b.Emit(BrokerEvent{
		Type:   EventPRMerged,
		TaskID: taskID,
	})

	// Run should drain to completion: terminal stage runs, gate
	// auto-approves to StatePendingMerge, autoCleanup fires
	// EventRunComplete, task is pruned, Run returns.
	select {
	case err := <-runDone:
		assert.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatalf("Broker.Run did not complete after observation stage advancement; tasks=%v", b.Tasks())
	}
	assert.Empty(t, b.Tasks(), "task must be pruned after pipeline completes")
}

// TestRun_ObservationStage_IgnoresNonMatchingEvent asserts that an
// observation stage waiting on `pr_merged` does NOT advance when an
// unrelated event (e.g. pr_commented) fires for the same task. Without
// the event-type guard in handleInternalEvent, any PR lifecycle event
// would advance any observation stage — which would mean a stage waiting
// on pr_merged could advance on a stray comment.
func TestRun_ObservationStage_IgnoresNonMatchingEvent(t *testing.T) {
	procMgr := process.NewManager()
	obs := NewObserver(64)
	b := NewBroker(procMgr, observationStages).
		WithSuccessors(observationSuccessors()).
		WithObserver(obs).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithStageKind(func(stage protocol.Stage) protocol.StageKind {
			if stage == protocol.Stage("watch") {
				return protocol.StageKindObservation
			}
			return protocol.StageKindAgent
		}).
		WithStageObservationEvent(func(stage protocol.Stage) BrokerEventType {
			if stage == protocol.Stage("watch") {
				return EventPRMerged
			}
			return ""
		})

	taskID, err := b.Submit(context.Background(), "ticket-mismatch")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- b.Run(ctx) }()

	waitForObservationRunning(t, obs, "watch")

	// Fire a non-matching event. The handler must early-return.
	b.Emit(BrokerEvent{
		Type:   EventPRCommented,
		TaskID: taskID,
	})

	// Give the broker a window to process the (non-)transition.
	time.Sleep(100 * time.Millisecond)

	tasks := b.Tasks()
	require.Len(t, tasks, 1, "task must still be active after a non-matching event")
	assert.Equal(t, task.StateRunning, tasks[0].State,
		"task must remain in StateRunning when the wrong event fires")
	assert.Equal(t, protocol.Stage("watch"), tasks[0].Stage,
		"task must not advance to the next stage on a non-matching event")

	// Cancel the run so we don't block the test on the unsatisfied
	// observation stage.
	cancel()
	<-runDone
}

// TestRun_ObservationStage_TerminalStageReachesPendingMerge covers the
// subtle case where the observation stage IS the terminal stage. The
// matching event must not just emit EventStageCompleted — it must drive
// gate auto-approval, hit Task.Transition's final-stage special case,
// and land the task in StatePendingMerge so the existing
// EventRunComplete path can close it out.
func TestRun_ObservationStage_TerminalStageReachesPendingMerge(t *testing.T) {
	stages := []protocol.Stage{protocol.StageRefine, protocol.Stage("watch")}
	successors := map[protocol.Stage]protocol.Stage{
		protocol.StageRefine: protocol.Stage("watch"),
	}

	procMgr := process.NewManager()
	obs := NewObserver(64)
	b := NewBroker(procMgr, stages).
		WithSuccessors(successors).
		WithObserver(obs).
		// WithRunStore(non-Noop) AND WithPRPoller(non-nil) together keep
		// the broker's autoCleanup flag at its zero value: the Run()
		// startup auto-flip triggers when storeIsNoop OR prPoller==nil
		// (either condition), so both have to be defeated. Without
		// both, the broker applies "auto-complete on final-stage
		// approval" and emits EventRunComplete in a goroutine the
		// instant the gate approves with State=PendingMerge — which
		// collapses PendingMerge → Completed in the same event-loop
		// tick and makes the durable PendingMerge state this test
		// asserts on unobservable.
		WithRunStore(&mockRunStore{}).
		WithPRPoller(&stubPRPoller{}).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithStageKind(func(stage protocol.Stage) protocol.StageKind {
			if stage == protocol.Stage("watch") {
				return protocol.StageKindObservation
			}
			return protocol.StageKindAgent
		}).
		WithStageObservationEvent(func(stage protocol.Stage) BrokerEventType {
			if stage == protocol.Stage("watch") {
				return EventPRMerged
			}
			return ""
		})

	taskID, err := b.Submit(context.Background(), "ticket-terminal-obs")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- b.Run(ctx) }()

	waitForObservationRunning(t, obs, "watch")

	b.Emit(BrokerEvent{
		Type:   EventPRMerged,
		TaskID: taskID,
	})

	// Wait for the task to land in StatePendingMerge (terminal-observation
	// final-stage special case in Task.Transition).
	require.Eventually(t, func() bool {
		tasks := b.Tasks()
		return len(tasks) == 1 && tasks[0].State == task.StatePendingMerge
	}, 2*time.Second, 10*time.Millisecond,
		"task must reach StatePendingMerge after the observation stage's event fires on the terminal stage")

	// Now signal cleanup completion the way the MergeCleanupAgent would.
	b.Emit(BrokerEvent{
		Type:   EventRunComplete,
		TaskID: taskID,
	})

	select {
	case err := <-runDone:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Broker.Run did not exit after EventRunComplete on terminal observation stage")
	}
	assert.Empty(t, b.Tasks())
}

// waitForObservationRunning blocks until the broker emits a StageStarted
// event for the named stage with State == StateRunning, or fails the
// test on a 3-second timeout. Used by the integration tests to
// synchronize on the observation branch firing without sleep-polling.
func waitForObservationRunning(t *testing.T, obs *Observer, stage protocol.Stage) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case e := <-obs.Events():
			if e.Type == EventStageStarted && e.Stage == stage && e.State == task.StateRunning {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for observation stage %q to reach StateRunning", stage)
		}
	}
}

// TestObservationCompletes is a tiny pin on the helper that decides
// which broker events flow into the internal loop. Adding a new
// observation-eligible event must update both this test and
// protocol.validObservationEvents — they are intentionally redundant
// so a missing entry in either side fails fast in CI.
func TestObservationCompletes(t *testing.T) {
	complete := []BrokerEventType{
		EventPROpened, EventPRMerged, EventPRClosed, EventPRReopened,
		EventPRCommented, EventPRReviewed, EventPRStatusCheck,
		EventRunComplete,
	}
	for _, e := range complete {
		assert.True(t, observationCompletes(e), "%q should be observation-eligible", e)
	}

	notComplete := []BrokerEventType{
		EventStageStarted, EventStageCompleted, EventStageFailed,
		EventGateStarted, EventGateApproved, EventGateRejected,
		EventTaskCompleted, EventTaskFailed, EventTaskCancelled,
		EventRouting, EventRouteDecided,
		EventPRCreationFailed, // creation-failed is a notification, not a lifecycle advance
		EventTriageVerdict, EventDispatchSucceeded, EventDispatchFailed,
		EventTriagerFallback,
		BrokerEventType("pr_open"), // common typo — must NOT flow into internal loop
	}
	for _, e := range notComplete {
		assert.False(t, observationCompletes(e), "%q must not be observation-eligible", e)
	}
}
