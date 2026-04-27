package broker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/protocol"
)

func TestBroker_EmitToMultipleObservers(t *testing.T) {
	procMgr := process.NewManager()
	o1 := NewObserver(64)
	o2 := NewObserver(64)
	b := NewBroker(procMgr, defaultStages).
		WithObserver(o1).
		WithObserver(o2)

	e := BrokerEvent{
		Type:   EventStageStarted,
		TaskID: "task-1",
		// RunID mirrors TaskID so the deep-equality assertion below
		// reflects the post-emit() shape (the guard fills RunID when
		// callers leave it empty; cf. TestBroker_EmitPopulatesRunID).
		RunID:     "task-1",
		TicketID:  "ticket-42",
		State:     task.StateRunning,
		Stage:     protocol.StageRefine,
		Timestamp: time.Now(),
	}
	b.emit(e)

	select {
	case got := <-o1.Events():
		assert.Equal(t, e, got)
	case <-time.After(time.Second):
		t.Fatal("timeout on o1")
	}

	select {
	case got := <-o2.Events():
		assert.Equal(t, e, got)
	case <-time.After(time.Second):
		t.Fatal("timeout on o2")
	}
}

func TestBroker_EmitNoObservers(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages)

	// Should not panic.
	b.emit(BrokerEvent{Type: EventStageStarted})
}

func TestBroker_EmitDropsWhenFull(t *testing.T) {
	procMgr := process.NewManager()
	o := NewObserver(1)
	b := NewBroker(procMgr, defaultStages).WithObserver(o)

	// Fill the buffer.
	b.emit(BrokerEvent{Type: EventStageStarted, TaskID: "task-1"})
	// Second emit should not block.
	b.emit(BrokerEvent{Type: EventStageFailed, TaskID: "task-1"})

	// Only the first event should be in the channel.
	select {
	case got := <-o.Events():
		assert.Equal(t, EventStageStarted, got.Type)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for observer event")
	}
}

func TestBroker_EmitPopulatesRunID(t *testing.T) {
	// Defensive guard: BrokerEvent.RunID is documented as a mirror of
	// TaskID. Most emission sites set both fields explicitly, but the
	// emit() guard is the safety net that catches any caller (current
	// or future) that forgets RunID. Observers like the TUI's Run
	// Details view filter on RunID, so a missing value silently drops
	// the event from run-scoped logs.
	t.Run("mirrors TaskID into empty RunID", func(t *testing.T) {
		procMgr := process.NewManager()
		o := NewObserver(64)
		b := NewBroker(procMgr, defaultStages).WithObserver(o)

		b.emit(BrokerEvent{
			Type:      EventStageStarted,
			TaskID:    "run-abc123",
			TicketID:  "ticket-1",
			Timestamp: time.Now(),
		})

		select {
		case got := <-o.Events():
			assert.Equal(t, "run-abc123", got.TaskID)
			assert.Equal(t, "run-abc123", got.RunID, "emit must mirror TaskID into empty RunID")
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for observer event")
		}
	})

	t.Run("preserves explicitly set RunID", func(t *testing.T) {
		procMgr := process.NewManager()
		o := NewObserver(64)
		b := NewBroker(procMgr, defaultStages).WithObserver(o)

		b.emit(BrokerEvent{
			Type:      EventStageStarted,
			TaskID:    "run-abc123",
			RunID:     "run-xyz789",
			TicketID:  "ticket-1",
			Timestamp: time.Now(),
		})

		select {
		case got := <-o.Events():
			assert.Equal(t, "run-abc123", got.TaskID)
			assert.Equal(t, "run-xyz789", got.RunID, "emit must not overwrite a non-empty RunID")
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for observer event")
		}
	})

	t.Run("leaves RunID empty when TaskID is empty", func(t *testing.T) {
		procMgr := process.NewManager()
		o := NewObserver(64)
		b := NewBroker(procMgr, defaultStages).WithObserver(o)

		// Heartbeat-style events (e.g. EventPRPollerTick) don't have a
		// task context. Guard must not invent one.
		b.emit(BrokerEvent{
			Type:      EventPRPollerTick,
			Timestamp: time.Now(),
		})

		select {
		case got := <-o.Events():
			assert.Empty(t, got.TaskID)
			assert.Empty(t, got.RunID, "emit must not synthesise a RunID when TaskID is empty")
		case <-time.After(time.Second):
			t.Fatal("timeout waiting for observer event")
		}
	})
}

func TestNewObserver_CoercesMinBuffer(t *testing.T) {
	for _, bufSize := range []int{-1, 0} {
		o := NewObserver(bufSize)
		require.NotNil(t, o)
		// Channel should have capacity >= 1 (coerced from invalid input).
		assert.Equal(t, 1, cap(o.ch), "bufSize=%d should be coerced to 1", bufSize)
	}
}

func TestBroker_ObserverReceivesEventsOnHappyPath(t *testing.T) {
	procMgr := process.NewManager()
	o := NewObserver(64)
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithObserver(o)

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	require.NoError(t, err)

	// Drain all events from the observer.
	var events []BrokerEvent
	for {
		select {
		case e := <-o.Events():
			events = append(events, e)
		default:
			goto done
		}
	}
done:

	// Should have at least one StageStarted and one StageCompleted per stage.
	var started, completed int
	for _, e := range events {
		switch e.Type {
		case EventStageStarted:
			started++
		case EventStageCompleted:
			completed++
		}
	}
	assert.Equal(t, len(defaultStages), started, "expected one StageStarted per stage")
	assert.Equal(t, len(defaultStages), completed, "expected one StageCompleted per stage")
}

func TestBroker_GateMessageIDPropagates(t *testing.T) {
	procMgr := process.NewManager()
	o := NewObserver(64)
	b := NewBroker(procMgr, defaultStages).WithObserver(o)

	const taskID = "task-gate-1"
	const wantGateID = "<gate-123@honeycomb.local>"
	b.gateResultIDs[taskID] = wantGateID

	b.emit(BrokerEvent{
		Type:          EventGateApproved,
		TaskID:        taskID,
		TicketID:      "ticket-99",
		State:         task.StateCompleted,
		Stage:         protocol.StageReview,
		GateResult:    "approved",
		GateMessageID: b.gateResultIDs[taskID],
		Timestamp:     time.Now(),
	})

	select {
	case got := <-o.Events():
		assert.Equal(t, EventGateApproved, got.Type)
		assert.Equal(t, wantGateID, got.GateMessageID, "GateMessageID should propagate through observer")
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for observer event")
	}
}

func TestBroker_MessageIDPropagates(t *testing.T) {
	procMgr := process.NewManager()
	o := NewObserver(64)
	b := NewBroker(procMgr, defaultStages).WithObserver(o)

	// Seed a stageResultID for the task.
	const taskID = "task-msg-1"
	const wantMsgID = "<test-123@honeycomb.local>"
	b.stageResultIDs[taskID] = wantMsgID

	b.emit(BrokerEvent{
		Type:      EventStageCompleted,
		TaskID:    taskID,
		TicketID:  "ticket-99",
		State:     task.StateCompleted,
		Stage:     protocol.StageRefine,
		MessageID: b.stageResultIDs[taskID],
		Timestamp: time.Now(),
	})

	select {
	case got := <-o.Events():
		assert.Equal(t, EventStageCompleted, got.Type)
		assert.Equal(t, wantMsgID, got.MessageID, "MessageID should propagate through observer")
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for observer event")
	}
}
