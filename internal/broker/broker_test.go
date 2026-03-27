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

var defaultStages = []protocol.Stage{
	protocol.StageRefine,
	protocol.StageAnalyze,
	protocol.StageImplement,
	protocol.StageReview,
	protocol.StageCompound,
}

func TestNewBroker(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages)

	assert.NotNil(t, b)
	assert.Empty(t, b.Tasks())
}

func TestSubmit(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages)

	taskID, err := b.Submit("ticket-42")
	require.NoError(t, err)

	assert.NotEmpty(t, taskID)
	tasks := b.Tasks()
	assert.Len(t, tasks, 1)
	assert.Equal(t, "ticket-42", tasks[0].TicketID)
	assert.Equal(t, task.StateQueued, tasks[0].State)
	assert.Equal(t, protocol.StageRefine, tasks[0].Stage)
}

func TestSubmit_MultipleTasks(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages)

	id1, err := b.Submit("ticket-1")
	require.NoError(t, err)
	id2, err := b.Submit("ticket-2")
	require.NoError(t, err)

	assert.NotEqual(t, id1, id2)
	assert.Len(t, b.Tasks(), 2)
}

func TestRun_HappyPath_AllStages(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit("ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- b.Run(ctx)
	}()

	require.Eventually(t, func() bool {
		tasks := b.Tasks()
		if len(tasks) == 0 {
			return false
		}
		return tasks[0].State == task.StateCompleted
	}, 10*time.Second, 100*time.Millisecond)

	cancel()
	err = <-done
	assert.NoError(t, err)
}

func TestRun_FailedStage(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "false", nil
		})

	_, err := b.Submit("ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- b.Run(ctx)
	}()

	require.Eventually(t, func() bool {
		tasks := b.Tasks()
		if len(tasks) == 0 {
			return false
		}
		return tasks[0].State == task.StateFailed
	}, 10*time.Second, 100*time.Millisecond)

	cancel()
	<-done
}

func TestRun_MultipleTasks(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit("ticket-1")
	require.NoError(t, err)
	_, err = b.Submit("ticket-2")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- b.Run(ctx)
	}()

	require.Eventually(t, func() bool {
		tasks := b.Tasks()
		if len(tasks) != 2 {
			return false
		}
		for _, tk := range tasks {
			if tk.State != task.StateCompleted {
				return false
			}
		}
		return true
	}, 10*time.Second, 100*time.Millisecond)

	cancel()
	<-done
}

func TestRun_ContextCancellation(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "sleep", []string{"60"}
		})

	_, err := b.Submit("ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)

	assert.Empty(t, procMgr.Running())
}
