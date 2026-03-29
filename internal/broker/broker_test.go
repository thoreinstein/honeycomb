package broker

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/broker/task"
	hclog "github.com/theappiary/honeycomb/internal/log"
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

	taskID, err := b.Submit(context.Background(), "ticket-42")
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

	id1, err := b.Submit(context.Background(), "ticket-1")
	require.NoError(t, err)
	id2, err := b.Submit(context.Background(), "ticket-2")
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

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Run returns on its own when all tasks complete.
	err = b.Run(ctx)
	assert.NoError(t, err)
	assert.Empty(t, b.Tasks())
}

func TestRun_FailedStage(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "false", nil
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Run returns with error when task fails.
	err = b.Run(ctx)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed")
}

func TestRun_MultipleTasks(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-1")
	require.NoError(t, err)
	_, err = b.Submit(context.Background(), "ticket-2")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)
	assert.Empty(t, b.Tasks())
}

func TestRun_ContextCancellation(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "sleep", []string{"60"}
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)

	assert.Empty(t, procMgr.Running())
}

func TestRun_NoTasks_ReturnsImmediately(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	// No tasks submitted — Run should return immediately.
	err := b.Run(ctx)
	assert.NoError(t, err)
}

func TestRun_LogsTaskSubmission(t *testing.T) {
	var buf bytes.Buffer
	logger := hclog.New(&buf, hclog.Options{})
	ctx := hclog.NewContext(context.Background(), logger)

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit(ctx, "ticket-42")
	require.NoError(t, err)

	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	err = b.Run(runCtx)
	assert.NoError(t, err)

	output := buf.String()
	assert.Contains(t, output, "task submitted")
	assert.Contains(t, output, "ticket-42")
}
