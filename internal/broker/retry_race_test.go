package broker

import (
	"context"
	"fmt"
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

// TestRetryStage_RaceCondition attempts to hit the TOCTOU race in RetryStage
// where a task is found during RLock but pruned before Lock is acquired.
// We simulate this by running many goroutines that either RetryStage or
// prune the task.
func TestRetryStage_RaceCondition(t *testing.T) {
	const (
		iterations = 100
		taskID     = "race-task"
	)

	repoRoot := t.TempDir()
	mgr := worktree.NewManager(repoRoot, worktree.WithRunner(
		func(_ context.Context, _ string, _ ...string) ([]byte, error) {
			return nil, nil
		},
	))
	branch := fmt.Sprintf("honeycomb/%s", taskID)
	require.NoError(t, os.MkdirAll(mgr.Path(branch), 0o755))

	store := newMemStore(RunRecord{
		RunID:    taskID,
		TicketID: "ticket-1",
		State:    task.StateFailed,
		Stage:    protocol.StageImplement,
	})

	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageImplement}).
		WithRunStore(store).
		WithWorktreeManager(mgr).
		WithWorktreeStages(map[protocol.Stage]bool{protocol.StageImplement: true})

	ctx := context.Background()

	var wg sync.WaitGroup
	for i := 0; i < iterations; i++ {
		wg.Add(2)

		// Goroutine 1: Attempt to retry the stage.
		go func() {
			defer wg.Done()
			_ = b.RetryStage(ctx, taskID, protocol.StageImplement)
		}()

		// Goroutine 2: Attempt to prune the task (if it's in a terminal state).
		go func() {
			defer wg.Done()
			b.mu.Lock()
			// Only prune if it's there and in a terminal state.
			if tsk, ok := b.tasks[taskID]; ok && (tsk.State == task.StateFailed || tsk.State == task.StateCompleted) {
				b.pruneTask(ctx, taskID)
			}
			b.mu.Unlock()
		}()
	}

	wg.Wait()

	// Final check: the task should either be in memory (Queued or Running) or
	// it should be in the store (Failed). Since we called RetryStage, it
	// should eventually land in a non-terminal state if it's in memory.
	b.mu.RLock()
	tsk, ok := b.tasks[taskID]
	b.mu.RUnlock()

	if ok {
		assert.Contains(t, []task.State{task.StateQueued, task.StateRunning}, tsk.State)
	} else {
		// If it's not in memory, it must be in the store.
		rec, err := store.Get(ctx, taskID)
		require.NoError(t, err)
		assert.Equal(t, task.StateFailed, rec.State)
	}
}
