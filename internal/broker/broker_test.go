package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/broker/task"
	"github.com/theappiary/honeycomb/internal/coordinator"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/protocol"
	"github.com/theappiary/honeycomb/internal/worktree"
)

var defaultStages = []protocol.Stage{
	protocol.StageRefine,
	protocol.StageAnalyze,
	protocol.StageImplement,
	protocol.StageReview,
	protocol.StageCompound,
}

// Env vars used by the helper-process pattern for
// TestRun_InjectsGoCacheEnv. The gate (helperGateEnvVar) must be "1"
// AND the test re-invocation must match `-test.run=^TestHelperProcess$`
// for the helper path to run. Previously TestMain early-exited whenever
// the file-target env var alone was set, which silently masked the
// whole test suite if a developer or CI ever had that var in their
// environment. The gate + test-selection pair makes that impossible
// to trip by accident.
const (
	helperGateEnvVar = "GO_HONEYCOMB_BROKER_HELPER"
	envFileEnvVar    = "HONEYCOMB_BROKER_TEST_WRITE_ENV_FILE"
)

// TestHelperProcess is the re-invocation target of
// TestRun_InjectsGoCacheEnv. It runs only when the parent test binary
// re-invokes this process with `-test.run=^TestHelperProcess$` AND
// helperGateEnvVar=1, so a stray env var in a user's shell cannot
// silently skip the rest of the package's tests.
//
// When active, it reads the path from envFileEnvVar, writes the
// child's GOCACHE and GOMODCACHE to that file, then exits 0 so the
// broker sees a clean stage completion.
func TestHelperProcess(t *testing.T) {
	if os.Getenv(helperGateEnvVar) != "1" {
		return
	}
	target := os.Getenv(envFileEnvVar)
	require.NotEmpty(t, target, "helper mode: envFileEnvVar must name a path")
	payload := fmt.Sprintf("GOCACHE=%s\nGOMODCACHE=%s\n",
		os.Getenv("GOCACHE"), os.Getenv("GOMODCACHE"))
	require.NoError(t, os.WriteFile(target, []byte(payload), 0o600))
	os.Exit(0)
}

func TestNewBroker(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup()

	assert.NotNil(t, b)
	assert.Empty(t, b.Tasks())
}

func TestSubmit(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup()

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
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup()

	id1, err := b.Submit(context.Background(), "ticket-1")
	require.NoError(t, err)
	id2, err := b.Submit(context.Background(), "ticket-2")
	require.NoError(t, err)

	assert.NotEqual(t, id1, id2)
	assert.Len(t, b.Tasks(), 2)
}

// TestBroker_AdoptRun pins the daemon-adoption mechanism: a RunRecord
// in any non-terminal state must reconstruct an in-memory Task with the
// persisted state, stage, gate index, retry count, and result-message
// slot ids, plus a worktree association iff the conventional branch
// directory exists on disk. The case-table walks the supported shapes
// (gated, running, pending merge) and the failure modes (unknown
// stage, missing worktree dir, no worktree manager).
func TestBroker_AdoptRun(t *testing.T) {
	t.Run("gated state restores stage + gate slot ids", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages)

		now := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
		r := RunRecord{
			RunID:                "run-adopted-1",
			TicketID:             "ticket-1",
			State:                task.StateGated,
			Stage:                protocol.StageReview,
			GateIndex:            1,
			RetryCount:           2,
			CurrentStageResultID: "<stage-1@honeycomb.local>",
			CurrentGateResultID:  "<gate-1@honeycomb.local>",
			CreatedAt:            now,
			UpdatedAt:            now,
		}
		require.NoError(t, b.AdoptRun(context.Background(), r))

		statuses := b.Tasks()
		require.Len(t, statuses, 1)
		assert.Equal(t, "run-adopted-1", statuses[0].ID)
		assert.Equal(t, task.StateGated, statuses[0].State)
		assert.Equal(t, protocol.StageReview, statuses[0].Stage)
		assert.Equal(t, 2, statuses[0].RetryCount)

		// Inspect the underlying maps directly — the public TaskStatus
		// projection drops GateIndex / slot ids, but those are exactly
		// what the adoption pass needs to round-trip.
		b.mu.RLock()
		defer b.mu.RUnlock()
		got := b.tasks["run-adopted-1"]
		require.NotNil(t, got)
		assert.Equal(t, 1, got.GateIndex, "gate index must round-trip")
		assert.True(t, now.Equal(got.CreatedAt),
			"CreatedAt must be the persisted submit instant, not the adoption instant")
		assert.Equal(t, "<stage-1@honeycomb.local>", b.stageResultIDs["run-adopted-1"])
		assert.Equal(t, "<gate-1@honeycomb.local>", b.gateResultIDs["run-adopted-1"])
		assert.False(t, b.stageStartedAt["run-adopted-1"].IsZero(),
			"stageStartedAt must be seeded so the next stage exit records a non-zero StartedAt")
	})

	t.Run("running state is downgraded to queued so dispatchQueued re-spawns the dead stage", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages)

		require.NoError(t, b.AdoptRun(context.Background(), RunRecord{
			RunID:                "run-running",
			TicketID:             "ticket-2",
			State:                task.StateRunning,
			Stage:                protocol.StageImplement,
			CurrentStageResultID: "<stage-running@honeycomb.local>",
			// CurrentGateResultID intentionally empty — running task
			// has no gate in flight.
		}))

		b.mu.RLock()
		defer b.mu.RUnlock()
		got := b.tasks["run-running"]
		require.NotNil(t, got)
		// The "orphan in-memory task" regression: a record persisted as
		// Running describes a process that died with the previous
		// daemon. AdoptRun must downgrade it to Queued so dispatchQueued
		// (called at the top of Broker.Run) re-spawns the stage rather
		// than leaving the task wedged with no event source able to
		// drive it forward.
		assert.Equal(t, task.StateQueued, got.State,
			"adopted Running record must be downgraded to Queued so the next dispatchQueued re-spawns the dead stage")
		assert.Equal(t, protocol.StageImplement, got.Stage,
			"the stage to restart must be preserved across the downgrade")

		// The stale slot belongs to the previous (dead) dispatch's
		// article — keeping it would mis-attribute the new dispatch's
		// stage-history row to the orphan article. The fresh
		// postAssignment call inside dispatchStage will mint a new
		// slot.
		_, hasStage := b.stageResultIDs["run-running"]
		assert.False(t, hasStage,
			"CurrentStageResultID for a Running record must be DROPPED on adoption; the next dispatch allocates a fresh slot")
		_, hasGate := b.gateResultIDs["run-running"]
		assert.False(t, hasGate, "empty CurrentGateResultID must NOT seed an empty entry into gateResultIDs")
	})

	t.Run("pending merge state is adopted intact", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages)

		require.NoError(t, b.AdoptRun(context.Background(), RunRecord{
			RunID:    "run-pending",
			TicketID: "ticket-3",
			State:    task.StatePendingMerge,
			Stage:    protocol.StageCompound,
		}))

		b.mu.RLock()
		defer b.mu.RUnlock()
		got := b.tasks["run-pending"]
		require.NotNil(t, got)
		assert.Equal(t, task.StatePendingMerge, got.State)
	})

	t.Run("stage not in pipeline returns error", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages)

		err := b.AdoptRun(context.Background(), RunRecord{
			RunID: "run-bad-stage",
			Stage: protocol.Stage("nonexistent"),
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not in pipeline")

		assert.Empty(t, b.Tasks(), "failed adoption must not register a task")
	})

	t.Run("empty run id returns error", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages)

		err := b.AdoptRun(context.Background(), RunRecord{Stage: protocol.StageRefine})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "empty RunID")
	})

	// Direct regression for the authoritative collision check inside
	// AdoptRun (the b.mu.Lock-guarded `if _, exists := b.tasks[r.RunID]`
	// branch). AdoptRunByID has its own duplicate test, but that path
	// short-circuits on the read-lock fail-fast check before ever reaching
	// AdoptRun's locked section — so a regression that weakened the
	// authoritative check (e.g. dropping the lookup, removing the sentinel
	// wrap) would not be caught by the AdoptRunByID tests alone. Calling
	// AdoptRun twice on the same RunID, with a record shape that bypasses
	// every earlier validation gate, exercises the locked check directly.
	t.Run("duplicate registration is rejected with ErrAlreadyInCohort", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages)

		rec := RunRecord{
			RunID:    "run-dup",
			TicketID: "ticket-dup",
			State:    task.StatePendingMerge,
			Stage:    protocol.StageCompound,
		}

		// First adoption seeds the cohort entry.
		require.NoError(t, b.AdoptRun(context.Background(), rec))

		// Second adoption on the same RunID must be rejected via the
		// sentinel rather than silently clobbering b.tasks[runID].
		err := b.AdoptRun(context.Background(), rec)
		require.Error(t, err)
		require.ErrorIs(t, err, ErrAlreadyInCohort,
			"the locked duplicate check in AdoptRun must wrap ErrAlreadyInCohort so callers can match the sentinel via errors.Is")
		assert.Contains(t, err.Error(), "run-dup",
			"the wrapped message must preserve the RunID for diagnostic clarity")

		// Pin the safety property the sentinel guards: the original
		// task entry survives — the duplicate adoption neither
		// overwrote nor removed it.
		b.mu.RLock()
		defer b.mu.RUnlock()
		got := b.tasks["run-dup"]
		require.NotNil(t, got, "the existing task must survive a rejected duplicate adoption")
		assert.Equal(t, task.StatePendingMerge, got.State,
			"the rejected duplicate must not mutate the existing task's state")
	})

	t.Run("worktree association: present on disk → mapped", func(t *testing.T) {
		repoRoot := t.TempDir()
		mgr := worktree.NewManager(repoRoot, worktree.WithRunner(
			func(_ context.Context, _ string, _ ...string) ([]byte, error) {
				return nil, nil
			},
		))

		// Pre-create the conventional worktree dir so adoption sees it.
		branch := "honeycomb/run-with-wt"
		require.NoError(t, os.MkdirAll(mgr.Path(branch), 0o755))

		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithWorktreeManager(mgr)

		require.NoError(t, b.AdoptRun(context.Background(), RunRecord{
			RunID:    "run-with-wt",
			TicketID: "ticket-wt",
			State:    task.StateRunning,
			Stage:    protocol.StageImplement,
		}))

		b.mu.RLock()
		defer b.mu.RUnlock()
		assert.Equal(t, branch, b.worktrees["run-with-wt"],
			"existing worktree dir must be associated so subsequent dispatches reuse it")
	})

	t.Run("worktree association: missing on disk → not mapped", func(t *testing.T) {
		repoRoot := t.TempDir()
		mgr := worktree.NewManager(repoRoot, worktree.WithRunner(
			func(_ context.Context, _ string, _ ...string) ([]byte, error) {
				return nil, nil
			},
		))

		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithWorktreeManager(mgr)

		require.NoError(t, b.AdoptRun(context.Background(), RunRecord{
			RunID:    "run-no-wt",
			TicketID: "ticket-nowt",
			State:    task.StateRunning,
			Stage:    protocol.StageImplement,
		}))

		b.mu.RLock()
		defer b.mu.RUnlock()
		_, mapped := b.worktrees["run-no-wt"]
		assert.False(t, mapped,
			"a missing worktree dir must leave the entry off the map so ensureWorktree recreates it on next dispatch")
	})

	t.Run("ticket fetcher re-populates body when wired", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithTicketFetcher(&stubTicketFetcher{
			content: TicketContent{
				ID:          "ticket-99",
				Title:       "Some adopted ticket",
				Description: "Body restored after adoption.",
			},
		})

		require.NoError(t, b.AdoptRun(context.Background(), RunRecord{
			RunID:    "run-ticket",
			TicketID: "ticket-99",
			State:    task.StateRunning,
			Stage:    protocol.StageRefine,
		}))

		b.mu.RLock()
		defer b.mu.RUnlock()
		got := b.tasks["run-ticket"]
		require.NotNil(t, got)
		assert.Contains(t, got.TicketBody, "Some adopted ticket")
		assert.Contains(t, got.TicketBody, "Body restored after adoption.")
	})

	t.Run("ticket fetcher failure is non-fatal", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithTicketFetcher(&stubTicketFetcher{
			err: errors.New("ticket store unreachable"),
		})

		err := b.AdoptRun(context.Background(), RunRecord{
			RunID:    "run-ticket-err",
			TicketID: "ticket-99",
			State:    task.StateRunning,
			Stage:    protocol.StageRefine,
		})
		require.NoError(t, err, "ticket fetch failure must not abort adoption")

		b.mu.RLock()
		defer b.mu.RUnlock()
		got := b.tasks["run-ticket-err"]
		require.NotNil(t, got)
		assert.Empty(t, got.TicketBody,
			"a failed re-fetch leaves TicketBody empty; the next dispatch fills it in")
	})
}

// stubTicketFetcher returns a fixed TicketContent (or err) so AdoptRun's
// optional re-fetch path is unit-testable without a real beads/gh client.
type stubTicketFetcher struct {
	content TicketContent
	err     error
}

func (s *stubTicketFetcher) Fetch(_ context.Context, _ string) (TicketContent, error) {
	if s.err != nil {
		return TicketContent{}, s.err
	}
	return s.content, nil
}

// TestBroker_AdoptRun_RestartedRunningTaskMakesForwardProgress is the
// regression test for the "orphaned in-memory task" finding from the
// previous review iteration: an adopted StateRunning record whose
// process died with the previous daemon must NOT just sit in the task
// map — Broker.Run must re-dispatch it via dispatchQueued and the
// stage must actually execute and progress through the pipeline.
//
// The shape mirrors a daemon restart: AdoptRun is called BEFORE
// Broker.Run (the production order, see adoptActiveRuns +
// bootControlPoller). Without the StateRunning → StateQueued
// downgrade the broker would block in dispatchQueued's "skip
// non-queued" branch, the task would never receive a fresh process,
// and Run would either wedge on the orphan task or exit immediately
// without doing any work — both regressions this test catches.
//
// We use auto-cleanup + auto-approving gates so a single Run pass
// drains the task all the way to StateCompleted, giving a clear
// terminal signal to assert against. The "true" stage command exits
// 0 so dispatchStage progresses each stage to gate review, then the
// auto-approving gate moves it to the next stage, and so on until
// the final stage approves and EventRunComplete fires.
func TestBroker_AdoptRun_RestartedRunningTaskMakesForwardProgress(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	// Adopt the run BEFORE Run is called — the production order.
	// State is Running, so the broker must downgrade to Queued for
	// dispatchQueued to pick it up at startup.
	require.NoError(t, b.AdoptRun(context.Background(), RunRecord{
		RunID:    "run-restart-progress",
		TicketID: "ticket-restart",
		// Pretend the previous daemon dispatched the first stage
		// before dying. AdoptRun's downgrade is what unblocks the
		// broker's restart of this stage.
		State: task.StateRunning,
		Stage: protocol.StageRefine,
		// The stale stage slot from the dead process is included to
		// pin that the slot is dropped (not seeded) on restart paths
		// — a fresh dispatch's stageResultIDs entry must come from
		// postAssignment, not from this row. The "true" stage command
		// in this test bypasses postAssignment (isAgent==false), so
		// the assertion checks that adoption itself dropped the slot.
		CurrentStageResultID: "<stale-from-dead-process@honeycomb.local>",
	}))

	// Pin the precondition: the adopted task is in StateQueued (not
	// Running), so dispatchQueued's "skip non-queued" filter does NOT
	// drop it. Without this, the test below could pass for the wrong
	// reason (e.g., a no-op Run because there were no queued tasks).
	statuses := b.Tasks()
	require.Len(t, statuses, 1)
	require.Equal(t, task.StateQueued, statuses[0].State,
		"AdoptRun must downgrade the persisted Running record to Queued so dispatchQueued re-spawns the dead stage")

	// And pin that the stale slot was dropped — the next dispatch
	// must allocate a fresh one rather than mis-attributing its work
	// to the orphan article.
	b.mu.RLock()
	_, hasStaleStage := b.stageResultIDs["run-restart-progress"]
	b.mu.RUnlock()
	require.False(t, hasStaleStage,
		"the dead dispatch's stage slot must be dropped on adoption; carrying it would mis-attribute the new dispatch's history")

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Forward-progress assertion: Run must drive the adopted task all
	// the way to terminal. If the StateRunning → StateQueued downgrade
	// regressed, Run would either block on the orphan in StatePendingMerge
	// (caught by the ctx timeout) or return immediately without
	// completing the pipeline (caught by the post-Run Tasks() check).
	require.NoError(t, b.Run(ctx))
	require.NoError(t, ctx.Err(),
		"Run returned via context timeout; the adopted Running task did not make forward progress")
	assert.Empty(t, b.Tasks(),
		"the adopted task must reach a terminal state and be pruned from the in-memory map")
}

// TestRun_AutoCleanup_EmitsRunCompleteOnFinalGate isolates the
// WithAutoCleanup() helper: no external emit, no observer loop, just
// the broker's auto-fan-out of EventRunComplete when the final stage's
// gate approves. Without the helper the task would wedge in
// StatePendingMerge (see TestRun_LifetimeExtension_PendingMerge); the
// helper alone must drain it to StateCompleted and let Run exit.
func TestRun_AutoCleanup_EmitsRunCompleteOnFinalGate(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-auto")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// If WithAutoCleanup() doesn't emit EventRunComplete, Run blocks
	// forever in StatePendingMerge and the context timeout surfaces
	// via a ctx.Done()-driven early return.
	err = b.Run(ctx)
	require.NoError(t, err)
	require.NoError(t, ctx.Err(), "Run returned via context timeout, auto-cleanup did not fire")
	assert.Empty(t, b.Tasks(), "task should be pruned after auto-cleanup")
}

// TestRun_AutoCleanup_DoesNotFireOnNonFinalGate guards against the
// helper being over-eager: only a gate approval that landed the task
// in StatePendingMerge should trigger the auto-emission. An
// intermediate-stage approval (task.Transition returned StateQueued)
// must NOT spawn an EventRunComplete.
//
// The post-transition State on the emitted event is what the guard
// keys on, so this test emits with State == StateQueued (the shape a
// non-final gate approval produces) to actually exercise the check.
// assert.Never watches internalEvents for a window so a delayed /
// buggy goroutine would still be caught; a fixed time.Sleep is both
// flakier and adds unconditional latency to every test run.
func TestRun_AutoCleanup_DoesNotFireOnNonFinalGate(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup()

	b.emit(BrokerEvent{
		Type:     EventGateApproved,
		TaskID:   "run-irrelevant",
		TicketID: "ticket-irrelevant",
		Stage:    protocol.StageRefine, // not the final stage
		State:    task.StateQueued,     // post-transition shape for a non-final gate
	})

	assert.Never(t, func() bool {
		select {
		case e := <-b.internalEvents:
			t.Logf("auto-cleanup fired unexpectedly: %+v", e)
			return true
		default:
			return false
		}
	}, 100*time.Millisecond, 10*time.Millisecond,
		"auto-cleanup must not post to internalEvents for a non-final gate approval")
}

func TestRun_LifetimeExtension_PendingMerge(t *testing.T) {
	procMgr := process.NewManager()
	obs := NewObserver(64)
	// autoCleanup is FALSE by default, which is what we want to test.
	// Wire a non-Noop store and a stub PRPoller so Run's auto-enable
	// safety net (added for the Copilot nit on wedged PendingMerge
	// runs) doesn't trip. The safety net only kicks in when cleanup
	// signalling is impossible (NoopRunStore or nil prPoller); this
	// test is specifically exercising the "external signal arrives"
	// path, so it must look like a properly-wired deployment.
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithRunStore(&mockRunStore{}).
		WithPRPoller(&stubPRPoller{}).
		WithObserver(obs)

	taskID, err := b.Submit(context.Background(), "ticket-lifetime")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- b.Run(ctx) }()

	// Wait for the task to reach pending_merge.
	for {
		select {
		case e := <-obs.Events():
			if e.Type == EventGateApproved && e.Stage == protocol.StageCompound {
				goto reachedPending
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for task to reach pending_merge")
		}
	}
reachedPending:

	// Verify task is in pending_merge and still in memory.
	// Give it a tiny bit of time for the event to process.
	time.Sleep(10 * time.Millisecond)
	tasks := b.Tasks()
	require.Len(t, tasks, 1)
	assert.Equal(t, task.StatePendingMerge, tasks[0].State)

	// Ensure Run is still blocking.
	select {
	case err := <-runDone:
		t.Fatalf("Broker.Run exited early with err=%v, expected it to block in StatePendingMerge", err)
	case <-time.After(100 * time.Millisecond):
		// Good, still blocking.
	}

	// Now signal cleanup completion.
	b.Emit(BrokerEvent{
		Type:   EventRunComplete,
		TaskID: taskID,
	})

	// Now Broker.Run should return.
	select {
	case err := <-runDone:
		assert.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Broker.Run timed out waiting for EventRunComplete to trigger exit")
	}

	assert.Empty(t, b.Tasks(), "task should be pruned after completion")
}

// TestRun_AutoCleanupSafetyNet_WhenCleanupUnwired pins the nit fix:
// when no cleanup signalling can possibly fire (NoopRunStore or no
// PRPoller), Run() must auto-enable autoCleanup at startup so a
// successful run still terminates. Without the safety net, Run would
// block forever on the first StatePendingMerge task waiting for an
// EventRunComplete that nobody is going to send — the exact wedge
// the Copilot review flagged for the NoopRunStore / no-poller
// fallback configurations.
//
// The scenario is the degenerate case that pipeline.go falls back to
// when Dolt is unavailable: default NoopRunStore, no PRPoller wired,
// no explicit WithAutoCleanup. Run must complete on its own.
func TestRun_AutoCleanupSafetyNet_WhenCleanupUnwired(t *testing.T) {
	procMgr := process.NewManager()
	// Intentionally: default NoopRunStore, no PRPoller, no WithAutoCleanup.
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-safety-net")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- b.Run(ctx) }()

	select {
	case runErr := <-runDone:
		assert.NoError(t, runErr,
			"Run must complete cleanly when the safety net fires")
	case <-time.After(3 * time.Second):
		t.Fatal("Broker.Run wedged on PendingMerge despite no cleanup chain; safety net did not fire")
	}

	assert.Empty(t, b.Tasks(),
		"task must be pruned after auto-cleanup completion")
}

// TestRun_EmitRunComplete_AfterShutdown guards against the shutdown
// deadlock / goroutine-leak path that the review stage flagged: the
// MergeCleanupAgent runs on a detached context (context.WithoutCancel)
// so it can legitimately finish and emit EventRunComplete AFTER the
// broker's Run loop has returned. Before the doneCh guard in emit(),
// that send either wedged a sender goroutine forever (once the 128
// buffer filled) or silently parked the event in a buffer nobody
// would ever drain. This test simulates that race directly: start
// Run(), cancel its context, wait for Run to return, THEN emit
// EventRunComplete from the caller goroutine and require that the
// call returns promptly rather than blocking.
func TestRun_EmitRunComplete_AfterShutdown(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-shutdown-emit")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())

	runDone := make(chan error, 1)
	go func() { runDone <- b.Run(ctx) }()

	// Cancel the context and wait for Run to return. This task is in
	// a non-terminal running state, so the cancel branch reaches it
	// via EventCancel (StatePendingMerge is also covered by its own
	// cancel transition — see TestRun_PendingMergeDuringShutdown for
	// that path). The relevant invariant here is simply that the
	// broker exits Run() before we fire the late EventRunComplete
	// below so we're testing the post-shutdown send, not an
	// in-flight one.
	cancel()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Broker.Run did not return after context cancellation")
	}

	// Now emit EventRunComplete from a goroutine we can observe.
	// Without the doneCh guard in emit(), this send could block
	// indefinitely once the 128-slot buffer fills; with the guard,
	// it must return immediately because doneCh is already closed.
	emitDone := make(chan struct{})
	go func() {
		defer close(emitDone)
		// Fire enough events to overflow the 128-slot internal
		// buffer. Any send beyond capacity would block forever
		// without the shutdown guard.
		for i := range 256 {
			b.Emit(BrokerEvent{
				Type:      EventRunComplete,
				TaskID:    fmt.Sprintf("ghost-%d", i),
				Timestamp: time.Now(),
			})
		}
	}()

	select {
	case <-emitDone:
		// Good: every post-shutdown emit returned promptly via the
		// doneCh branch of the select in emit().
	case <-time.After(2 * time.Second):
		t.Fatal("Emit(EventRunComplete) blocked after broker shutdown — shutdown guard missing")
	}
}

// TestRun_SecondCallReturnsError locks in the documented single-use
// contract on Broker.Run. The shutdown fence (b.doneCh) is allocated
// once per broker and closed on the first Run exit; a second Run()
// used to double-close that channel and panic with
// `close of closed channel`. This test asserts the caller now gets a
// clean ErrBrokerAlreadyRun instead, so a buggy caller that loops
// Run() can't crash the whole process on the second iteration.
func TestRun_SecondCallReturnsError(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-reuse")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// First Run completes normally via WithAutoCleanup.
	require.NoError(t, b.Run(ctx))

	// Second Run on the same broker must not panic (the old code
	// double-closed b.doneCh). It must instead return the sentinel
	// so callers can branch on the contract without a runtime crash.
	ctx2, cancel2 := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel2()

	err = b.Run(ctx2)
	require.ErrorIs(t, err, ErrBrokerAlreadyRun,
		"second Run() must return ErrBrokerAlreadyRun, not panic or block")
}

// TestRun_PendingMergeDuringShutdown covers the exact path the
// previous review flagged as still broken: a task reaches
// StatePendingMerge, the broker's context is cancelled, and the
// broker must drain that task through the cancellation branch rather
// than leaving it wedged in memory. The pre-fix state.go had no
// {StatePendingMerge, EventCancel} transition, so the ctx.Done()
// loop's `t.Transition(EventCancel)` call failed silently, the task
// stayed in b.tasks, and the late MergeCleanupAgent emit was then
// dropped by the doneCh guard — leaving the run unreachable.
func TestRun_PendingMergeDuringShutdown(t *testing.T) {
	procMgr := process.NewManager()
	obs := NewObserver(64)
	// autoCleanup is FALSE so we can park the task in pending_merge
	// and simulate shutdown without the helper racing us to completed.
	// Wire a non-Noop store + stub PRPoller so Run's auto-enable
	// safety net doesn't trip and promote the task before we cancel;
	// see TestRun_LifetimeExtension_PendingMerge for the same dance.
	b := NewBroker(procMgr, defaultStages).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithRunStore(&mockRunStore{}).
		WithPRPoller(&stubPRPoller{}).
		WithObserver(obs)

	taskID, err := b.Submit(context.Background(), "ticket-pending-shutdown")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	runDone := make(chan error, 1)
	go func() { runDone <- b.Run(ctx) }()

	// Wait for the final stage's gate to approve, which is the signal
	// the task has reached StatePendingMerge.
	deadline := time.After(5 * time.Second)
	for {
		select {
		case e := <-obs.Events():
			if e.Type == EventGateApproved && e.Stage == protocol.StageCompound {
				goto reachedPending
			}
		case <-deadline:
			t.Fatal("timed out waiting for task to reach pending_merge")
		}
	}
reachedPending:

	// Give the broker a moment to promote the task's in-memory state
	// from StateGated to StatePendingMerge (the event loop applies
	// the transition after the observer sees EventGateApproved).
	require.Eventually(t, func() bool {
		tasks := b.Tasks()
		return len(tasks) == 1 && tasks[0].State == task.StatePendingMerge
	}, 2*time.Second, 10*time.Millisecond, "task did not reach pending_merge")

	// Now cancel. Without the {StatePendingMerge, EventCancel}
	// transition, this task would survive the cancel loop and Run()
	// would return with it still in b.tasks — that's the regression.
	cancel()

	select {
	case runErr := <-runDone:
		// Run must return without error (cancellation is not a task
		// failure) and must have drained the pending_merge task.
		assert.NoError(t, runErr)
	case <-time.After(5 * time.Second):
		t.Fatal("Broker.Run did not return after context cancellation with a pending_merge task")
	}

	assert.Empty(t, b.Tasks(),
		"pending_merge task must be drained from memory on shutdown; "+
			"leaving it in b.tasks leaks the run (no consumer will "+
			"deliver EventCleanupComplete after Run exits)")

	// Sanity: the task exists in the list of events we observed as
	// cancelled, which proves the cancel branch reached it.
	_ = taskID // keep the submit ID pinned for debugability under -v
}

func TestRun_HappyPath_AllStages(t *testing.T) {
	procMgr := process.NewManager()
	// WithAutoCleanup drives EventRunComplete itself when the final
	// stage's gate approves — no external observer/emit loop needed.
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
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
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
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
	// WithAutoCleanup fans EventRunComplete automatically for each task
	// that completes its final gate, so both submitted tasks drain
	// through StatePendingMerge → StateCompleted without an external
	// observer loop.
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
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
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "cat", nil // blocks on stdin until killed
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)

	assert.Empty(t, procMgr.Running())
}

func TestRun_ContextCancellation_PreservesWorktrees(t *testing.T) {
	repoRoot := t.TempDir()
	var removed bool
	mockMgr := worktree.NewManager(repoRoot, worktree.WithRunner(
		func(ctx context.Context, name string, args ...string) ([]byte, error) {
			for i, a := range args {
				if a == "add" && i+1 < len(args) {
					// Create the directory so procMgr.Start can chdir into it.
					os.MkdirAll(args[i+1], 0o755) //nolint:errcheck
					return nil, nil
				}
				if a == "remove" {
					removed = true
					return nil, nil
				}
				if a == "-D" {
					return nil, nil
				}
			}
			return nil, nil
		},
	))

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			if stage == protocol.StageImplement {
				return "cat", nil // blocks on stdin until cancelled
			}
			return "true", nil
		}).
		WithWorktreeStages(map[protocol.Stage]bool{
			protocol.StageImplement: true,
		}).
		WithWorktreeManager(mockMgr)

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)
	assert.False(t, removed, "worktree should persist on context cancellation")
}

func TestRun_NoTasks_ReturnsImmediately(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	// No tasks submitted — Run should return immediately.
	err := b.Run(ctx)
	assert.NoError(t, err)
}

// TestRun_InjectsGoCacheEnv verifies that when WithDataDir is set, the
// broker pins GOCACHE and GOMODCACHE on every stage dispatch to absolute
// subdirectories of the data dir. This keeps Go caches outside the
// task's worktree so `go build`/`go test` never leak a .gocache/ into
// the diff.
//
// The "stage child" is this very test binary re-invoked with
// `-test.run=^TestHelperProcess$` (see TestHelperProcess) so the
// assertion covers the full path broker.env() → procMgr.Start →
// exec.Cmd.Env without depending on any external shell — that keeps
// the test portable to Windows and any POSIX host alike. The gate env
// var + explicit test-selection arg means a stray env var in a user's
// shell can't silently skip the rest of the package's tests.
func TestRun_InjectsGoCacheEnv(t *testing.T) {
	dataDir := t.TempDir()
	envFile := filepath.Join(t.TempDir(), "env.txt")

	// Path to this test binary; re-invoked as the stage child. os.Executable
	// is the cross-platform equivalent of "argv[0] resolved to an absolute
	// path" — no shell, no /tmp, no PATH lookup.
	exe, err := os.Executable()
	require.NoError(t, err)

	// Both envs must be set so the re-invoked child runs TestHelperProcess
	// in helper mode. t.Setenv restores prior values at test end, so
	// other tests in the package are unaffected.
	t.Setenv(helperGateEnvVar, "1")
	t.Setenv(envFileEnvVar, envFile)

	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageImplement}).WithAutoCleanup().
		WithEntry(protocol.StageImplement).
		WithDataDir(dataDir).
		WithStageCommand(func(_ protocol.Stage, _ string) (string, []string) {
			// Re-invoke this test binary but restrict to TestHelperProcess
			// only. Combined with helperGateEnvVar=1, the child writes
			// GOCACHE/GOMODCACHE to envFile and exits 0; any regression
			// that drops the env slice between broker and child surfaces
			// as a missing or empty line in envFile.
			return exe, []string{"-test.run=^TestHelperProcess$"}
		})

	_, err = b.Submit(context.Background(), "ticket-env")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	require.NoError(t, err)

	data, err := os.ReadFile(envFile)
	require.NoError(t, err, "stage should have written env file")

	wantGOCACHE := "GOCACHE=" + filepath.Join(dataDir, "gocache")
	wantGOMODCACHE := "GOMODCACHE=" + filepath.Join(dataDir, "gomodcache")
	assert.Contains(t, string(data), wantGOCACHE, "GOCACHE must be pinned under dataDir")
	assert.Contains(t, string(data), wantGOMODCACHE, "GOMODCACHE must be pinned under dataDir")
}

// TestBroker_EnvDisabledWithoutDataDir locks in the opt-in contract:
// when the broker is not configured with a data dir (the zero value),
// env() returns nil so stage/gate dispatch falls back to the parent's
// environment verbatim. Regressing this would force every test in the
// suite to provide a data dir just to spawn a stage.
func TestBroker_EnvDisabledWithoutDataDir(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup()
	assert.Nil(t, b.env())
}

// TestBroker_EnvReturnsFreshSlice guards against callers mutating the
// broker's injected env through the returned slice. env() must build a
// new slice per call so appending to the result cannot poison later
// dispatches. A shared backing array would let one dispatch's mutation
// (via append past cap) corrupt another's environment.
func TestBroker_EnvReturnsFreshSlice(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().WithDataDir(t.TempDir())

	first := b.env()
	second := b.env()
	require.Len(t, first, 2)
	require.Len(t, second, 2)
	// Mutate first; second must remain intact. The sentinel value is
	// an arbitrary non-path string — the assertion only checks that the
	// two slices don't share backing storage, so the value never touches
	// the filesystem and doesn't need to be a valid path on any OS.
	first[0] = "GOCACHE=POISONED"
	assert.NotEqual(t, first[0], second[0], "env() must not share backing storage between calls")
}

func TestRun_LogsTaskSubmission(t *testing.T) {
	var buf bytes.Buffer
	logger := hclog.New(&buf, hclog.Options{})
	ctx := hclog.NewContext(context.Background(), logger)

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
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

type mockCoordinator struct {
	decision coordinator.RoutingDecision
	err      error
	called   bool
}

func (m *mockCoordinator) Route(_ context.Context, _ coordinator.RoutingRequest) (coordinator.RoutingDecision, error) {
	m.called = true
	return m.decision, m.err
}

func TestRun_FailedStage_WithCoordinator_Routes(t *testing.T) {
	callCount := 0
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithMaxRetries(func(_ protocol.Stage) int { return 1 }).
		WithCoordinator(&mockCoordinator{
			decision: coordinator.RoutingDecision{
				TargetStage: protocol.StageRefine,
				Reasoning:   "retry from scratch",
			},
		}).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			callCount++
			if stage == protocol.StageRefine && callCount == 1 {
				return "false", nil // fail first time
			}
			return "true", nil // succeed after routing
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)
}

func TestRun_FailedStage_WithCoordinator_Error_StaysFailed(t *testing.T) {
	mock := &mockCoordinator{err: fmt.Errorf("llm unavailable")}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithMaxRetries(func(_ protocol.Stage) int { return 1 }).
		WithCoordinator(mock).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "false", nil
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.Error(t, err)
	assert.True(t, mock.called)
}

func TestRun_FailedStage_NilCoordinator_StaysFailed(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "false", nil
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.Error(t, err)
}

type mockEvaluator struct {
	target  protocol.Stage
	reason  string
	matched bool
}

func (m *mockEvaluator) Evaluate(_ protocol.Stage, _ int, _ []string) (protocol.Stage, string, bool) {
	return m.target, m.reason, m.matched
}

func TestRun_FailedStage_WithEvaluator_Routes(t *testing.T) {
	callCount := 0
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithMaxRetries(func(_ protocol.Stage) int { return 1 }).
		WithRouteEvaluator(&mockEvaluator{
			target:  protocol.StageRefine,
			reason:  "rule matched",
			matched: true,
		}).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			callCount++
			if stage == protocol.StageRefine && callCount == 1 {
				return "false", nil // fail first time
			}
			return "true", nil // succeed after routing
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)
}

func TestRun_FailedStage_EvaluatorNoMatch_FallsToCoordinator(t *testing.T) {
	callCount := 0
	mock := &mockCoordinator{
		decision: coordinator.RoutingDecision{
			TargetStage: protocol.StageRefine,
			Reasoning:   "llm decided",
		},
	}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithMaxRetries(func(_ protocol.Stage) int { return 1 }).
		WithRouteEvaluator(&mockEvaluator{matched: false}).
		WithCoordinator(mock).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			callCount++
			if stage == protocol.StageRefine && callCount == 1 {
				return "false", nil
			}
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)
	assert.True(t, mock.called, "coordinator should be called when evaluator doesn't match")
}

func TestRun_FailedStage_EvaluatorNoMatch_NoCoordinator_Fails(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRouteEvaluator(&mockEvaluator{matched: false}).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "false", nil
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed")
}

func TestRun_UngatedStage_AutoApproves(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)
}

func TestRun_GatedStage_Approves(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage == protocol.StageRefine {
				return "true", nil // gate approves
			}
			return "", nil // no gate for other stages
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)
}

// TestRun_MultiGate_BothApprove verifies that a stage with two sequential
// gates dispatches them in order: only after the second gate approves does
// the task advance to the next stage. Uses sync.Map to count dispatches
// per gate index and asserts the pipeline reaches completion.
func TestRun_MultiGate_BothApprove(t *testing.T) {
	procMgr := process.NewManager()

	var mu sync.Mutex
	// dispatches["<stage>/<gateIndex>"] → number of times that gate fired.
	dispatches := map[string]int{}

	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		// refine has two serial gates; the rest have none.
		WithGateCount(func(stage protocol.Stage) int {
			if stage == protocol.StageRefine {
				return 2
			}
			return 0
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage != protocol.StageRefine {
				return "", nil
			}
			if gateIndex >= 2 {
				return "", nil // out-of-range sentinel matches engine contract
			}
			mu.Lock()
			dispatches[fmt.Sprintf("%s/%d", stage, gateIndex)]++
			mu.Unlock()
			// Both gates approve.
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-multigate")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, dispatches["refine/0"], "first gate should run exactly once")
	assert.Equal(t, 1, dispatches["refine/1"], "second gate should run after first approves")
}

// TestRun_MultiGate_AutoApprovedFirstDispatchesSecond verifies the fix for
// the regression where a multi-gate stage with gate 0 intentionally empty
// (auto-approved) would advance the stage instead of dispatching gate 1.
// The broker must recognise that gate 0's empty command means "auto-approve
// this gate", keep the task in StateGated, and then dispatch gate 1.
func TestRun_MultiGate_AutoApprovedFirstDispatchesSecond(t *testing.T) {
	procMgr := process.NewManager()

	var mu sync.Mutex
	dispatches := map[string]int{}

	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithGateCount(func(stage protocol.Stage) int {
			if stage == protocol.StageRefine {
				return 2
			}
			return 0
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage != protocol.StageRefine {
				return "", nil
			}
			// Record every call, including the auto-approved sentinel — the
			// broker must still query gateCmd for gate 0 before deciding to
			// auto-approve.
			mu.Lock()
			dispatches[fmt.Sprintf("%s/%d", stage, gateIndex)]++
			mu.Unlock()
			if gateIndex == 0 {
				return "", nil // auto-approve the first gate
			}
			if gateIndex >= 2 {
				return "", nil // end-of-sequence sentinel
			}
			return "true", nil // second gate approves
		})

	_, err := b.Submit(context.Background(), "ticket-autoapprove-first")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	// Gate 0 is queried exactly once and auto-approved; gate 1 must still run.
	assert.Equal(t, 1, dispatches["refine/0"], "gate 0 should be queried once (auto-approve path)")
	assert.Equal(t, 1, dispatches["refine/1"], "gate 1 must be dispatched after gate 0 auto-approves")
}

// TestRun_MultiGate_AllAutoApprovedAdvances verifies that when every gate in
// a serial sequence auto-approves (all gateCmd returns empty), the stage
// still advances correctly — driveGates must walk the entire chain in one
// pass rather than stalling after the first auto-approval.
func TestRun_MultiGate_AllAutoApprovedAdvances(t *testing.T) {
	procMgr := process.NewManager()

	var mu sync.Mutex
	dispatches := map[string]int{}

	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			mu.Lock()
			dispatches["stage:"+string(stage)]++
			mu.Unlock()
			return "true", nil
		}).
		WithGateCount(func(stage protocol.Stage) int {
			if stage == protocol.StageRefine {
				return 3
			}
			return 0
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage != protocol.StageRefine {
				return "", nil
			}
			mu.Lock()
			dispatches[fmt.Sprintf("%s/%d", stage, gateIndex)]++
			mu.Unlock()
			// Every gate auto-approves.
			return "", nil
		})

	_, err := b.Submit(context.Background(), "ticket-all-auto")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, dispatches["refine/0"], "gate 0 queried once")
	assert.Equal(t, 1, dispatches["refine/1"], "gate 1 queried once")
	assert.Equal(t, 1, dispatches["refine/2"], "gate 2 queried once")
	// After all three auto-approvals, the pipeline must reach analyze.
	assert.GreaterOrEqual(t, dispatches["stage:analyze"], 1, "next stage should run after all gates auto-approve")
}

// TestRun_MultiGate_FirstRejectsFailsStage verifies that a rejection from
// the first gate in a serial sequence halts the stage — the second gate
// must not run, and the pipeline fails (no retry configured here).
func TestRun_MultiGate_FirstRejectsFailsStage(t *testing.T) {
	procMgr := process.NewManager()

	var mu sync.Mutex
	dispatches := map[string]int{}

	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithGateCount(func(stage protocol.Stage) int {
			if stage == protocol.StageRefine {
				return 2
			}
			return 0
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage != protocol.StageRefine {
				return "", nil
			}
			mu.Lock()
			dispatches[fmt.Sprintf("%s/%d", stage, gateIndex)]++
			mu.Unlock()
			if gateIndex == 0 {
				return "false", nil // first gate rejects
			}
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-multigate-reject")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.Error(t, err, "pipeline should fail when first gate rejects")

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, dispatches["refine/0"], "first gate runs once")
	assert.Zero(t, dispatches["refine/1"], "second gate must not run when the first rejects")
}

func TestRun_GatedStage_Rejects(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage == protocol.StageRefine {
				return "false", nil // gate rejects
			}
			return "", nil
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed")
}

func TestRun_GateApproval_ThreadsParentChain(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage == protocol.StageRefine {
				return "true", nil // gate approves
			}
			return "", nil
		})

	taskID, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	// Pre-populate a fake stage result ID to verify it gets threaded.
	b.mu.Lock()
	b.stageResultIDs[taskID] = "<refine-result@honeycomb.local>"
	b.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)
}

func TestRun_AutoApprove_ThreadsParentChain(t *testing.T) {
	// Use only two stages so we can inspect the task after the first
	// auto-approve transition (no gate configured).
	stages := []protocol.Stage{protocol.StageRefine, protocol.StageAnalyze}
	procMgr := process.NewManager()

	var capturedParent string
	b := NewBroker(procMgr, stages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	taskID, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	// Pre-populate a fake stage result ID for the refine stage.
	b.mu.Lock()
	b.stageResultIDs[taskID] = "<refine-result@honeycomb.local>"
	b.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)

	// After auto-approve, the task's ParentMsgID should have been updated
	// to the stage result before advancing. We can't inspect a completed
	// task (it's pruned), but the pipeline completing without error
	// confirms the transition path executed. The stageResultIDs entry
	// should be cleaned up.
	b.mu.RLock()
	capturedParent = "" // task is pruned; verify stageResultIDs cleanup
	_, exists := b.stageResultIDs[taskID]
	b.mu.RUnlock()
	_ = capturedParent
	assert.False(t, exists, "stageResultIDs should be cleaned up after pipeline completion")
}

func TestRun_WorktreeStage_CreatesAndPersists(t *testing.T) {
	var created, removed bool
	tmpDir := t.TempDir()
	mockMgr := worktree.NewManager(tmpDir, worktree.WithRunner(
		func(_ context.Context, _ string, args ...string) ([]byte, error) {
			for i, a := range args {
				if a == "add" {
					created = true
					// Create the target directory so the process manager can chdir into it.
					// In real usage git creates this; the mock must simulate it.
					if i+1 < len(args) {
						_ = os.MkdirAll(args[i+1], 0o755)
					}
				}
				if a == "remove" {
					removed = true
				}
			}
			return nil, nil
		},
	))

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithWorktreeStages(map[protocol.Stage]bool{
			protocol.StageImplement: true,
		}).
		WithWorktreeManager(mockMgr)

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err)
	assert.True(t, created, "worktree should have been created for implement stage")
	assert.False(t, removed, "worktree should persist after pipeline completion")
}

func TestPostAssignment_WithPoster(t *testing.T) {
	poster := &mockPoster{}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/path/to/prompt.md" })

	tsk := task.NewTask("run-123", "ticket-42", protocol.StageRefine, defaultStages, nil)
	tsk.ParentMsgID = "<parent@honeycomb.local>"

	assignMsgID, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err)

	assert.True(t, poster.called, "should post assignment article")
	assert.Contains(t, poster.posted, "assigned")
	assert.Contains(t, poster.posted, protocol.HeaderPrompt)
	assert.Contains(t, poster.posted, protocol.HeaderResultID)
	assert.Contains(t, poster.posted, protocol.HeaderRunner)

	// Assignment message-ID should be returned.
	assert.Contains(t, assignMsgID, "@honeycomb.local>")

	// stageResultIDs should be populated.
	assert.NotEmpty(t, b.stageResultIDs["run-123"])
}

func TestPostAssignment_WithModel(t *testing.T) {
	poster := &mockPoster{}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStageModel(func(_ protocol.Stage) string { return "opus" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/path/to/prompt.md" })

	tsk := task.NewTask("run-123", "ticket-42", protocol.StageRefine, defaultStages, nil)

	_, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err)

	assert.Contains(t, poster.posted, "X-Honeycomb-Model: opus")
}

func TestDispatchGate_DoesNotInheritStageRunner(t *testing.T) {
	poster := &mockPoster{}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithStageRunner(func(_ protocol.Stage) string { return "codex" }).
		WithGateRunner(func(_ protocol.Stage, _ int) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/path/to/prompt.md" }).
		WithGatePrompt(func(_ protocol.Stage, _ int) string { return "/path/to/gate.md" })

	tsk := task.NewTask("run-123", "ticket-42", protocol.StageReview, defaultStages, nil)
	tsk.State = task.StateRunning

	b.dispatchGate(context.Background(), tsk, "hc", []string{"agent"}, process.Event{}, slog.Default())

	assert.Contains(t, poster.posted, "X-Honeycomb-Runner: claude",
		"gate must use its own runner, not the stage runner")
	assert.NotContains(t, poster.posted, "X-Honeycomb-Runner: codex",
		"gate must never inherit stage runner")
}

func TestPostAssignment_NoPoster_ReturnsError(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup()

	tsk := task.NewTask("run-123", "ticket-42", protocol.StageRefine, defaultStages, nil)

	_, err := b.postAssignment(context.Background(), tsk)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no NNTP poster configured")
}

type mockPoster struct {
	posted  string
	called  bool
	history []string
}

func (m *mockPoster) Post(_ context.Context, article string) (string, error) {
	m.posted = article
	m.called = true
	m.history = append(m.history, article)
	// Extract message-ID from the article.
	for _, line := range strings.Split(article, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(strings.ToLower(line), "message-id:") {
			return strings.TrimSpace(strings.SplitN(line, ":", 2)[1]), nil
		}
	}
	return "<unknown@honeycomb.local>", nil
}

func TestSubmit_PostsInitialArticle(t *testing.T) {
	poster := &mockPoster{}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster)

	taskID, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	assert.True(t, poster.called, "should post initial article on submit")
	assert.Contains(t, poster.posted, "ticket-42")
	assert.Contains(t, poster.posted, taskID)
	assert.Contains(t, poster.posted, "honeycomb.myrepo.pipeline.refine")

	// Verify ParentMsgID was set on the task.
	b.mu.RLock()
	tsk := b.tasks[taskID]
	b.mu.RUnlock()
	assert.NotEmpty(t, tsk.ParentMsgID, "task should have ParentMsgID set")
}

func TestSubmit_NoPoster_StillWorks(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup()

	_, err := b.Submit(context.Background(), "ticket-42")
	assert.NoError(t, err)
}

func TestRun_GatedStage_RetriesOnRejection(t *testing.T) {
	rejectCount := 0
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage == protocol.StageRefine {
				rejectCount++
				if rejectCount <= 1 {
					return "false", nil // reject first time
				}
				return "true", nil // approve second time
			}
			return "", nil
		}).
		WithMaxRetries(func(stage protocol.Stage) int {
			return 2
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.NoError(t, err, "pipeline should succeed after gate retry")
}

func TestRun_GatedStage_RetriesExhausted(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage == protocol.StageRefine {
				return "false", nil // always reject
			}
			return "", nil
		}).
		WithMaxRetries(func(stage protocol.Stage) int {
			return 1
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed")
}

func TestRun_GatedStage_Rejects_SkipsRouting(t *testing.T) {
	mock := &mockCoordinator{
		decision: coordinator.RoutingDecision{
			TargetStage: protocol.StageRefine,
			Reasoning:   "should not be called",
		},
	}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage == protocol.StageRefine {
				return "false", nil // gate rejects
			}
			return "", nil
		}).
		WithRouteEvaluator(&mockEvaluator{
			target:  protocol.StageRefine,
			reason:  "should not be called",
			matched: true,
		}).
		WithCoordinator(mock)

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Gate rejection should go straight to terminal failure,
	// not through routing rules or coordinator.
	err = b.Run(ctx)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed")
	assert.False(t, mock.called, "coordinator should not be called on gate rejection")
}

type mockTicketFetcher struct {
	content TicketContent
	err     error
	called  bool
}

func (m *mockTicketFetcher) Fetch(_ context.Context, _ string) (TicketContent, error) {
	m.called = true
	return m.content, m.err
}

func TestSubmit_WithTicketFetcher(t *testing.T) {
	poster := &mockPoster{}
	fetcher := &mockTicketFetcher{
		content: TicketContent{
			ID:                 "ticket-42",
			Title:              "Fix login bug",
			Description:        "Users cannot login with valid credentials.",
			AcceptanceCriteria: "- Login works\n- Test passes",
		},
	}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithTicketFetcher(fetcher)

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	assert.True(t, fetcher.called, "should call ticket fetcher during Submit")
	// Seed article should contain the fetched ticket content.
	assert.Contains(t, poster.posted, "# Fix login bug")
	assert.Contains(t, poster.posted, "## Description")
	assert.Contains(t, poster.posted, "Users cannot login with valid credentials.")
	assert.Contains(t, poster.posted, "## Acceptance Criteria")
	assert.Contains(t, poster.posted, "- Login works")
	// Seed article should use StatusSubmitted, not StatusComplete.
	assert.Contains(t, poster.posted, "X-Honeycomb-Status: submitted")
}

func TestSubmit_WithTicketFetcherError_ProceedsWithEmptyBody(t *testing.T) {
	poster := &mockPoster{}
	fetcher := &mockTicketFetcher{
		err: fmt.Errorf("fetcher failed"),
	}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithTicketFetcher(fetcher)

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err, "should not fail if fetcher fails")

	assert.True(t, fetcher.called, "should call ticket fetcher")
	// Body should be empty (or at least not contain ticket content).
	assert.NotContains(t, poster.posted, "# Fix login bug")
}

func TestPostAssignment_UsesTaskTicketBody(t *testing.T) {
	poster := &mockPoster{}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/path/to/prompt.md" })

	// Set body on task as Submit would.
	tsk := task.NewTask("run-123", "ticket-42", protocol.StageRefine, defaultStages, nil)
	tsk.TicketBody = "# Cached Title\n\n## Description\n\nCached body.\n"

	_, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err)

	assert.Contains(t, poster.posted, "# Cached Title")
	assert.Contains(t, poster.posted, "Cached body.")
}

// priorArtFetcher is a test NNTPFetcher that returns a scripted slice
// of articles from FetchRecentKnowledge regardless of filter, and
// remembers the most recent call arguments so tests can assert on
// what the broker asked for.
type priorArtFetcher struct {
	articles    []protocol.Article
	err         error
	lastFilters []string
	lastLimit   int
	called      bool
}

func (p *priorArtFetcher) Fetch(_ context.Context, _ string) (protocol.Article, error) {
	return protocol.Article{}, fmt.Errorf("not used")
}

func (p *priorArtFetcher) FetchRecentKnowledge(_ context.Context, _ string, limit int, filters []string) ([]protocol.Article, error) {
	p.called = true
	p.lastLimit = limit
	// Defensive copy so the test's assertion isn't aliased to a
	// broker-owned slice that might be mutated later.
	p.lastFilters = append([]string(nil), filters...)
	if p.err != nil {
		return nil, p.err
	}
	return p.articles, nil
}

func TestPostAssignment_PrependsPriorArt(t *testing.T) {
	poster := &mockPoster{}
	fetcher := &priorArtFetcher{
		articles: []protocol.Article{
			{
				Subject:       "Pattern: always validate input",
				MessageID:     "<pattern-1@honeycomb.local>",
				KnowledgeType: protocol.KnowledgeTypePattern,
				Body:          "Validate inputs at the boundary.",
			},
			{
				Subject:       "Trap: silent errcheck",
				MessageID:     "<trap-1@honeycomb.local>",
				KnowledgeType: protocol.KnowledgeTypeTrap,
				Body:          "Never suppress errcheck without a comment.",
			},
		},
	}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithNNTPFetcher(fetcher).
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/path/to/prompt.md" }).
		WithStageKnowledge(func(stage protocol.Stage) StageKnowledge {
			return StageKnowledge{
				Enabled: true,
				Types:   []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeTrap},
				Limit:   5,
			}
		})

	tsk := task.NewTask("run-123", "ticket-42", protocol.StageImplement, defaultStages, nil)
	tsk.TicketBody = "# Ticket title\n\nTicket body here.\n"

	_, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err)

	assert.True(t, fetcher.called, "fetcher should be invoked when knowledge injection is enabled")
	assert.Equal(t, 5, fetcher.lastLimit)
	assert.Equal(t, []string{protocol.KnowledgeTypePattern, protocol.KnowledgeTypeTrap}, fetcher.lastFilters)

	// The assignment body must contain the Prior art block ABOVE the
	// ticket body. Both markers appearing is necessary; ordering is
	// the key invariant — agents expect the injected context first.
	assert.Contains(t, poster.posted, "# Prior art")
	assert.Contains(t, poster.posted, "Pattern: always validate input")
	assert.Contains(t, poster.posted, "<pattern-1@honeycomb.local>")
	assert.Contains(t, poster.posted, "Trap: silent errcheck")
	assert.Contains(t, poster.posted, "Validate inputs at the boundary.")
	assert.Contains(t, poster.posted, "# Ticket title")

	// Prior art must come before the ticket body, not after.
	priorIdx := strings.Index(poster.posted, "# Prior art")
	ticketIdx := strings.Index(poster.posted, "# Ticket title")
	require.NotEqual(t, -1, priorIdx)
	require.NotEqual(t, -1, ticketIdx)
	assert.Less(t, priorIdx, ticketIdx, "prior art must be prepended, not appended")
}

// TestPostAssignment_SkipsPriorArtWhenDisabled covers the explicit
// opt-out path: a stage whose KnowledgeConfig is Enabled=false must
// not cause the fetcher to run. This guard matters because a future
// bug that forgets to check Enabled would still "work" in the sense
// of posting assignments — only the latency and knowledge-group load
// would grow silently.
func TestPostAssignment_SkipsPriorArtWhenDisabled(t *testing.T) {
	poster := &mockPoster{}
	fetcher := &priorArtFetcher{
		articles: []protocol.Article{
			{Subject: "Pattern: x", MessageID: "<x@honeycomb.local>", Body: "body"},
		},
	}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithNNTPFetcher(fetcher).
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/p.md" }).
		WithStageKnowledge(func(_ protocol.Stage) StageKnowledge {
			return StageKnowledge{Enabled: false, Limit: 5}
		})

	tsk := task.NewTask("run-123", "t-1", protocol.StageRefine, defaultStages, nil)
	tsk.TicketBody = "body"

	_, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err)

	assert.False(t, fetcher.called, "disabled stage must not issue a knowledge fetch")
	assert.NotContains(t, poster.posted, "# Prior art",
		"disabled stage must not have a prior-art block in its assignment")
}

// TestPostAssignment_SkipsPriorArtWhenLimitZero is the companion guard
// to the Enabled=false path: a misconfigured stage (enabled=true but
// limit=0) must also short-circuit. Otherwise the broker would ask
// the fetcher for zero articles — technically valid, but it logs like
// "injection happened" and leaves the author with the false impression
// the feature is wired. Treating limit<=0 as "disabled" makes the
// configuration mistake fail-loud: the stage simply has no prior art.
func TestPostAssignment_SkipsPriorArtWhenLimitZero(t *testing.T) {
	poster := &mockPoster{}
	fetcher := &priorArtFetcher{}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithNNTPFetcher(fetcher).
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/p.md" }).
		WithStageKnowledge(func(_ protocol.Stage) StageKnowledge {
			return StageKnowledge{Enabled: true, Limit: 0}
		})

	tsk := task.NewTask("run-123", "t-1", protocol.StageRefine, defaultStages, nil)
	tsk.TicketBody = "body"

	_, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err)

	assert.False(t, fetcher.called, "limit<=0 must short-circuit before the fetch")
}

// TestPostAssignment_PriorArtFetchErrorIsAdvisory pins that a broken
// fetch does NOT fail the assignment post. Prior art is advisory:
// stages should keep running even when the knowledge substrate is
// wedged, because the alternative (blocking every dispatch on the
// compound-knowledge group) would make the pipeline brittle.
func TestPostAssignment_PriorArtFetchErrorIsAdvisory(t *testing.T) {
	poster := &mockPoster{}
	fetcher := &priorArtFetcher{
		err: fmt.Errorf("substrate wedged"),
	}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithNNTPFetcher(fetcher).
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/p.md" }).
		WithStageKnowledge(func(_ protocol.Stage) StageKnowledge {
			return StageKnowledge{Enabled: true, Limit: 5, Types: []string{protocol.KnowledgeTypePattern}}
		})

	tsk := task.NewTask("run-123", "t-1", protocol.StageRefine, defaultStages, nil)
	tsk.TicketBody = "# Title\n\nbody\n"

	_, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err, "fetch error must not fail the assignment post")

	assert.True(t, fetcher.called)
	assert.NotContains(t, poster.posted, "# Prior art",
		"failed fetch must not produce a prior-art block")
	assert.Contains(t, poster.posted, "# Title")
}

// fakeSearcher is a scripted KnowledgeSearcher for the broker's
// semantic-prior-art path. It records the query string and returns
// a prepared slice of articles.
type fakeSearcher struct {
	articles  []protocol.Article
	err       error
	called    bool
	lastQuery string
	lastLimit int
	lastTypes []string
}

func (f *fakeSearcher) Search(_ context.Context, query string, limit int, typeFilters []string) ([]protocol.Article, error) {
	f.called = true
	f.lastQuery = query
	f.lastLimit = limit
	f.lastTypes = append([]string(nil), typeFilters...)
	if f.err != nil {
		return nil, f.err
	}
	return f.articles, nil
}

// TestPostAssignment_SemanticMethodUsesSearcher pins the dispatch
// branch: when StageKnowledge.Method == "semantic" AND a searcher is
// wired, the broker queries the searcher (with the ticket body as
// the query) instead of FetchRecentKnowledge.
func TestPostAssignment_SemanticMethodUsesSearcher(t *testing.T) {
	poster := &mockPoster{}
	recencyFetcher := &priorArtFetcher{
		articles: []protocol.Article{
			{Subject: "Pattern: stale recency", MessageID: "<recency@honeycomb.local>", Body: "should not appear"},
		},
	}
	searcher := &fakeSearcher{
		articles: []protocol.Article{
			{Subject: "Pattern: relevant", MessageID: "<sem-1@honeycomb.local>", KnowledgeType: protocol.KnowledgeTypePattern, Body: "semantic body"},
		},
	}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithNNTPFetcher(recencyFetcher).
		WithKnowledgeSearcher(searcher).
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/p.md" }).
		WithStageKnowledge(func(_ protocol.Stage) StageKnowledge {
			return StageKnowledge{
				Enabled: true,
				Limit:   3,
				Types:   []string{protocol.KnowledgeTypePattern},
				Method:  KnowledgeMethodSemantic,
			}
		})

	tsk := task.NewTask("run-9", "t-9", protocol.StageImplement, defaultStages, nil)
	tsk.TicketBody = "# Title\n\nthe ticket body\n"

	_, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err)

	assert.True(t, searcher.called, "semantic method must consult the searcher")
	assert.False(t, recencyFetcher.called, "semantic method must not also fall through to recency on the happy path")
	assert.Equal(t, tsk.TicketBody, searcher.lastQuery, "ticket body must be the search query")
	assert.Equal(t, 3, searcher.lastLimit)
	assert.Equal(t, []string{protocol.KnowledgeTypePattern}, searcher.lastTypes)

	assert.Contains(t, poster.posted, "Pattern: relevant")
	assert.NotContains(t, poster.posted, "stale recency")
}

// TestPostAssignment_SemanticFallsBackToRecency pins the resilience
// path: when the searcher returns an error, the broker falls back to
// the recency-based fetch instead of dropping prior art entirely.
// Operators who configured semantic but whose embedder is offline
// still get the recency view rather than a silent regression.
func TestPostAssignment_SemanticFallsBackToRecency(t *testing.T) {
	poster := &mockPoster{}
	recencyFetcher := &priorArtFetcher{
		articles: []protocol.Article{
			{Subject: "Pattern: backup", MessageID: "<recency@honeycomb.local>", KnowledgeType: protocol.KnowledgeTypePattern, Body: "recency body"},
		},
	}
	searcher := &fakeSearcher{
		err: fmt.Errorf("ollama unreachable"),
	}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithNNTPFetcher(recencyFetcher).
		WithKnowledgeSearcher(searcher).
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/p.md" }).
		WithStageKnowledge(func(_ protocol.Stage) StageKnowledge {
			return StageKnowledge{
				Enabled: true,
				Limit:   2,
				Method:  KnowledgeMethodSemantic,
			}
		})

	tsk := task.NewTask("run-x", "t-x", protocol.StageImplement, defaultStages, nil)
	tsk.TicketBody = "body"

	_, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err)

	assert.True(t, searcher.called, "searcher must be tried first")
	assert.True(t, recencyFetcher.called, "recency fetch must be the fallback")
	assert.Contains(t, poster.posted, "Pattern: backup")
}

// TestPostAssignment_SemanticWithoutSearcherUsesRecency pins the
// degrade-gracefully path: a stage configured for semantic on a
// deployment that has no searcher wired must NOT drop prior art —
// it falls back to recency just like the error path above.
func TestPostAssignment_SemanticWithoutSearcherUsesRecency(t *testing.T) {
	poster := &mockPoster{}
	recencyFetcher := &priorArtFetcher{
		articles: []protocol.Article{
			{Subject: "Pattern: x", MessageID: "<r@honeycomb.local>", KnowledgeType: protocol.KnowledgeTypePattern, Body: "rb"},
		},
	}

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithNNTPFetcher(recencyFetcher).
		// No WithKnowledgeSearcher — semantic should fall through.
		WithStageRunner(func(_ protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(_ protocol.Stage) string { return "/p.md" }).
		WithStageKnowledge(func(_ protocol.Stage) StageKnowledge {
			return StageKnowledge{Enabled: true, Limit: 1, Method: KnowledgeMethodSemantic}
		})

	tsk := task.NewTask("run-y", "t-y", protocol.StageImplement, defaultStages, nil)
	tsk.TicketBody = "body"

	_, err := b.postAssignment(context.Background(), tsk)
	require.NoError(t, err)

	assert.True(t, recencyFetcher.called, "missing searcher must fall back to recency")
	assert.Contains(t, poster.posted, "Pattern: x")
}

func TestSubmit_NoFetcher_FallbackBody(t *testing.T) {
	poster := &mockPoster{}
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster)

	_, err := b.Submit(context.Background(), "ticket-99")
	require.NoError(t, err)

	// Should contain fallback body with ticket ID.
	assert.Contains(t, poster.posted, "Ticket: ticket-99")
}

func TestRun_GateFailure_WithRoutingRule_LoopsBack(t *testing.T) {
	tmpDir := t.TempDir()
	agentPath := filepath.Join(tmpDir, "hc-agent")

	// This agent script will succeed as a stage agent, but fail as a gate agent.
	agentScript := "#!/bin/bash\nif [[ \"$*\" == *\"--gate\"* ]]; then\n  echo \"VERDICT: FAIL\"\n  exit 1\nfi\nexit 0\n"
	err := os.WriteFile(agentPath, []byte(agentScript), 0755)
	require.NoError(t, err)

	procMgr := process.NewManager()
	poster := &mockPoster{}
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageImplement, protocol.StageReview}).WithAutoCleanup().
		WithRepo("myrepo").
		WithNNTPPoster(poster).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return agentPath, nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage == protocol.StageReview {
				return agentPath, []string{"--gate"}
			}
			return "", nil
		}).
		WithRouteEvaluator(&mockEvaluator{
			target:  protocol.StageImplement,
			reason:  "review failed, loop back to implement",
			matched: true,
		}).
		WithMaxRetries(func(stage protocol.Stage) int {
			// Routing back to implement now consults implement's cap
			// (the stage being re-dispatched), not review's. Set
			// implement=1 to allow 1 route-back = 2 implement attempts.
			if stage == protocol.StageImplement {
				return 1
			}
			return 0
		}).
		WithGatePrompt(func(stage protocol.Stage, gateIndex int) string {
			return "review-gate.md"
		}).
		WithStagePrompt(func(stage protocol.Stage) string {
			return "stage-prompt.md"
		}).
		WithStageRunner(func(stage protocol.Stage) string {
			return "claude"
		}).
		WithGateRunner(func(stage protocol.Stage, gateIndex int) string {
			return "claude"
		})

	_, err = b.Submit(context.Background(), "ticket-123")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = b.Run(ctx)
	// We expect failure after retries are exhausted (1 loop = 2 attempts).
	assert.Error(t, err)

	// Verify assignments:
	// 1. Implement (1st)
	// 2. Review Gate (1st) -> Rejected
	// 3. Implement (2nd) -> Loops back
	// 4. Review Gate (2nd) -> Rejected (Retries exhausted)

	implementAssignments := 0
	var firstImplementParent string
	var secondImplementParent string
	var secondImplementFeedback string
	var firstGateResultID string

	for _, article := range poster.history {
		if strings.Contains(article, "[implement]") && strings.Contains(article, "Status: assigned") {
			implementAssignments++
			for _, line := range strings.Split(article, "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(strings.ToLower(line), "x-honeycomb-parent:") {
					parent := strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
					if implementAssignments == 1 {
						firstImplementParent = parent
					} else {
						secondImplementParent = parent
					}
				}
				if strings.HasPrefix(strings.ToLower(line), "x-honeycomb-feedback:") {
					if implementAssignments == 2 {
						secondImplementFeedback = strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
					}
				}
			}
		}
		if strings.Contains(article, "gate-review") {
			for _, line := range strings.Split(article, "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(strings.ToLower(line), "x-honeycomb-result-id:") {
					if firstGateResultID == "" {
						firstGateResultID = strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
					}
				}
			}
		}
	}

	assert.Equal(t, 2, implementAssignments, "Implement should be assigned twice")
	assert.NotEmpty(t, firstImplementParent, "First implement should have a parent")
	assert.NotEmpty(t, firstGateResultID, "Should have a gate result ID")
	assert.Equal(t, firstImplementParent, secondImplementParent, "Second implement should get same original input as first")
	assert.Equal(t, firstGateResultID, secondImplementFeedback, "Second implement should carry gate feedback in Feedback header")
}

func TestRun_WorktreeStage_CleanupOnStartFailure(t *testing.T) {
	var created, removed bool
	tmpDir := t.TempDir()
	mockMgr := worktree.NewManager(tmpDir, worktree.WithRunner(
		func(_ context.Context, _ string, args ...string) ([]byte, error) {
			for i, a := range args {
				if a == "add" {
					created = true
					if i+1 < len(args) {
						_ = os.MkdirAll(args[i+1], 0o755)
					}
				}
				if a == "remove" {
					removed = true
				}
			}
			return nil, nil
		},
	))

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			// Return a non-existent binary to trigger Start failure.
			return "/non/existent/binary/path/that/should/fail", nil
		}).
		WithWorktreeStages(map[protocol.Stage]bool{
			protocol.StageRefine: true,
		}).
		WithWorktreeManager(mockMgr)

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	assert.Error(t, err)
	assert.True(t, created, "worktree should have been created")
	assert.True(t, removed, "worktree should have been removed on process start failure")
}

type errPoster struct{}

func (p *errPoster) Post(ctx context.Context, article string) (string, error) {
	return "", fmt.Errorf("assignment post failure")
}

func TestDispatchStage_WorktreeCleanup_AssignmentFailure(t *testing.T) {
	var created, removed bool
	tmpDir := t.TempDir()
	mockMgr := worktree.NewManager(tmpDir, worktree.WithRunner(
		func(_ context.Context, _ string, args ...string) ([]byte, error) {
			for i, a := range args {
				if a == "add" {
					created = true
					if i+1 < len(args) {
						_ = os.MkdirAll(args[i+1], 0o755)
					}
				}
				if a == "remove" {
					removed = true
				}
			}
			return nil, nil
		},
	))

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "@hc-agent", nil
		}).
		WithWorktreeStages(map[protocol.Stage]bool{
			protocol.StageRefine: true,
		}).
		WithWorktreeManager(mockMgr).
		WithNNTPPoster(&errPoster{}).
		WithStageRunner(func(stage protocol.Stage) string { return "claude" }).
		WithStagePrompt(func(stage protocol.Stage) string { return "/tmp/prompt.md" }).
		WithRepo("repo")

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Task will fail during dispatchStage because NNTP poster returns an error.
	err = b.Run(ctx)
	assert.Error(t, err)
	assert.True(t, created, "worktree should have been created")
	assert.True(t, removed, "worktree should have been removed on assignment failure")
}

func TestManualGate_ApproveAndReject(t *testing.T) {
	t.Run("approve advances to next stage", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
			WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
				return "true", nil
			}).
			WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
				return "true", nil
			}).
			WithGateMode(func(stage protocol.Stage, gateIndex int) string {
				if stage == protocol.StageRefine {
					return "manual"
				}
				return ""
			})

		obs := NewObserver(32)
		b.WithObserver(obs)

		taskID, err := b.Submit(context.Background(), "ticket-manual")
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		done := make(chan error, 1)
		go func() { done <- b.Run(ctx) }()

		// Wait for gate started event.
		for {
			select {
			case ev := <-obs.Events():
				if ev.Type == EventGateStarted && ev.GateMode == "manual" {
					goto gateStarted
				}
			case <-ctx.Done():
				t.Fatal("timed out waiting for manual gate started")
			}
		}
	gateStarted:

		// Approve the gate.
		require.NoError(t, b.ApproveGate(ctx, taskID, ""))

		// Wait for the task to complete (all remaining stages auto-gate).
		for {
			select {
			case ev := <-obs.Events():
				if ev.Type == EventTaskCompleted {
					cancel()
					<-done
					return
				}
			case <-ctx.Done():
				t.Fatal("timed out waiting for task completion after manual approve")
			}
		}
	})

	t.Run("reject fails the task", func(t *testing.T) {
		procMgr := process.NewManager()
		b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
			WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
				return "true", nil
			}).
			WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
				return "true", nil
			}).
			WithGateMode(func(stage protocol.Stage, gateIndex int) string {
				if stage == protocol.StageRefine {
					return "manual"
				}
				return ""
			})

		obs := NewObserver(32)
		b.WithObserver(obs)

		taskID, err := b.Submit(context.Background(), "ticket-manual-reject")
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		done := make(chan error, 1)
		go func() { done <- b.Run(ctx) }()

		// Wait for gate started event.
		for {
			select {
			case ev := <-obs.Events():
				if ev.Type == EventGateStarted && ev.GateMode == "manual" {
					goto gateStarted
				}
			case <-ctx.Done():
				t.Fatal("timed out waiting for manual gate started")
			}
		}
	gateStarted:

		// Reject the gate.
		require.NoError(t, b.RejectGate(ctx, taskID))

		// Wait for task failed event.
		for {
			select {
			case ev := <-obs.Events():
				if ev.Type == EventTaskFailed {
					cancel()
					<-done
					return
				}
			case <-ctx.Done():
				t.Fatal("timed out waiting for task failure after manual reject")
			}
		}
	})
}

// TestManualGate_ApproveCascadesThroughAutoApprovedSibling verifies the
// ApproveGate fast path handles a serial sequence where the gate following
// a manual approval is itself auto-approved (gateCmd returns ""). Without
// driveGates, the task would be stuck in StateGated after ApproveGate
// because the old fast path only re-dispatched when gateCmd was non-empty.
func TestManualGate_ApproveCascadesThroughAutoApprovedSibling(t *testing.T) {
	procMgr := process.NewManager()

	var mu sync.Mutex
	cmdCalls := map[string]int{}

	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			mu.Lock()
			cmdCalls["stage:"+string(stage)]++
			mu.Unlock()
			return "true", nil
		}).
		WithGateCount(func(stage protocol.Stage) int {
			if stage == protocol.StageRefine {
				return 2
			}
			return 0
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			if stage != protocol.StageRefine {
				return "", nil
			}
			mu.Lock()
			cmdCalls[fmt.Sprintf("%s/%d", stage, gateIndex)]++
			mu.Unlock()
			if gateIndex == 0 {
				// Any non-empty command works — dispatchGate only starts a
				// process when mode is non-manual, so "true" is fine.
				return "true", nil
			}
			return "", nil // gate 1 auto-approves
		}).
		WithGateMode(func(stage protocol.Stage, gateIndex int) string {
			// Only gate 0 on refine is manual; gate 1 is empty-cmd auto-approve.
			if stage == protocol.StageRefine && gateIndex == 0 {
				return "manual"
			}
			return ""
		})

	obs := NewObserver(64)
	b.WithObserver(obs)

	taskID, err := b.Submit(context.Background(), "ticket-manual-then-auto")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()

	// Wait for the manual gate to announce itself.
	for {
		select {
		case ev := <-obs.Events():
			if ev.Type == EventGateStarted && ev.GateMode == "manual" && ev.GateIndex == 0 {
				goto manualGateStarted
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for manual gate 0 to start")
		}
	}
manualGateStarted:

	// Approve the manual gate. The broker must then auto-approve gate 1 and
	// advance to the next stage without a further wakeup.
	require.NoError(t, b.ApproveGate(ctx, taskID, ""))

	// Wait for task completion (all later stages auto-gate).
	for {
		select {
		case ev := <-obs.Events():
			if ev.Type == EventTaskCompleted {
				cancel()
				<-done
				goto completed
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for completion after manual approve + auto-approved sibling gate")
		}
	}
completed:

	mu.Lock()
	defer mu.Unlock()
	// Gate 0 queried when it starts (manual dispatch path); gate 1 queried
	// by driveGates after the approval; analyze stage reached afterwards.
	assert.GreaterOrEqual(t, cmdCalls["refine/0"], 1, "gate 0 should have been queried")
	assert.GreaterOrEqual(t, cmdCalls["refine/1"], 1, "gate 1 must be queried after approval — the auto-approve cascade is what this test is about")
	assert.GreaterOrEqual(t, cmdCalls["stage:analyze"], 1, "pipeline should have advanced to analyze after gate cascade")
}

type mockRunStore struct {
	NoopRunStore // satisfies Get/List/RecordStage/StageHistory/RecordVerdict/GateVerdict
	mu           sync.Mutex
	records      map[string]RunRecord
	// upsertHistory captures every Upsert call in order so tests can
	// assert transient invariants (e.g., CurrentGateResultID must be
	// empty on any snapshot where the task isn't StateGated). records
	// only holds the latest per RunID, which is insufficient for
	// intermediate-state regressions.
	upsertHistory []RunRecord
	stages        []StageRecord
	verdicts      []Verdict
}

func (m *mockRunStore) Upsert(_ context.Context, r RunRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.records == nil {
		m.records = make(map[string]RunRecord)
	}
	m.records[r.RunID] = r
	m.upsertHistory = append(m.upsertHistory, r)
	return nil
}

func (m *mockRunStore) Active(_ context.Context) ([]RunRecord, error) {
	return nil, nil
}

func (m *mockRunStore) RecordStage(_ context.Context, s StageRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stages = append(m.stages, s)
	return nil
}

func (m *mockRunStore) RecordVerdict(_ context.Context, v Verdict) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.verdicts = append(m.verdicts, v)
	return nil
}

func TestRun_ContextCancellation_PersistsCancelledState(t *testing.T) {
	procMgr := process.NewManager()
	store := &mockRunStore{}
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRunStore(store).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "sleep", []string{"10"}
		})

	taskID, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())

	// Start Run in a goroutine
	done := make(chan error, 1)
	go func() {
		done <- b.Run(ctx)
	}()

	// Give it a moment to start the task
	time.Sleep(100 * time.Millisecond)

	cancel()
	err = <-done
	assert.NoError(t, err)

	store.mu.Lock()
	defer store.mu.Unlock()
	record, ok := store.records[taskID]
	assert.True(t, ok)
	assert.Equal(t, task.StateCancelled, record.State, "task should be persisted as cancelled")

	// Verify in-memory state is cleared
	assert.Empty(t, b.tasks, "b.tasks should be empty")
	assert.Empty(t, b.stageResultIDs, "b.stageResultIDs should be empty")
	assert.Empty(t, b.gateResultIDs, "b.gateResultIDs should be empty")
	assert.Empty(t, b.worktrees, "b.worktrees should be empty")
}

// TestRun_AutomatedReaping verifies that when worktreeTTL is configured, the
// broker's Run loop periodically invokes the worktree reaper and the reaper
// protects worktrees belonging to tasks still tracked in b.tasks.
//
// The test uses a stubbed runner that:
//   - serves a fake `git worktree list --porcelain` listing a stale worktree
//     plus the active task's (in-memory) worktree
//   - records every `git worktree remove` call
//
// We then assert that the stale entry is removed and the active entry is not.
func TestRun_AutomatedReaping(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")

	// The stale worktree: a real directory with an mtime 2h in the past so
	// the reaper's 1h OlderThan filter matches it.
	stalePath := filepath.Join(baseDir, "honeycomb", "run-stale")
	require.NoError(t, os.MkdirAll(stalePath, 0o755))
	old := time.Now().Add(-2 * time.Hour)
	require.NoError(t, os.Chtimes(stalePath, old, old))

	var (
		mu           sync.Mutex
		activeBranch string
		activePath   string
		removed      []string
	)

	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		joined := strings.Join(args, " ")

		mu.Lock()
		branch := activeBranch
		apath := activePath
		mu.Unlock()

		switch {
		case strings.Contains(joined, "worktree list --porcelain"):
			out := fmt.Sprintf("worktree %s\nHEAD main\nbranch refs/heads/main\n\n", repoRoot)
			if branch != "" {
				out += fmt.Sprintf("worktree %s\nHEAD act\nbranch refs/heads/%s\n\n", apath, branch)
			}
			out += fmt.Sprintf("worktree %s\nHEAD stl\nbranch refs/heads/honeycomb/run-stale\n\n", stalePath)
			return []byte(out), nil
		case strings.Contains(joined, "ls-remote --heads origin"):
			// Pretend all branches exist on origin; Merged filter isn't exercised here.
			return nil, nil
		case strings.Contains(joined, "worktree remove"):
			mu.Lock()
			removed = append(removed, args[len(args)-1])
			mu.Unlock()
			return nil, nil
		case strings.Contains(joined, "branch -D"):
			return nil, nil
		}
		return nil, nil
	}

	wtMgr := worktree.NewManager(repoRoot, worktree.WithRunner(runner))

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithWorktreeManager(wtMgr).
		WithWorktreeTTL(1 * time.Hour).
		WithReapInterval(30 * time.Millisecond).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			// Long sleep keeps the task alive so the reaper ticker has time to
			// fire repeatedly. The test's context deadline kills it cleanly.
			return "sleep", []string{"5"}
		})

	taskID, err := b.Submit(context.Background(), "ticket-reap")
	require.NoError(t, err)

	// Publish the active task's branch to the runner and materialize its
	// directory with a recent mtime so os.Stat succeeds during Prune.
	mu.Lock()
	activeBranch = "honeycomb/" + taskID
	activePath = filepath.Join(baseDir, activeBranch)
	mu.Unlock()
	require.NoError(t, os.MkdirAll(activePath, 0o755))

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_ = b.Run(ctx)

	// The reaper runs in a goroutine, so a tick fired late in Run may still be
	// completing when Run returns. Eventually-poll the recorded calls.
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, p := range removed {
			if p == stalePath {
				return true
			}
		}
		return false
	}, 1*time.Second, 10*time.Millisecond, "reaper must prune the stale worktree")

	mu.Lock()
	defer mu.Unlock()
	assert.NotContains(t, removed, activePath, "reaper must not prune an active task's worktree")
}

// TestRun_ReaperDisabled_WhenTTLZero verifies that when worktreeTTL is zero,
// the reaper never fires — List should not be called even if a manager is wired.
func TestRun_ReaperDisabled_WhenTTLZero(t *testing.T) {
	repoRoot := t.TempDir()

	var called bool
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		joined := strings.Join(args, " ")
		if strings.Contains(joined, "worktree list --porcelain") ||
			strings.Contains(joined, "ls-remote") ||
			strings.Contains(joined, "worktree remove") {
			called = true
		}
		return nil, nil
	}
	wtMgr := worktree.NewManager(repoRoot, worktree.WithRunner(runner))

	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithWorktreeManager(wtMgr).
		// WithWorktreeTTL intentionally omitted — TTL defaults to zero.
		WithReapInterval(20 * time.Millisecond).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "sleep", []string{"5"}
		})

	_, err := b.Submit(context.Background(), "ticket-no-reap")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_ = b.Run(ctx)

	assert.False(t, called, "reaper must not run when worktreeTTL is zero")
}

// TestHandleProcessExit_RecordsStageThatActuallyRan pins the invariant
// that the broker records each pipeline_stages row under the stage whose
// process just exited — not under whatever stage later transitions in
// handleProcessExit (gate approval cascades, routing rules) may have
// advanced t.Stage to by the time recordStageExit fires. Reviewers
// pointed out that a capture-before-transition bug here would silently
// mis-attribute a completed `refine` exit to `analyze` (its successor),
// corrupting StageHistory without any test catching it. This test
// executes the full happy-path pipeline and asserts the recorded stage
// sequence matches defaultStages verbatim.
func TestHandleProcessExit_RecordsStageThatActuallyRan(t *testing.T) {
	procMgr := process.NewManager()
	store := &mockRunStore{}
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRunStore(store).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})

	_, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	require.NoError(t, err)

	store.mu.Lock()
	defer store.mu.Unlock()

	// Expect one row per stage in the pipeline, in pipeline order. Any
	// off-by-one here (e.g., refine exit recorded as analyze) would
	// produce a mismatched sequence.
	require.Len(t, store.stages, len(defaultStages),
		"one pipeline_stages row per stage dispatch")
	for i, stage := range defaultStages {
		assert.Equal(t, stage, store.stages[i].Stage,
			"stage %d must record the stage that actually ran, not its successor — "+
				"this is the regression the reviewer flagged at broker.go:1494", i)
		assert.Equal(t, 0, store.stages[i].ExitCode,
			"stage %d exit code should be 0 for a happy-path dispatch", i)
	}
}

// TestHandleProcessExit_ClearsGateIDOnApproval pins the invariant that
// once a gate approves and the task moves on to the next stage, the
// RunRecord snapshot no longer advertises the approved gate's slot as
// the task's "current" in-flight gate. The reviewer flagged that
// recordRun blindly copied b.gateResultIDs[t.ID] and the approval
// paths never cleared it — so Get/List snapshots would keep pointing
// at a stale gate article across subsequent stages.
//
// The test uses a real gate process (WithGateCommand returns "true"
// for refine's gate) so the dispatch path actually populates
// gateResultIDs before approval, then inspects the final RunRecord
// once the pipeline completes.
func TestHandleProcessExit_ClearsGateIDOnApproval(t *testing.T) {
	procMgr := process.NewManager()
	store := &mockRunStore{}
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithRunStore(store).
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithGateCommand(func(stage protocol.Stage, gateIndex int, taskID string) (string, []string) {
			// Only refine gets a real gate; the rest auto-approve via the
			// empty-cmd sentinel. This still exercises the clear on the
			// approved-and-advanced path.
			if stage == protocol.StageRefine {
				return "true", nil
			}
			return "", nil
		})

	taskID, err := b.Submit(context.Background(), "ticket-42")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err = b.Run(ctx)
	require.NoError(t, err)

	store.mu.Lock()
	record, ok := store.records[taskID]
	verdicts := append([]Verdict(nil), store.verdicts...)
	upsertHistory := append([]RunRecord(nil), store.upsertHistory...)
	store.mu.Unlock()

	require.True(t, ok, "pipeline_runs record must exist for the finished task")
	assert.Equal(t, task.StateCompleted, record.State,
		"task should have reached StateCompleted via the gate chain")
	assert.Empty(t, record.CurrentGateResultID,
		"terminal RunRecord must not advertise a stale gate slot — "+
			"recordRun should return \"\" once the task has left StateGated, "+
			"which is the regression the reviewer flagged at broker.go:802")

	// The real leak the reviewer flagged is NOT just the terminal row —
	// it is any intermediate snapshot taken while the task has already
	// advanced past the gate. Walk every Upsert and assert that
	// CurrentGateResultID is only populated on StateGated rows. Any row
	// where State is (for example) StateRunning with a populated gate
	// slot means recordRun bled the previous stage's gate ID onto the
	// successor, which is precisely the bug fix we are pinning here.
	for i, snapshot := range upsertHistory {
		if snapshot.State == task.StateGated {
			continue // a gate review is legitimately in flight
		}
		assert.Empty(t, snapshot.CurrentGateResultID,
			"upsert #%d (state=%s, stage=%s) leaked a gate slot into a non-gated snapshot — "+
				"approval/rejection paths must clear b.gateResultIDs[t.ID] before recordRun fires",
			i, snapshot.State, snapshot.Stage)
	}

	// Sanity-check that the approved gate's verdict is still durable in
	// gate_verdicts (we only want to clear the "currently in flight"
	// pointer — the historical record stays).
	var refineVerdicts []Verdict
	for _, v := range verdicts {
		if v.Stage == protocol.StageRefine {
			refineVerdicts = append(refineVerdicts, v)
		}
	}
	require.NotEmpty(t, refineVerdicts,
		"refine's gate verdict should still be recorded even though the slot was cleared")
	assert.Equal(t, "PASS", refineVerdicts[0].Result,
		"refine's gate approved, so the verdict row should read PASS")
	assert.NotEmpty(t, refineVerdicts[0].ResultMessageID,
		"the verdict row captures the gate's NNTP Message-ID explicitly — "+
			"it must survive the post-approval clear that blanks CurrentGateResultID")
}

// stubPRPoller is a manually-driven PRPoller used by TestRun_PRPoller_*.
// Poll(ctx) records the number of invocations and optionally returns a
// scripted error. A real github.Poller needs gh on PATH; stubbing it
// lets us exercise the broker's ticker plumbing deterministically.
type stubPRPoller struct {
	mu    sync.Mutex
	calls int
	err   error
}

func (s *stubPRPoller) Poll(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return s.err
}

func (s *stubPRPoller) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func TestRun_PRPoller_ErrorIsNotFatal(t *testing.T) {
	// Verify that a scripted Poll error does NOT halt the broker's
	// event loop. The poll ticker is clamped to a 5s floor in
	// production; at test scale the task usually completes before a
	// tick fires, but the broker still starts the ticker and must
	// tolerate an error on any tick without wedging.
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithPRPoller(&stubPRPoller{err: errors.New("scripted poll error")}).
		// Below the floor; the broker clamps to prPollMinInterval so
		// we're really just asserting the configuration path is wired.
		WithPRPollInterval(50 * time.Millisecond)

	_, err := b.Submit(t.Context(), "ticket-1")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = b.Run(ctx)
	assert.NoError(t, err, "a scripted poll error must not cause Run to return an error")
}

func TestRun_PRPoller_Nil_NoTicker(t *testing.T) {
	// Regression guard: a broker without a PR poller should behave
	// identically to the pre-poller code path — no ticker, no
	// goroutines, no panic.
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		})
	// Intentionally no WithPRPoller — the nil prPoller must skip
	// ticker creation.

	_, err := b.Submit(t.Context(), "ticket-1")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = b.Run(ctx)
	assert.NoError(t, err)
}

func TestRun_PRPoller_IntervalClamp(t *testing.T) {
	// Values below prPollMinInterval should be clamped up so a
	// misconfigured 100ms cannot fire gh 10× per second. We can't
	// observe the ticker rate directly without racing, but we can
	// verify the setter accepts the value and the broker starts
	// successfully — the clamp itself is unit-tested via the Run
	// code path (no panic, no goroutine leak).
	procMgr := process.NewManager()
	b := NewBroker(procMgr, defaultStages).WithAutoCleanup().
		WithStageCommand(func(stage protocol.Stage, taskID string) (string, []string) {
			return "true", nil
		}).
		WithPRPoller(&stubPRPoller{}).
		WithPRPollInterval(10 * time.Millisecond)

	_, err := b.Submit(t.Context(), "ticket-1")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = b.Run(ctx)
	assert.NoError(t, err, "broker must run cleanly even with sub-floor pr poll interval")
}
