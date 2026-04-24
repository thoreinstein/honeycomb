package broker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/theappiary/honeycomb/internal/broker/process"
	"github.com/theappiary/honeycomb/internal/protocol"
)

// TestBroker_DaemonMode_StaysRunningWithNoTasks is the unit-level
// regression guard for the daemonization core: Run() must NOT exit
// when the task map is empty if WithDaemonMode was called. Without
// this, the daemon would return from Run as soon as it booted (no
// RUN_REQUEST has arrived yet), tear down the substrate, and never
// get a chance to serve its first client. This test starts Run on an
// empty broker in daemon mode, waits briefly to prove it stays
// blocked, then cancels the ctx to unwind.
func TestBroker_DaemonMode_StaysRunningWithNoTasks(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithDaemonMode()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		runDone <- b.Run(ctx)
	}()

	// Give Run a beat to enter its loop and confirm it has not
	// exited. 150ms is generous: Run's first iteration completes in
	// microseconds, so any exit-on-empty bug would fire well within
	// this window.
	select {
	case err := <-runDone:
		t.Fatalf("Run exited prematurely in daemon mode: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	// Cancel and assert Run returns cleanly. In daemon mode the
	// ctx.Done branch still drives the shutdown path, so the exit
	// should follow the same timing as foreground.
	cancel()
	select {
	case err := <-runDone:
		// Expect ctx.Canceled or a StopAll error; both are acceptable
		// "shutdown requested" outcomes.
		if err != nil {
			assert.NotContains(t, err.Error(), "task(s) failed",
				"shutdown on an empty daemon must not report task failures")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within 2s of cancellation")
	}
}

// TestBroker_ForegroundMode_ExitsOnEmpty is the negative control for
// the daemon test: without WithDaemonMode, Run() retains its original
// exit-on-drain contract so foreground `hc run --foreground` scripts
// can treat the command's return code as a pipeline outcome. A
// regression that made daemon behaviour the default would break every
// CLI invocation that depended on the exit happening.
func TestBroker_ForegroundMode_ExitsOnEmpty(t *testing.T) {
	procMgr := process.NewManager()
	b := NewBroker(procMgr, []protocol.Stage{protocol.StageRefine}).
		WithAutoCleanup() // avoid the safety-net warning in Run

	runDone := make(chan error, 1)
	go func() {
		runDone <- b.Run(t.Context())
	}()

	// No tasks submitted — Run must return ~immediately.
	select {
	case err := <-runDone:
		require.NoError(t, err, "empty foreground Run must return nil")
	case <-time.After(500 * time.Millisecond):
		t.Fatal("foreground Run blocked on empty task list; daemon mode may have leaked into the default")
	}
}
