package main

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/config"
)

func testConfig(t *testing.T) *config.Config {
	t.Helper()
	return &config.Config{DataDir: t.TempDir()}
}

func TestIsSubstrateRunning_NoLockFile(t *testing.T) {
	cfg := testConfig(t)
	assert.False(t, isSubstrateRunning(cfg), "should report not running when lock file doesn't exist")
}

func TestIsSubstrateRunning_LockHeld(t *testing.T) {
	cfg := testConfig(t)

	// Simulate hc up holding the lock.
	lockFile, err := acquireLock(cfg)
	require.NoError(t, err)
	defer lockFile.Close() //nolint:errcheck

	assert.True(t, isSubstrateRunning(cfg), "should report running when lock is held")
}

func TestIsSubstrateRunning_LockReleased(t *testing.T) {
	cfg := testConfig(t)

	// Acquire and release — simulates hc up exiting.
	lockFile, err := acquireLock(cfg)
	require.NoError(t, err)
	lockFile.Close() //nolint:errcheck

	assert.False(t, isSubstrateRunning(cfg), "should report not running after lock is released")
}

func TestAcquireLock_PreventsDoubleAcquire(t *testing.T) {
	cfg := testConfig(t)

	first, err := acquireLock(cfg)
	require.NoError(t, err)
	defer first.Close() //nolint:errcheck

	_, err = acquireLock(cfg)
	assert.Error(t, err, "second acquire should fail while first holds the lock")
	assert.Contains(t, err.Error(), "already running")
}

func TestCmdDown_StalePidFile(t *testing.T) {
	cfg := testConfig(t)

	// Write a PID file with no lock held — simulates a crash.
	pidPath := filepath.Join(cfg.DataDir, "honeycomb.pid")
	require.NoError(t, os.WriteFile(pidPath, []byte(strconv.Itoa(os.Getpid())), 0600))

	// Create the lock file but don't hold it.
	lockFile := lockPath(cfg)
	f, err := os.Create(lockFile)
	require.NoError(t, err)
	f.Close() //nolint:errcheck

	// isSubstrateRunning should return false — lock is not held.
	assert.False(t, isSubstrateRunning(cfg), "should detect stale PID file")
}

// TestWaitForSubstrateExit_ReturnsImmediatelyWhenNotRunning pins the
// fast-path of the hc down wait loop: an already-stopped daemon must
// not block the CLI for the full budget. Regression guard for the
// naive implementation that would sleep once before checking.
func TestWaitForSubstrateExit_ReturnsImmediatelyWhenNotRunning(t *testing.T) {
	cfg := testConfig(t)
	start := time.Now()
	assert.True(t, waitForSubstrateExit(cfg, 5*time.Second),
		"must return true when the daemon has already exited")
	assert.Less(t, time.Since(start), 100*time.Millisecond,
		"fast path must return before the first poll interval elapses")
}

// TestWaitForSubstrateExit_TimesOutWhenLockHeld covers the case
// where the daemon is genuinely wedged: the lock stays held past the
// budget, and the caller must get a false return so it can warn
// the operator. The budget here is deliberately tiny so the test
// stays fast.
func TestWaitForSubstrateExit_TimesOutWhenLockHeld(t *testing.T) {
	cfg := testConfig(t)

	lockFile, err := acquireLock(cfg)
	require.NoError(t, err)
	defer lockFile.Close() //nolint:errcheck

	start := time.Now()
	result := waitForSubstrateExit(cfg, 300*time.Millisecond)
	elapsed := time.Since(start)

	assert.False(t, result, "must return false when lock stays held past budget")
	assert.GreaterOrEqual(t, elapsed, 300*time.Millisecond,
		"wait loop must honour the full budget before giving up")
	// The wait must NOT overshoot by much — ~100ms poll interval plus
	// scheduling slop should be more than enough headroom on any
	// reasonable CI runner.
	assert.Less(t, elapsed, 2*time.Second,
		"wait loop must not overshoot the budget by more than the poll interval")
}

// TestWaitForSubstrateExit_DetectsLockReleaseMidWait models the
// happy-path shutdown: the daemon holds the lock briefly, releases
// it, and waitForSubstrateExit returns true before the budget
// elapses. Exercises the poll loop's ability to notice mid-wait.
func TestWaitForSubstrateExit_DetectsLockReleaseMidWait(t *testing.T) {
	cfg := testConfig(t)

	lockFile, err := acquireLock(cfg)
	require.NoError(t, err)

	// Release the lock after ~250ms — enough for at least one poll
	// interval miss so the loop actually has to iterate.
	go func() {
		time.Sleep(250 * time.Millisecond)
		lockFile.Close() //nolint:errcheck
	}()

	start := time.Now()
	result := waitForSubstrateExit(cfg, 5*time.Second)
	elapsed := time.Since(start)

	assert.True(t, result, "must return true when the daemon releases the lock mid-wait")
	assert.GreaterOrEqual(t, elapsed, 250*time.Millisecond,
		"wait must span at least the lock-held window")
	assert.Less(t, elapsed, 2*time.Second,
		"wait must return promptly after the lock releases")
}
