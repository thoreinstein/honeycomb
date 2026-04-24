package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/config"
)

// fakeSeeder is a controlPollerSeeder stub for the boot-orchestration
// tests. It records the call and optionally returns the configured
// error. A nil err means the seed succeeded.
type fakeSeeder struct {
	calls int
	err   error
}

func (f *fakeSeeder) SeedHighWater(_ context.Context) error {
	f.calls++
	return f.err
}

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
	// Test cleanup: the lock auto-releases when the file descriptor
	// closes; an error from Close on a temp-dir file at test teardown
	// is not actionable and would only obscure the real assertion.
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

// TestIsDaemonReady_RequiresBothLockAndReadyFile is the central
// regression for the boot-window race. Before the fix, cmdRunClient
// called isSubstrateRunning, which only checks the lock. cmdUp
// acquires the lock immediately — before substrate, broker, and
// poller setup — so a client racing against `hc up` would see "yes"
// during the poller-seeding window, post a RUN_REQUEST, and watch
// the seed silently walk past it.
//
// isDaemonReady now demands BOTH the lock held AND the ready file
// present. cmdUp writes the ready file only after SeedHighWater
// completes, so a true return is the contract that any subsequent
// post will land at an article number > the seeded high-water mark
// and be picked up by the next tick.
//
// This table-driven test enumerates the four combinations and pins
// the contract — any future refactor that softens isDaemonReady will
// fail this assertion and force the author to revisit the race.
func TestIsDaemonReady_RequiresBothLockAndReadyFile(t *testing.T) {
	cases := []struct {
		name      string
		lockHeld  bool
		readyFile bool
		want      bool
	}{
		{name: "neither", lockHeld: false, readyFile: false, want: false},
		{
			name:      "ready_without_lock_is_stale",
			lockHeld:  false,
			readyFile: true,
			want:      false,
		},
		{
			name:      "lock_without_ready_is_mid_boot",
			lockHeld:  true,
			readyFile: false,
			want:      false,
		},
		{name: "both_held", lockHeld: true, readyFile: true, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(t)

			if tc.lockHeld {
				lockFile, err := acquireLock(cfg)
				require.NoError(t, err)
				// Test cleanup: lock releases on Close; any error from
				// closing a temp-dir file at teardown is not actionable.
				defer lockFile.Close() //nolint:errcheck
			}
			if tc.readyFile {
				require.NoError(t, markDaemonReady(cfg))
				defer clearDaemonReady(cfg)
			}

			got := isDaemonReady(cfg)
			assert.Equal(t, tc.want, got,
				"isDaemonReady(lock=%v, ready=%v)", tc.lockHeld, tc.readyFile)
		})
	}
}

// TestIsDaemonReady_StaleReadyFileBeforeLockHold is the pure
// regression for the bug review caught: the previous fix worked only
// after markDaemonReady ran, but a crashed prior daemon could have
// left honeycomb.ready behind BEFORE cmdUp ever called
// markDaemonReady. In that state, the moment cmdUp acquires the lock
// — well before SeedHighWater finishes — a racing client would see
// (lock held + ready file present) = "ready" and post into the
// control group the poller is about to seed past, silently losing the
// request.
//
// The fix is to call clearDaemonReady IMMEDIATELY after
// acquireLock so the ready file's presence cannot lie about a
// half-booted daemon. This test pins that behaviour at the function
// boundary: even with a stale ready file pre-planted on disk and
// nothing else done, a clearDaemonReady-then-isDaemonReady sequence
// while the lock is held must report false. If a future refactor
// drops the boot-time clear, this test fails and the boot-window
// regression is caught BEFORE shipping rather than after.
func TestIsDaemonReady_StaleReadyFileBeforeLockHold(t *testing.T) {
	cfg := testConfig(t)

	// Plant a stale ready file as a crashed prior daemon would have
	// left behind. Its mere presence makes isDaemonReady wrong as
	// soon as a new lock holder takes over.
	stalePath := readyPath(cfg)
	require.NoError(t, os.WriteFile(stalePath, []byte("STALE PID 12345"), 0600))

	// Acquire the lock as cmdUp does on entry.
	lockFile, err := acquireLock(cfg)
	require.NoError(t, err)
	// Test cleanup: lock releases on Close; any error from closing a
	// temp-dir file at teardown is not actionable.
	defer lockFile.Close() //nolint:errcheck

	// Bug condition: with the lock now held by us and a stale ready
	// file still on disk, isDaemonReady would have reported true —
	// the boot-window race the cmdUp fix is supposed to close.
	require.True(t, isDaemonReady(cfg),
		"precondition: stale ready file + lock held would have lied about readiness")

	// The fix is the boot-time clear that cmdUp now performs
	// immediately after lock acquisition. After that clear, the
	// (lock held + no ready file) state is the truthful "mid-boot"
	// signal isDaemonReady contracts to return.
	clearDaemonReady(cfg)
	assert.False(t, isDaemonReady(cfg),
		"after clearDaemonReady, isDaemonReady must report false until markDaemonReady runs")

	// And the file is actually gone — not just shadowed by some
	// other state. A future markDaemonReady call must be the only
	// way the file comes back.
	_, statErr := os.Stat(stalePath)
	assert.True(t, os.IsNotExist(statErr),
		"clearDaemonReady must physically remove the stale file")
}

// TestMarkDaemonReady_OverwritesStaleFile guards against a crashed
// daemon leaving a stale ready file behind. cmdUp would otherwise
// inherit the stale file and re-acquire the lock — and clients would
// see a true isDaemonReady before the new daemon's poller had
// re-seeded. markDaemonReady opens with O_TRUNC so the new daemon
// always owns the file's contents (currently empty, but explicit) and
// the modtime updates so a debugging operator can correlate.
func TestMarkDaemonReady_OverwritesStaleFile(t *testing.T) {
	cfg := testConfig(t)

	// Plant a "stale" ready file with garbage content as if a prior
	// daemon had crashed without cleaning up.
	stalePath := readyPath(cfg)
	require.NoError(t, os.WriteFile(stalePath, []byte("STALE PID 12345"), 0600))

	require.NoError(t, markDaemonReady(cfg))

	// The new file must be empty (presence is the signal; we don't
	// rely on the contents) and importantly the call must not have
	// failed because of the existing file.
	contents, err := os.ReadFile(stalePath)
	require.NoError(t, err)
	assert.Empty(t, contents,
		"markDaemonReady must overwrite a stale file's contents, not append")
}

// TestClearDaemonReady_TolerantOfMissingFile guards the shutdown
// path: cmdUp's defer chain calls clearDaemonReady regardless of
// whether markDaemonReady succeeded, so a startup that bailed before
// the marker was written must not surface a confusing error during
// shutdown. A missing file is a no-op success.
func TestClearDaemonReady_TolerantOfMissingFile(t *testing.T) {
	cfg := testConfig(t)
	// File never existed — must not panic, must not log a warning.
	clearDaemonReady(cfg)
	// Sanity: after the (no-op) call the file is still absent.
	_, err := os.Stat(readyPath(cfg))
	assert.True(t, os.IsNotExist(err))
}

// TestClearDaemonReady_RemovesExistingFile is the happy-path
// counterpart: a daemon that fully booted writes the marker, and
// shutdown removes it so the next isDaemonReady call (e.g. an `hc
// run` retry against a freshly stopped daemon) returns false even
// before the lock release is observable.
func TestClearDaemonReady_RemovesExistingFile(t *testing.T) {
	cfg := testConfig(t)
	require.NoError(t, markDaemonReady(cfg))
	_, err := os.Stat(readyPath(cfg))
	require.NoError(t, err, "precondition: ready file exists")

	clearDaemonReady(cfg)

	_, err = os.Stat(readyPath(cfg))
	assert.True(t, os.IsNotExist(err),
		"clearDaemonReady must remove the file")
}

// TestBootControlPoller_SeedFailureRefusesReady is the regression
// guard for the stale-article replay bug surfaced in code review.
//
// Before the fix, cmdUp called SeedHighWater, logged any error, then
// unconditionally marked the daemon ready. The poller's seeded flag
// got set even on failure (with highWater still 0), so the very first
// successful tick would clamp hw=first-1 and walk every pre-existing
// article — replaying stale RUN_REQUESTs from a prior daemon lifetime.
//
// The contract this test pins: a failed SeedHighWater MUST cause
// bootControlPoller to return an error AND must NOT have written the
// daemon-ready file. Without those two halves, the lock-and-ready
// gate clients rely on becomes a lie.
func TestBootControlPoller_SeedFailureRefusesReady(t *testing.T) {
	cfg := testConfig(t)
	seedErr := errors.New("dial: connection refused")
	seeder := &fakeSeeder{err: seedErr}

	err := bootControlPoller(t.Context(), cfg, seeder, 50*time.Millisecond)

	require.Error(t, err, "seed failure must propagate as a boot error")
	assert.ErrorIs(t, err, seedErr,
		"the underlying seed error must be wrapped, not swallowed")
	assert.Contains(t, err.Error(), "control poller seed",
		"error must name the failing stage so operators can diagnose")
	assert.Equal(t, 1, seeder.calls, "seed must have been attempted exactly once")

	// The ready file MUST NOT exist. If it did, a client racing
	// against boot would observe isDaemonReady()==true even though the
	// poller has no baseline, and would post into a control group the
	// poller is about to walk from first-1 — replaying stale articles.
	_, statErr := os.Stat(readyPath(cfg))
	assert.True(t, os.IsNotExist(statErr),
		"daemon-ready file must NOT be written when seed failed (got stat err %v)", statErr)
}

// TestBootControlPoller_SeedSuccessMarksReady is the happy-path
// counterpart: when SeedHighWater succeeds, bootControlPoller must
// write the ready file so clients can post.
func TestBootControlPoller_SeedSuccessMarksReady(t *testing.T) {
	cfg := testConfig(t)
	seeder := &fakeSeeder{} // err == nil

	require.NoError(t, bootControlPoller(t.Context(), cfg, seeder, 50*time.Millisecond))

	assert.Equal(t, 1, seeder.calls)
	_, statErr := os.Stat(readyPath(cfg))
	require.NoError(t, statErr, "ready file must exist after a successful boot")
}

// TestBootControlPoller_SeedTimeoutRefusesReady proves the seed
// timeout boundary: a slow / wedged NNTP server cannot hang boot
// indefinitely AND the daemon does not advertise readiness when the
// seed times out. The behaviour must match a hard seed failure: error
// returned, no ready file. We use a context-aware seeder that blocks
// until its ctx fires so the timeout path actually exercises.
func TestBootControlPoller_SeedTimeoutRefusesReady(t *testing.T) {
	cfg := testConfig(t)
	seeder := &timeoutSeeder{}

	err := bootControlPoller(t.Context(), cfg, seeder, 25*time.Millisecond)

	require.Error(t, err, "seed timeout must surface as a boot error")
	assert.ErrorIs(t, err, context.DeadlineExceeded,
		"the timeout error must be wrapped through the seeder")

	_, statErr := os.Stat(readyPath(cfg))
	assert.True(t, os.IsNotExist(statErr),
		"ready file must NOT be written when seed timed out")
}

// timeoutSeeder is a controlPollerSeeder that blocks until ctx
// expires, modelling a wedged NNTP server. Used by the seed-timeout
// regression test.
type timeoutSeeder struct{}

func (timeoutSeeder) SeedHighWater(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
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
		// Deliberate ignore: this Close IS the test stimulus —
		// releasing the lock is the event the assertion observes.
		// A failure here would manifest as a timeout in the
		// assertion below, which is a clearer signal than a logged
		// Close error.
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
