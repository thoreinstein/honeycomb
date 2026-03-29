package main

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/theappiary/honeycomb/internal/config"
)

func TestParseFlags(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		wantJSON    bool
		wantVerbose bool
		wantArgs    []string
	}{
		{"no flags", []string{"hc", "up"}, false, false, []string{"hc", "up"}},
		{"json flag", []string{"hc", "--json", "up"}, true, false, []string{"hc", "up"}},
		{"verbose flag", []string{"hc", "-v", "up"}, false, true, []string{"hc", "up"}},
		{"long verbose", []string{"hc", "--verbose", "up"}, false, true, []string{"hc", "up"}},
		{"both flags", []string{"hc", "--json", "-v", "status"}, true, true, []string{"hc", "status"}},
		{"flags after cmd ignored", []string{"hc", "run", "--json", "ticket-1"}, false, false, []string{"hc", "run", "--json", "ticket-1"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotJSON, gotVerbose, gotArgs := parseFlags(tt.args)
			assert.Equal(t, tt.wantJSON, gotJSON)
			assert.Equal(t, tt.wantVerbose, gotVerbose)
			assert.Equal(t, tt.wantArgs, gotArgs)
		})
	}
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
