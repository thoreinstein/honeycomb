package process

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewManager(t *testing.T) {
	mgr := NewManager()
	assert.NotNil(t, mgr)
	assert.Empty(t, mgr.Running())
}

func TestStart_AndExitEvent(t *testing.T) {
	mgr := NewManager()

	err := mgr.Start(t.Context(), "echo-test", nil, ".", "echo", "hello")
	require.NoError(t, err)

	select {
	case event := <-mgr.Events():
		assert.Equal(t, "echo-test", event.Name)
		assert.Equal(t, 0, event.ExitCode)
		assert.NoError(t, event.Err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for exit event")
	}
}

func TestStart_FailedProcess(t *testing.T) {
	mgr := NewManager()

	err := mgr.Start(t.Context(), "fail-test", nil, ".", "false")
	require.NoError(t, err)

	select {
	case event := <-mgr.Events():
		assert.Equal(t, "fail-test", event.Name)
		assert.NotEqual(t, 0, event.ExitCode)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for exit event")
	}
}

func TestStart_BadBinary(t *testing.T) {
	mgr := NewManager()

	err := mgr.Start(t.Context(), "bad", nil, ".", "nonexistent-binary-xyz")
	assert.Error(t, err)
}

func TestStart_DuplicateName(t *testing.T) {
	mgr := NewManager()

	err := mgr.Start(t.Context(), "sleeper", nil, ".", "sleep", "60")
	require.NoError(t, err)

	err = mgr.Start(t.Context(), "sleeper", nil, ".", "echo", "hi")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "already running")

	require.NoError(t, mgr.Stop("sleeper"))
}

func TestRunning(t *testing.T) {
	mgr := NewManager()

	require.NoError(t, mgr.Start(t.Context(), "s1", nil, ".", "sleep", "60"))
	require.NoError(t, mgr.Start(t.Context(), "s2", nil, ".", "sleep", "60"))

	running := mgr.Running()
	assert.Len(t, running, 2)
	assert.Contains(t, running, "s1")
	assert.Contains(t, running, "s2")

	require.NoError(t, mgr.StopAll())
}

func TestStop(t *testing.T) {
	mgr := NewManager()

	require.NoError(t, mgr.Start(t.Context(), "sleeper", nil, ".", "sleep", "60"))

	err := mgr.Stop("sleeper")
	require.NoError(t, err)

	select {
	case event := <-mgr.Events():
		assert.Equal(t, "sleeper", event.Name)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for exit event after stop")
	}

	assert.Empty(t, mgr.Running())
}

func TestStop_UnknownProcess(t *testing.T) {
	mgr := NewManager()
	err := mgr.Stop("nonexistent")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestStopAll(t *testing.T) {
	mgr := NewManager()

	require.NoError(t, mgr.Start(t.Context(), "s1", nil, ".", "sleep", "60"))
	require.NoError(t, mgr.Start(t.Context(), "s2", nil, ".", "sleep", "60"))
	assert.Len(t, mgr.Running(), 2)

	err := mgr.StopAll()
	require.NoError(t, err)

	for i := 0; i < 2; i++ {
		select {
		case <-mgr.Events():
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for exit event %d", i+1)
		}
	}

	assert.Empty(t, mgr.Running())
}

func TestStatus_Running(t *testing.T) {
	mgr := NewManager()

	require.NoError(t, mgr.Start(t.Context(), "sleeper", nil, ".", "sleep", "60"))

	status, err := mgr.Status("sleeper")
	require.NoError(t, err)
	assert.Equal(t, "sleeper", status.Name)
	assert.True(t, status.Running)
	assert.Greater(t, status.PID, 0)

	require.NoError(t, mgr.Stop("sleeper"))
}

func TestStatus_UnknownProcess(t *testing.T) {
	mgr := NewManager()
	_, err := mgr.Status("nonexistent")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestStopAll_ToleratesAlreadyExited(t *testing.T) {
	mgr := NewManager()

	// Start a short-lived process that will exit on its own.
	require.NoError(t, mgr.Start(t.Context(), "quick", nil, ".", "true"))

	// Wait for it to exit.
	select {
	case <-mgr.Events():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for exit")
	}

	// Start a long-lived process.
	require.NoError(t, mgr.Start(t.Context(), "sleeper", nil, ".", "sleep", "60"))

	// StopAll should succeed even though "quick" already exited.
	err := mgr.StopAll()
	assert.NoError(t, err)
}

func TestStart_ContextCancellation_StopsProcess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	mgr := NewManager()

	require.NoError(t, mgr.Start(ctx, "sleeper", nil, ".", "sleep", "60"))
	assert.Len(t, mgr.Running(), 1)

	// Cancel the context — should trigger graceful stop.
	cancel()

	select {
	case event := <-mgr.Events():
		assert.Equal(t, "sleeper", event.Name)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for context-cancelled exit event")
	}

	assert.Empty(t, mgr.Running())
}

func TestExitCode_Success(t *testing.T) {
	mgr := NewManager()

	require.NoError(t, mgr.Start(t.Context(), "true-test", nil, ".", "true"))

	select {
	case event := <-mgr.Events():
		assert.Equal(t, 0, event.ExitCode)
		assert.NoError(t, event.Err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
	}
}

func TestExitCode_Failure(t *testing.T) {
	mgr := NewManager()

	require.NoError(t, mgr.Start(t.Context(), "false-test", nil, ".", "false"))

	select {
	case event := <-mgr.Events():
		assert.Equal(t, 1, event.ExitCode)
		assert.Error(t, event.Err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
	}
}

func TestStart_WithEnv(t *testing.T) {
	mgr := NewManager()

	// Use sh -c to verify env vars are passed through to the child process.
	// test exits non-zero when $TEST_VAR != "hello", so a broken env injection fails the test.
	err := mgr.Start(t.Context(), "env-test", []string{"TEST_VAR=hello"}, ".", "sh", "-c", `test "$TEST_VAR" = hello`)
	require.NoError(t, err)

	select {
	case event := <-mgr.Events():
		assert.Equal(t, "env-test", event.Name)
		assert.Equal(t, 0, event.ExitCode)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for exit event")
	}
}

func TestStart_WithWorkingDirectory(t *testing.T) {
	mgr := NewManager()

	dir := t.TempDir()
	err := mgr.Start(t.Context(), "pwd-test", nil, dir, "pwd")
	require.NoError(t, err)

	select {
	case event := <-mgr.Events():
		assert.Equal(t, "pwd-test", event.Name)
		assert.Equal(t, 0, event.ExitCode)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
	}
}

// TestStart_EmptyDir_Fails guards defense-in-depth against accidental
// workspace corruption: every managed process must launch in an explicit,
// intended directory. An empty dir previously silently defaulted to the
// broker's cwd, which is how stages have chewed on the wrong repo root
// in the past. Reject it loudly at the boundary.
func TestStart_EmptyDir_Fails(t *testing.T) {
	mgr := NewManager()

	err := mgr.Start(t.Context(), "empty-dir-test", nil, "", "echo", "hello")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dir is required")
	assert.Empty(t, mgr.Running(), "process must not be registered when Start fails validation")
}
