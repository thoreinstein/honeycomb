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

	err := mgr.Start(t.Context(), "echo-test", "echo", "hello")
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

	err := mgr.Start(t.Context(), "fail-test", "false")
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

	err := mgr.Start(t.Context(), "bad", "nonexistent-binary-xyz")
	assert.Error(t, err)
}

func TestStart_DuplicateName(t *testing.T) {
	mgr := NewManager()

	err := mgr.Start(t.Context(), "sleeper", "sleep", "60")
	require.NoError(t, err)

	err = mgr.Start(t.Context(), "sleeper", "echo", "hi")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "already running")

	require.NoError(t, mgr.Stop("sleeper"))
}

func TestRunning(t *testing.T) {
	mgr := NewManager()

	require.NoError(t, mgr.Start(t.Context(), "s1", "sleep", "60"))
	require.NoError(t, mgr.Start(t.Context(), "s2", "sleep", "60"))

	running := mgr.Running()
	assert.Len(t, running, 2)
	assert.Contains(t, running, "s1")
	assert.Contains(t, running, "s2")

	require.NoError(t, mgr.StopAll())
}

func TestStop(t *testing.T) {
	mgr := NewManager()

	require.NoError(t, mgr.Start(t.Context(), "sleeper", "sleep", "60"))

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
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
}

func TestStopAll(t *testing.T) {
	mgr := NewManager()

	require.NoError(t, mgr.Start(t.Context(), "s1", "sleep", "60"))
	require.NoError(t, mgr.Start(t.Context(), "s2", "sleep", "60"))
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

	require.NoError(t, mgr.Start(t.Context(), "sleeper", "sleep", "60"))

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
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not found")
}

func TestStopAll_ToleratesAlreadyExited(t *testing.T) {
	mgr := NewManager()

	// Start a short-lived process that will exit on its own.
	require.NoError(t, mgr.Start(t.Context(), "quick", "true"))

	// Wait for it to exit.
	select {
	case <-mgr.Events():
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for exit")
	}

	// Start a long-lived process.
	require.NoError(t, mgr.Start(t.Context(), "sleeper", "sleep", "60"))

	// StopAll should succeed even though "quick" already exited.
	err := mgr.StopAll()
	assert.NoError(t, err)
}

func TestStart_ContextCancellation_StopsProcess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	mgr := NewManager()

	require.NoError(t, mgr.Start(ctx, "sleeper", "sleep", "60"))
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

	require.NoError(t, mgr.Start(t.Context(), "true-test", "true"))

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

	require.NoError(t, mgr.Start(t.Context(), "false-test", "false"))

	select {
	case event := <-mgr.Events():
		assert.Equal(t, 1, event.ExitCode)
		assert.Error(t, event.Err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
	}
}
