package worktree

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreate(t *testing.T) {
	var captured []string
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		captured = append(captured, name+" "+strings.Join(args, " "))
		return nil, nil
	}

	mgr := NewManager("/repo", WithRunner(runner))
	path, err := mgr.Create(context.Background(), "honeycomb/run-abc123")
	require.NoError(t, err)

	assert.Equal(t, "/repo/.worktrees/honeycomb/run-abc123", path)
	require.Len(t, captured, 1)
	assert.Equal(t, "git -C /repo worktree add /repo/.worktrees/honeycomb/run-abc123 -b honeycomb/run-abc123", captured[0])
}

func TestRemove(t *testing.T) {
	var captured []string
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		captured = append(captured, name+" "+strings.Join(args, " "))
		return nil, nil
	}

	mgr := NewManager("/repo", WithRunner(runner))
	err := mgr.Remove(context.Background(), "honeycomb/run-abc123")
	require.NoError(t, err)

	require.Len(t, captured, 2)
	assert.Equal(t, "git -C /repo worktree remove --force /repo/.worktrees/honeycomb/run-abc123", captured[0])
	assert.Equal(t, "git -C /repo branch -D honeycomb/run-abc123", captured[1])
}

func TestPath(t *testing.T) {
	mgr := NewManager("/repo")
	assert.Equal(t, "/repo/.worktrees/honeycomb/run-abc123", mgr.Path("honeycomb/run-abc123"))
}

func TestCreate_Error(t *testing.T) {
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		return []byte("fatal: already exists"), fmt.Errorf("exit status 128")
	}

	mgr := NewManager("/repo", WithRunner(runner))
	_, err := mgr.Create(context.Background(), "honeycomb/run-abc123")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "create worktree")
}
