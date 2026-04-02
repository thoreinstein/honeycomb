package worktree

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreate(t *testing.T) {
	repoRoot := t.TempDir()
	var captured []string
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		captured = append(captured, name+" "+strings.Join(args, " "))
		return nil, nil
	}

	mgr := NewManager(repoRoot, WithRunner(runner))
	path, err := mgr.Create(context.Background(), "honeycomb/run-abc123")
	require.NoError(t, err)

	expected := filepath.Join(repoRoot, ".worktrees", "honeycomb", "run-abc123")
	assert.Equal(t, expected, path)
	require.Len(t, captured, 1)
	assert.Contains(t, captured[0], "worktree add")
	assert.Contains(t, captured[0], "-b honeycomb/run-abc123")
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
	assert.Contains(t, captured[0], "worktree remove --force")
	assert.Contains(t, captured[1], "branch -D honeycomb/run-abc123")
}

func TestPath(t *testing.T) {
	mgr := NewManager("/repo")
	expected := filepath.Join("/repo", ".worktrees", "honeycomb", "run-abc123")
	assert.Equal(t, expected, mgr.Path("honeycomb/run-abc123"))
}

func TestCreate_Error(t *testing.T) {
	repoRoot := t.TempDir()
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		return []byte("fatal: already exists"), fmt.Errorf("exit status 128")
	}

	mgr := NewManager(repoRoot, WithRunner(runner))
	_, err := mgr.Create(context.Background(), "honeycomb/run-abc123")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "create worktree")
}
