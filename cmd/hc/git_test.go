package main

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDetectBranch_EmptyRepoRootShortCircuits(t *testing.T) {
	// Greenfield invocations (outside any configured repo) leave repoRoot
	// empty. detectBranch must return "" without spawning git so startup
	// stays fast and errors from "git -C '' ..." don't leak to logs.
	called := false
	runner := func(ctx context.Context, args ...string) ([]byte, error) {
		called = true
		return nil, nil
	}
	assert.Equal(t, "", detectBranch(context.Background(), runner, ""))
	assert.False(t, called, "runner must not be invoked when repoRoot is empty")
}

func TestDetectBranch_TrimsTrailingNewline(t *testing.T) {
	// `git branch --show-current` emits the branch name followed by a
	// newline — letting that through would bleed a literal \n into the
	// header bar and break the single-row invariant.
	runner := func(ctx context.Context, args ...string) ([]byte, error) {
		return []byte("feature/header-bar\n"), nil
	}
	assert.Equal(t, "feature/header-bar", detectBranch(context.Background(), runner, "/fake/repo"))
}

func TestDetectBranch_ErrorReturnsEmpty(t *testing.T) {
	// Git missing or the directory not being a repo must degrade silently
	// to an empty branch — the header bar renders the repo name alone in
	// that state, which is the intended non-git fallback behaviour.
	runner := func(ctx context.Context, args ...string) ([]byte, error) {
		return nil, errors.New("not a git repo")
	}
	assert.Equal(t, "", detectBranch(context.Background(), runner, "/not/a/repo"))
}

func TestDetectBranch_DetachedHeadReturnsEmpty(t *testing.T) {
	// `git branch --show-current` deliberately returns empty on detached
	// HEAD. We want the same empty-branch fallback the error path uses so
	// the header renders "repo" without a "@" suffix instead of, say,
	// "@ <commit>" which would misrepresent the branch column.
	runner := func(ctx context.Context, args ...string) ([]byte, error) {
		return []byte("\n"), nil
	}
	assert.Equal(t, "", detectBranch(context.Background(), runner, "/repo"))
}

func TestDetectBranch_PassesRepoRootToGit(t *testing.T) {
	// The `-C <dir>` argument points git at the repo root so detection
	// works regardless of the process cwd (the TUI launches from wherever
	// the user ran `hc`). Pinning the args order makes a future refactor
	// that drops -C fail loudly here rather than silently returning the
	// branch of the wrong repo.
	var seen []string
	runner := func(ctx context.Context, args ...string) ([]byte, error) {
		seen = args
		return []byte("main\n"), nil
	}
	got := detectBranch(context.Background(), runner, "/my/repo")
	assert.Equal(t, "main", got)
	assert.Equal(t, []string{"-C", "/my/repo", "branch", "--show-current"}, seen,
		"git must be invoked with -C <repoRoot> so detection ignores process cwd")
}
