package worktree

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

// TestSyncMain pins the contract for the Phase-4 host-repo refresh:
// when origin is configured, SyncMain must `git checkout main` followed
// by `git pull --ff-only origin main`, both rooted at the manager's
// repo root. When origin is missing — Honeycomb's documented local-only
// development mode (AGENTS.md "No remote configured yet") — SyncMain
// must short-circuit silently rather than wedge Phase 4 forever.
//
// Failures from `git checkout` or `git pull` propagate with stderr
// context so the MergeCleanupAgent's WARN log carries enough to triage
// from.
func TestSyncMain(t *testing.T) {
	// stepResult lets a step return either a success (nil error) or a
	// scripted (stdout, error) failure. The runner walks the script
	// in order, matching against the args of each git invocation.
	type stepResult struct {
		out []byte
		err error
	}
	type step struct {
		// argSubstring is matched against the joined args string of
		// each runner call so cases can pin behaviour to a specific
		// git invocation (`remote get-url origin`, `checkout main`,
		// etc.) without re-implementing argv equality.
		argSubstring string
		result       stepResult
	}

	tests := []struct {
		name   string
		script []step
		// wantErr is a substring matched against err.Error(); empty
		// means require.NoError. wantStderr (when set) must also be
		// present in err.Error() so the regression that drops git's
		// stderr from the wrapped error is caught explicitly.
		wantErr     string
		wantStderr  string
		wantArgs    [][]string
		wantCallLen int
	}{
		{
			name: "happy path runs probe, checkout, then ff-only pull",
			script: []step{
				{argSubstring: "remote get-url origin", result: stepResult{}},
				{argSubstring: "checkout main", result: stepResult{}},
				{argSubstring: "pull --ff-only origin main", result: stepResult{}},
			},
			wantArgs: [][]string{
				{"git", "-C", "/repo", "remote", "get-url", "origin"},
				{"git", "-C", "/repo", "checkout", "main"},
				{"git", "-C", "/repo", "pull", "--ff-only", "origin", "main"},
			},
			wantCallLen: 3,
		},
		{
			name: "no origin remote short-circuits to success",
			script: []step{
				{
					argSubstring: "remote get-url origin",
					result: stepResult{
						out: []byte("error: No such remote 'origin'"),
						err: fmt.Errorf("exit status 2"),
					},
				},
			},
			// Honeycomb's documented dev mode is local-only; the probe
			// failing with git's canonical "No such remote" sentinel
			// must NOT wedge cleanup. Only the probe call lands.
			wantArgs: [][]string{
				{"git", "-C", "/repo", "remote", "get-url", "origin"},
			},
			wantCallLen: 1,
		},
		{
			// Regression guard: a probe failure that is NOT the
			// "No such remote" sentinel — e.g. "fatal: not a git
			// repository", a broken git config, an exec error, an
			// I/O failure — must propagate so the cleanup agent's
			// WARN/retry loop can surface it. Swallowing it would
			// silently advance the run to CleanupStateMainSynced /
			// CleanupStateComplete as if sync had succeeded, hiding
			// a real host-repo problem from the operator.
			name: "non-sentinel probe failure propagates and skips checkout/pull",
			script: []step{
				{
					argSubstring: "remote get-url origin",
					result: stepResult{
						out: []byte("fatal: not a git repository (or any of the parent directories): .git"),
						err: fmt.Errorf("exit status 128"),
					},
				},
			},
			wantErr:    "probe origin",
			wantStderr: "not a git repository",
			wantArgs: [][]string{
				{"git", "-C", "/repo", "remote", "get-url", "origin"},
			},
			wantCallLen: 1,
		},
		{
			name: "checkout failure surfaces stderr and skips pull",
			script: []step{
				{argSubstring: "remote get-url origin", result: stepResult{}},
				{
					argSubstring: "checkout main",
					result: stepResult{
						out: []byte("error: Your local changes to the following files would be overwritten"),
						err: fmt.Errorf("exit status 1"),
					},
				},
			},
			wantErr:     "checkout main",
			wantStderr:  "would be overwritten",
			wantCallLen: 2,
		},
		{
			name: "non-ff-only pull failure surfaces stderr",
			script: []step{
				{argSubstring: "remote get-url origin", result: stepResult{}},
				{argSubstring: "checkout main", result: stepResult{}},
				{
					argSubstring: "pull --ff-only origin main",
					result: stepResult{
						out: []byte("fatal: Not possible to fast-forward, aborting."),
						err: fmt.Errorf("exit status 128"),
					},
				},
			},
			wantErr:     "pull main",
			wantStderr:  "Not possible to fast-forward",
			wantCallLen: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured [][]string
			runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
				captured = append(captured, append([]string{name}, args...))
				joined := strings.Join(args, " ")
				for _, s := range tt.script {
					if strings.Contains(joined, s.argSubstring) {
						return s.result.out, s.result.err
					}
				}
				return nil, nil
			}

			mgr := NewManager("/repo", WithRunner(runner))
			err := mgr.SyncMain(context.Background())

			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				if tt.wantStderr != "" {
					assert.Contains(t, err.Error(), tt.wantStderr,
						"wrapped error must include the failing git command's stderr")
				}
			}

			require.Len(t, captured, tt.wantCallLen,
				"SyncMain ran an unexpected number of git commands")
			for i, want := range tt.wantArgs {
				assert.Equal(t, want, captured[i],
					"git invocation %d does not match expected args", i)
			}
		})
	}
}

func TestPush(t *testing.T) {
	tests := []struct {
		name        string
		branch      string
		remote      string
		setUpstream bool
		wantArgs    []string // ordered substrings that must appear in the captured command
	}{
		{
			name:        "first push sets upstream",
			branch:      "honeycomb/run-abc123",
			remote:      "origin",
			setUpstream: true,
			wantArgs:    []string{"push", "-u", "origin", "honeycomb/run-abc123"},
		},
		{
			name:        "subsequent push omits -u",
			branch:      "honeycomb/run-abc123",
			remote:      "origin",
			setUpstream: false,
			wantArgs:    []string{"push", "origin", "honeycomb/run-abc123"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var captured []string
			runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
				captured = append([]string{name}, args...)
				return nil, nil
			}

			mgr := NewManager("/repo", WithRunner(runner))
			err := mgr.Push(context.Background(), tt.branch, tt.remote, tt.setUpstream)
			require.NoError(t, err)

			// Command must run from inside the worktree (-C <wtPath>) so it
			// touches the worktree's HEAD, not the main checkout's.
			joined := strings.Join(captured, " ")
			wtPath := filepath.Join("/repo", ".worktrees", tt.branch)
			assert.Contains(t, joined, "-C "+wtPath,
				"Push must run git from the worktree directory")

			for _, want := range tt.wantArgs {
				assert.Contains(t, joined, want)
			}
			if !tt.setUpstream {
				// Avoid false positive from substring match: "-u" is also
				// inside "push -u ..." — assert the -u token is absent by
				// checking whitespace boundaries.
				assert.NotContains(t, " "+joined+" ", " -u ",
					"setUpstream=false must not emit -u")
			}
		})
	}
}

func TestPush_RejectsEmptyInputs(t *testing.T) {
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		t.Fatalf("Push must validate inputs before invoking git: %v", args)
		return nil, nil
	}
	mgr := NewManager("/repo", WithRunner(runner))

	err := mgr.Push(context.Background(), "", "origin", true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "branch")

	err = mgr.Push(context.Background(), "honeycomb/run-x", "", true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "remote")
}

func TestPush_WrapsGitError(t *testing.T) {
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		return []byte("fatal: no upstream configured"), fmt.Errorf("exit status 128")
	}
	mgr := NewManager("/repo", WithRunner(runner))

	err := mgr.Push(context.Background(), "honeycomb/run-x", "origin", false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "push branch")
	assert.Contains(t, err.Error(), "honeycomb/run-x")
	assert.Contains(t, err.Error(), "fatal: no upstream configured")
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

// listFixture wires a runner that responds to `git worktree list --porcelain`
// with the supplied porcelain string and to `git ls-remote --heads origin` with
// the supplied remote-branch lines. Unexpected args return ("", nil).
type listFixture struct {
	porcelain string
	remote    string
	// capture of args passed to runner, one entry per invocation.
	calls [][]string
}

func (f *listFixture) runner() CommandRunner {
	return func(ctx context.Context, name string, args ...string) ([]byte, error) {
		f.calls = append(f.calls, append([]string(nil), args...))
		joined := strings.Join(args, " ")
		switch {
		case strings.Contains(joined, "worktree list --porcelain"):
			return []byte(f.porcelain), nil
		case strings.Contains(joined, "ls-remote --heads origin"):
			return []byte(f.remote), nil
		}
		return nil, nil
	}
}

// makeWorktreeDir creates a directory with an optional mtime override.
func makeWorktreeDir(t *testing.T, path string, mtime time.Time) {
	t.Helper()
	require.NoError(t, os.MkdirAll(path, 0o755))
	if !mtime.IsZero() {
		require.NoError(t, os.Chtimes(path, mtime, mtime))
	}
}

func TestList_ParsesPorcelainAndFiltersNonHoneycomb(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")

	ours := filepath.Join(baseDir, "honeycomb", "run-aaa111")
	stranger := filepath.Join(repoRoot, "other-wt") // outside .worktrees — not ours
	makeWorktreeDir(t, ours, time.Time{})
	makeWorktreeDir(t, stranger, time.Time{})

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD mainsha\nbranch refs/heads/main\n\n"+
			"worktree %s\nHEAD wtsha\nbranch refs/heads/honeycomb/run-aaa111\n\n"+
			"worktree %s\nHEAD oshash\nbranch refs/heads/feature-x\n\n",
		repoRoot, ours, stranger,
	)

	fx := &listFixture{
		porcelain: porcelain,
		remote:    "mainsha\trefs/heads/main\nwtsha\trefs/heads/honeycomb/run-aaa111\n",
	}
	mgr := NewManager(repoRoot, WithRunner(fx.runner()))

	got, err := mgr.List(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 1, "only the worktree under .worktrees/ should be returned")
	assert.Equal(t, ours, got[0].Path)
	assert.Equal(t, "honeycomb/run-aaa111", got[0].Branch)
	assert.Equal(t, "wtsha", got[0].Commit)
	assert.False(t, got[0].Merged, "branch present on origin must not be flagged as merged")
}

func TestList_MarksMissingRemoteBranchAsMerged(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")
	ours := filepath.Join(baseDir, "honeycomb", "run-bbb222")
	makeWorktreeDir(t, ours, time.Time{})

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD mainsha\nbranch refs/heads/main\n\n"+
			"worktree %s\nHEAD wtsha\nbranch refs/heads/honeycomb/run-bbb222\n\n",
		repoRoot, ours,
	)

	// Remote has only main — the run branch is considered merged/deleted.
	fx := &listFixture{
		porcelain: porcelain,
		remote:    "mainsha\trefs/heads/main\n",
	}
	mgr := NewManager(repoRoot, WithRunner(fx.runner()))

	got, err := mgr.List(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.True(t, got[0].Merged, "branch absent from origin must be flagged as merged")
}

// Regression: when `git ls-remote --heads origin` returns success with no
// output (misconfigured remote, brand-new origin, etc.), every branch must
// stay Merged=false. Otherwise `hc worktree gc --merged` deletes everything.
func TestList_EmptyRemoteDoesNotFlagAllAsMerged(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")
	ours := filepath.Join(baseDir, "honeycomb", "run-empty-remote")
	makeWorktreeDir(t, ours, time.Time{})

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD mainsha\nbranch refs/heads/main\n\n"+
			"worktree %s\nHEAD wtsha\nbranch refs/heads/honeycomb/run-empty-remote\n\n",
		repoRoot, ours,
	)

	fx := &listFixture{porcelain: porcelain, remote: ""}
	mgr := NewManager(repoRoot, WithRunner(fx.runner()))

	got, err := mgr.List(context.Background())
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.False(t, got[0].Merged, "empty ls-remote output must not flag worktrees as merged")
}

func TestList_SkipsDetachedWorktrees(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")
	detached := filepath.Join(baseDir, "honeycomb", "run-detached")
	makeWorktreeDir(t, detached, time.Time{})

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD dsha\ndetached\n\n",
		detached,
	)
	fx := &listFixture{porcelain: porcelain, remote: ""}
	mgr := NewManager(repoRoot, WithRunner(fx.runner()))

	got, err := mgr.List(context.Background())
	require.NoError(t, err)
	assert.Empty(t, got, "detached worktrees are not Honeycomb-managed and must be skipped")
}

func TestPrune_RespectsOlderThanAndActiveIDs(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")

	stalePath := filepath.Join(baseDir, "honeycomb", "run-stale")
	freshPath := filepath.Join(baseDir, "honeycomb", "run-fresh")
	activePath := filepath.Join(baseDir, "honeycomb", "run-active")

	now := time.Now()
	makeWorktreeDir(t, stalePath, now.Add(-2*time.Hour))
	makeWorktreeDir(t, freshPath, now.Add(-5*time.Minute))
	makeWorktreeDir(t, activePath, now.Add(-2*time.Hour)) // old but protected

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD m\nbranch refs/heads/main\n\n"+
			"worktree %s\nHEAD s\nbranch refs/heads/honeycomb/run-stale\n\n"+
			"worktree %s\nHEAD f\nbranch refs/heads/honeycomb/run-fresh\n\n"+
			"worktree %s\nHEAD a\nbranch refs/heads/honeycomb/run-active\n\n",
		repoRoot, stalePath, freshPath, activePath,
	)

	// All branches still on origin.
	remote := "m\trefs/heads/main\ns\trefs/heads/honeycomb/run-stale\nf\trefs/heads/honeycomb/run-fresh\na\trefs/heads/honeycomb/run-active\n"

	var removedPaths, deletedBranches []string
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		joined := strings.Join(args, " ")
		switch {
		case strings.Contains(joined, "worktree list --porcelain"):
			return []byte(porcelain), nil
		case strings.Contains(joined, "ls-remote --heads origin"):
			return []byte(remote), nil
		case strings.Contains(joined, "worktree remove"):
			removedPaths = append(removedPaths, args[len(args)-1])
			return nil, nil
		case strings.Contains(joined, "branch -D"):
			deletedBranches = append(deletedBranches, args[len(args)-1])
			return nil, nil
		}
		return nil, nil
	}

	mgr := NewManager(repoRoot, WithRunner(runner))
	pruned, err := mgr.Prune(context.Background(), PruneFilter{
		OlderThan: 1 * time.Hour,
		ActiveIDs: []string{"run-active"},
	})
	require.NoError(t, err)

	// Only the stale, non-active worktree should be pruned.
	require.Len(t, pruned, 1)
	assert.Equal(t, "honeycomb/run-stale", pruned[0].Branch)
	assert.Equal(t, []string{stalePath}, removedPaths)
	assert.Equal(t, []string{"honeycomb/run-stale"}, deletedBranches)
}

func TestPrune_MergedFilter(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")

	mergedPath := filepath.Join(baseDir, "honeycomb", "run-merged")
	liveBranchPath := filepath.Join(baseDir, "honeycomb", "run-live")
	makeWorktreeDir(t, mergedPath, time.Now().Add(-10*time.Minute))
	makeWorktreeDir(t, liveBranchPath, time.Now().Add(-10*time.Minute))

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD m\nbranch refs/heads/main\n\n"+
			"worktree %s\nHEAD x\nbranch refs/heads/honeycomb/run-merged\n\n"+
			"worktree %s\nHEAD y\nbranch refs/heads/honeycomb/run-live\n\n",
		repoRoot, mergedPath, liveBranchPath,
	)
	// Remote has main and run-live, but not run-merged — run-merged is flagged as merged.
	remote := "m\trefs/heads/main\ny\trefs/heads/honeycomb/run-live\n"

	var removed []string
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		joined := strings.Join(args, " ")
		switch {
		case strings.Contains(joined, "worktree list --porcelain"):
			return []byte(porcelain), nil
		case strings.Contains(joined, "ls-remote --heads origin"):
			return []byte(remote), nil
		case strings.Contains(joined, "worktree remove"):
			removed = append(removed, args[len(args)-1])
			return nil, nil
		case strings.Contains(joined, "branch -D"):
			return nil, nil
		}
		return nil, nil
	}

	mgr := NewManager(repoRoot, WithRunner(runner))
	pruned, err := mgr.Prune(context.Background(), PruneFilter{Merged: true})
	require.NoError(t, err)

	require.Len(t, pruned, 1)
	assert.Equal(t, "honeycomb/run-merged", pruned[0].Branch)
	assert.Equal(t, []string{mergedPath}, removed)
}

func TestPrune_DryRunDoesNotRemove(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")

	stalePath := filepath.Join(baseDir, "honeycomb", "run-stale")
	makeWorktreeDir(t, stalePath, time.Now().Add(-2*time.Hour))

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD m\nbranch refs/heads/main\n\n"+
			"worktree %s\nHEAD s\nbranch refs/heads/honeycomb/run-stale\n\n",
		repoRoot, stalePath,
	)

	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		joined := strings.Join(args, " ")
		switch {
		case strings.Contains(joined, "worktree list --porcelain"):
			return []byte(porcelain), nil
		case strings.Contains(joined, "ls-remote --heads origin"):
			return nil, nil
		case strings.Contains(joined, "worktree remove"),
			strings.Contains(joined, "branch -D"):
			t.Fatalf("DryRun must not invoke destructive git commands; got: %s", joined)
		}
		return nil, nil
	}

	mgr := NewManager(repoRoot, WithRunner(runner))
	pruned, err := mgr.Prune(context.Background(), PruneFilter{
		OlderThan: time.Hour,
		DryRun:    true,
	})
	require.NoError(t, err)
	require.Len(t, pruned, 1)
	assert.Equal(t, "honeycomb/run-stale", pruned[0].Branch)
}

func TestPrune_ForcePassesFlag(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")

	stalePath := filepath.Join(baseDir, "honeycomb", "run-stale")
	makeWorktreeDir(t, stalePath, time.Now().Add(-2*time.Hour))

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD m\nbranch refs/heads/main\n\n"+
			"worktree %s\nHEAD s\nbranch refs/heads/honeycomb/run-stale\n\n",
		repoRoot, stalePath,
	)

	var removeCall []string
	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		joined := strings.Join(args, " ")
		switch {
		case strings.Contains(joined, "worktree list --porcelain"):
			return []byte(porcelain), nil
		case strings.Contains(joined, "ls-remote --heads origin"):
			return nil, nil
		case strings.Contains(joined, "worktree remove"):
			removeCall = append([]string(nil), args...)
			return nil, nil
		case strings.Contains(joined, "branch -D"):
			return nil, nil
		}
		return nil, nil
	}

	mgr := NewManager(repoRoot, WithRunner(runner))
	_, err := mgr.Prune(context.Background(), PruneFilter{
		OlderThan: time.Hour,
		Force:     true,
	})
	require.NoError(t, err)
	assert.Contains(t, removeCall, "--force", "Force filter must pass --force to git worktree remove")
}

func TestPrune_CollectsErrorsAndContinues(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")

	badPath := filepath.Join(baseDir, "honeycomb", "run-bad")
	goodPath := filepath.Join(baseDir, "honeycomb", "run-good")
	makeWorktreeDir(t, badPath, time.Now().Add(-2*time.Hour))
	makeWorktreeDir(t, goodPath, time.Now().Add(-2*time.Hour))

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD m\nbranch refs/heads/main\n\n"+
			"worktree %s\nHEAD x\nbranch refs/heads/honeycomb/run-bad\n\n"+
			"worktree %s\nHEAD y\nbranch refs/heads/honeycomb/run-good\n\n",
		repoRoot, badPath, goodPath,
	)

	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		joined := strings.Join(args, " ")
		switch {
		case strings.Contains(joined, "worktree list --porcelain"):
			return []byte(porcelain), nil
		case strings.Contains(joined, "ls-remote --heads origin"):
			return nil, nil
		case strings.Contains(joined, "worktree remove"):
			target := args[len(args)-1]
			if target == badPath {
				return []byte("fatal: contains modified files"), fmt.Errorf("exit 1")
			}
			return nil, nil
		case strings.Contains(joined, "branch -D"):
			return nil, nil
		}
		return nil, nil
	}

	mgr := NewManager(repoRoot, WithRunner(runner))
	pruned, err := mgr.Prune(context.Background(), PruneFilter{OlderThan: time.Hour})

	// The good worktree should still be pruned; the bad one should be surfaced as an error.
	require.Error(t, err)
	assert.Contains(t, err.Error(), "run-bad")
	require.Len(t, pruned, 1)
	assert.Equal(t, "honeycomb/run-good", pruned[0].Branch)
}

// If `git branch -D` fails because the branch is already gone (user manually
// deleted it after the worktree was created), the worktree removal still
// counts as success — the post-state is what we wanted.
func TestPrune_BranchAlreadyGoneIsNonFatal(t *testing.T) {
	repoRoot := t.TempDir()
	baseDir := filepath.Join(repoRoot, ".worktrees")

	stalePath := filepath.Join(baseDir, "honeycomb", "run-orphan")
	makeWorktreeDir(t, stalePath, time.Now().Add(-2*time.Hour))

	porcelain := fmt.Sprintf(
		"worktree %s\nHEAD m\nbranch refs/heads/main\n\n"+
			"worktree %s\nHEAD x\nbranch refs/heads/honeycomb/run-orphan\n\n",
		repoRoot, stalePath,
	)

	runner := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		joined := strings.Join(args, " ")
		switch {
		case strings.Contains(joined, "worktree list --porcelain"):
			return []byte(porcelain), nil
		case strings.Contains(joined, "ls-remote --heads origin"):
			return nil, nil
		case strings.Contains(joined, "worktree remove"):
			return nil, nil
		case strings.Contains(joined, "branch -D"):
			return []byte("error: branch 'honeycomb/run-orphan' not found."), fmt.Errorf("exit 1")
		}
		return nil, nil
	}

	mgr := NewManager(repoRoot, WithRunner(runner))
	pruned, err := mgr.Prune(context.Background(), PruneFilter{OlderThan: time.Hour})
	require.NoError(t, err, "branch-already-gone must not fail Prune")
	require.Len(t, pruned, 1)
	assert.Equal(t, "honeycomb/run-orphan", pruned[0].Branch)
}

// A zero filter (no OlderThan, no Merged) would prune every Honeycomb worktree.
// The CLI guards against this in buildGcFilter, but the Manager API must guard
// itself too — defense in depth against a buggy future caller.
func TestPrune_RejectsZeroFilter(t *testing.T) {
	mgr := NewManager(t.TempDir(), WithRunner(func(ctx context.Context, name string, args ...string) ([]byte, error) {
		t.Fatalf("Prune must reject zero filter before invoking git: %v", args)
		return nil, nil
	}))

	_, err := mgr.Prune(context.Background(), PruneFilter{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "OlderThan or Merged")
}
