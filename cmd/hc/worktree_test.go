package main

import (
	"context"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseHumanDuration(t *testing.T) {
	cases := []struct {
		in   string
		want time.Duration
	}{
		{"30m", 30 * time.Minute},
		{"2h", 2 * time.Hour},
		{"1h30m", 90 * time.Minute},
		{"7d", 7 * 24 * time.Hour},
		{"0d", 0},
	}
	for _, tc := range cases {
		got, err := parseHumanDuration(tc.in)
		require.NoError(t, err, "input %q", tc.in)
		assert.Equal(t, tc.want, got, "input %q", tc.in)
	}
}

func TestParseHumanDuration_Invalid(t *testing.T) {
	_, err := parseHumanDuration("nope")
	assert.Error(t, err)
}

func TestFormatAge(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want string
	}{
		{30 * time.Second, "<1m"},
		{5 * time.Minute, "5m"},
		{3 * time.Hour, "3h"},
		{48 * time.Hour, "2d"},
		{10 * 24 * time.Hour, "10d"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, formatAge(tc.in))
	}
}

func TestBuildGcFilter_RequiresCriterion(t *testing.T) {
	// Reset globals to a known state — cobra shares them across tests.
	saved := struct {
		older              string
		merged, force, dry bool
	}{gcOlderThan, gcMerged, gcForce, gcDryRun}
	t.Cleanup(func() {
		gcOlderThan, gcMerged, gcForce, gcDryRun = saved.older, saved.merged, saved.force, saved.dry
	})

	gcOlderThan, gcMerged, gcForce, gcDryRun = "", false, false, false
	_, err := buildGcFilter()
	require.Error(t, err, "gc with no filter should fail loudly")
	assert.Contains(t, err.Error(), "--older-than or --merged")
}

func TestBuildGcFilter_PopulatesFromFlags(t *testing.T) {
	saved := struct {
		older              string
		merged, force, dry bool
	}{gcOlderThan, gcMerged, gcForce, gcDryRun}
	t.Cleanup(func() {
		gcOlderThan, gcMerged, gcForce, gcDryRun = saved.older, saved.merged, saved.force, saved.dry
	})

	gcOlderThan, gcMerged, gcForce, gcDryRun = "24h", true, true, true
	f, err := buildGcFilter()
	require.NoError(t, err)
	assert.Equal(t, 24*time.Hour, f.OlderThan)
	assert.True(t, f.Merged)
	assert.True(t, f.Force)
	assert.True(t, f.DryRun)
}

func TestBuildGcFilter_RejectsBadDuration(t *testing.T) {
	saved := struct {
		older              string
		merged, force, dry bool
	}{gcOlderThan, gcMerged, gcForce, gcDryRun}
	t.Cleanup(func() {
		gcOlderThan, gcMerged, gcForce, gcDryRun = saved.older, saved.merged, saved.force, saved.dry
	})

	gcOlderThan, gcMerged, gcForce, gcDryRun = "bogus", false, false, false
	_, err := buildGcFilter()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--older-than")
}

// TestMainRepoRoot_FromLinkedWorktree pins the behaviour
// SetupPipelineWithDeps relies on when constructing the worktree manager:
// when the daemon is launched from inside a linked git worktree,
// mainRepoRoot must return the host's main checkout path, NOT the linked
// worktree path. Otherwise MergeCleanupAgent's Phase 4 (SyncMain — `git
// checkout main && git pull --ff-only origin main`) would mutate the
// linked worktree instead of the main checkout, defeating the entire
// "leave main current after every merge" contract.
//
// The test scaffolds a real on-disk repo with one linked worktree and
// asserts mainRepoRoot returns the main checkout from both vantage
// points (main checkout and linked worktree). It uses real git rather
// than a stubbed runner because mainRepoRoot delegates to `git
// rev-parse --git-common-dir` directly via exec.CommandContext.
func TestMainRepoRoot_FromLinkedWorktree(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available on PATH")
	}

	mainDir := t.TempDir()
	// EvalSymlinks because t.TempDir on macOS returns a /var path that
	// resolves to /private/var; git canonicalizes paths through symlinks
	// so the assertion needs the resolved form to compare correctly.
	resolvedMain, err := filepath.EvalSymlinks(mainDir)
	require.NoError(t, err)

	mustGit := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(cmd.Environ(),
			"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v: %s", args, string(out))
	}

	// Initialise a repo with one commit on main so worktree add has
	// something to base its branch on.
	mustGit(resolvedMain, "init")
	mustGit(resolvedMain, "checkout", "-b", "main")
	mustGit(resolvedMain, "commit", "--allow-empty", "-m", "initial")

	linkedDir := filepath.Join(t.TempDir(), "linked")
	mustGit(resolvedMain, "worktree", "add", "-b", "feature", linkedDir)
	resolvedLinked, err := filepath.EvalSymlinks(linkedDir)
	require.NoError(t, err)

	cases := []struct {
		name string
		from string
	}{
		{"from main checkout", resolvedMain},
		{"from linked worktree", resolvedLinked},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := mainRepoRoot(context.Background(), tc.from)
			require.NoError(t, err)
			gotResolved, err := filepath.EvalSymlinks(got)
			require.NoError(t, err)
			assert.Equal(t, resolvedMain, gotResolved,
				"mainRepoRoot must return the main checkout regardless of where it was invoked from")
		})
	}
}
