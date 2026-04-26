package broker

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeFixerGit stands in for worktree.Manager in fixer tests. Path
// is deterministic; Push records invocations for assertions.
type fakeFixerGit struct {
	mu        sync.Mutex
	pushCalls []fakeGitPushCall
	pushErr   error
	pathBase  string
}

func (f *fakeFixerGit) Path(branch string) string {
	if f.pathBase == "" {
		return "/tmp/fake-worktree/" + branch
	}
	return f.pathBase + "/" + branch
}

func (f *fakeFixerGit) Push(_ context.Context, branch, remote string, setUpstream bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pushCalls = append(f.pushCalls, fakeGitPushCall{Branch: branch, Remote: remote, SetUpstream: setUpstream})
	return f.pushErr
}

// recordingRunner captures the CodeFixRunnerArgs for assertion and
// returns the configured error (nil by default).
type recordingRunner struct {
	mu   sync.Mutex
	args []CodeFixRunnerArgs
	err  error
}

func (r *recordingRunner) Run(_ context.Context, args CodeFixRunnerArgs) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.args = append(r.args, args)
	return r.err
}

// recordingCommit captures (dir, message) pairs and returns the
// configured CommitResult / error.
type recordingCommit struct {
	mu     sync.Mutex
	calls  []recordingCommitCall
	result CommitResult
	err    error
}

type recordingCommitCall struct {
	Dir     string
	Message string
}

func (r *recordingCommit) Run(_ context.Context, dir, message string) (CommitResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, recordingCommitCall{Dir: dir, Message: message})
	return r.result, r.err
}

func TestNewSubagentCodeFixer_Validation(t *testing.T) {
	git := &fakeFixerGit{}
	run := func(context.Context, CodeFixRunnerArgs) error { return nil }
	cmt := func(context.Context, string, string) (CommitResult, error) { return CommitResult{}, nil }

	_, err := NewSubagentCodeFixer(nil, run, cmt)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "git")

	_, err = NewSubagentCodeFixer(git, nil, cmt)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "runner")

	_, err = NewSubagentCodeFixer(git, run, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "commit")
}

func TestSubagentCodeFixer_SuccessCommitsAndPushes(t *testing.T) {
	git := &fakeFixerGit{pathBase: "/repos"}
	runner := &recordingRunner{}
	commit := &recordingCommit{result: CommitResult{SHA: "deadbeef"}}

	fixer, err := NewSubagentCodeFixer(git, runner.Run, commit.Run)
	require.NoError(t, err)

	out, err := fixer.Fix(t.Context(), CodeFixRequest{
		RunID:    "run-1",
		TicketID: "hc-1",
		Branch:   "honeycomb/run-1",
		Fixes: []FixContext{{
			CommentID:   "IC_1",
			FixPrompt:   "Rename Foo to Bar",
			CommentPath: "pkg/foo.go",
			CommentLine: 10,
		}},
	})
	require.NoError(t, err)
	assert.Equal(t, "deadbeef", out.CommitSHA)
	assert.False(t, out.NoChange)

	// Runner saw the right args.
	runner.mu.Lock()
	require.Len(t, runner.args, 1)
	a := runner.args[0]
	runner.mu.Unlock()
	assert.Equal(t, "/repos/honeycomb/run-1", a.Dir)
	require.Len(t, a.Fixes, 1)
	assert.Equal(t, "pkg/foo.go", a.Fixes[0].CommentPath)
	assert.Equal(t, 10, a.Fixes[0].CommentLine)
	assert.Contains(t, a.Fixes[0].FixPrompt, "Rename Foo")

	// Commit saw the scoped dir and a pr-fix message.
	commit.mu.Lock()
	require.Len(t, commit.calls, 1)
	c := commit.calls[0]
	commit.mu.Unlock()
	assert.Equal(t, "/repos/honeycomb/run-1", c.Dir)
	assert.Contains(t, c.Message, "pr-fix(pkg/foo.go:10)")
	assert.Contains(t, c.Message, "Rename Foo")

	// Push issued against the run's branch with setUpstream=false.
	git.mu.Lock()
	defer git.mu.Unlock()
	require.Len(t, git.pushCalls, 1)
	assert.Equal(t, "honeycomb/run-1", git.pushCalls[0].Branch)
	assert.Equal(t, "origin", git.pushCalls[0].Remote)
	assert.False(t, git.pushCalls[0].SetUpstream,
		"branch already exists on remote; setUpstream must be false")
}

func TestSubagentCodeFixer_NoChangesSkipsPush(t *testing.T) {
	git := &fakeFixerGit{}
	runner := &recordingRunner{}
	commit := &recordingCommit{result: CommitResult{NothingTo: true}}

	fixer, err := NewSubagentCodeFixer(git, runner.Run, commit.Run)
	require.NoError(t, err)

	out, err := fixer.Fix(t.Context(), CodeFixRequest{
		RunID:  "run-noop",
		Branch: "honeycomb/run-noop",
		Fixes:  []FixContext{{CommentID: "IC_noop", FixPrompt: "Clean up imports"}},
	})
	require.NoError(t, err)
	assert.True(t, out.NoChange)
	assert.Empty(t, out.CommitSHA)

	git.mu.Lock()
	defer git.mu.Unlock()
	assert.Empty(t, git.pushCalls, "no-op commits must not push")
}

func TestSubagentCodeFixer_RunnerFailureAborts(t *testing.T) {
	git := &fakeFixerGit{}
	runner := &recordingRunner{err: errors.New("llm timeout")}
	commit := &recordingCommit{}
	fixer, err := NewSubagentCodeFixer(git, runner.Run, commit.Run)
	require.NoError(t, err)

	_, err = fixer.Fix(t.Context(), CodeFixRequest{
		Branch: "honeycomb/run-err",
		Fixes:  []FixContext{{CommentID: "IC_err", FixPrompt: "x"}},
	})
	require.Error(t, err)

	commit.mu.Lock()
	assert.Empty(t, commit.calls, "commit must not run when subagent fails")
	commit.mu.Unlock()
	git.mu.Lock()
	assert.Empty(t, git.pushCalls)
	git.mu.Unlock()
}

func TestSubagentCodeFixer_PushFailureSurfacesError(t *testing.T) {
	git := &fakeFixerGit{pushErr: errors.New("remote rejected")}
	runner := &recordingRunner{}
	commit := &recordingCommit{result: CommitResult{SHA: "abc123"}}
	fixer, err := NewSubagentCodeFixer(git, runner.Run, commit.Run)
	require.NoError(t, err)

	_, err = fixer.Fix(t.Context(), CodeFixRequest{
		Branch: "honeycomb/run-push",
		Fixes:  []FixContext{{CommentID: "IC_push", FixPrompt: "x"}},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "push")
}

func TestSubagentCodeFixer_RejectsEmptyInputs(t *testing.T) {
	git := &fakeFixerGit{}
	runner := &recordingRunner{}
	commit := &recordingCommit{}
	fixer, err := NewSubagentCodeFixer(git, runner.Run, commit.Run)
	require.NoError(t, err)

	// Whitespace-only branch must surface a "branch" error before
	// the runner is touched.
	_, err = fixer.Fix(t.Context(), CodeFixRequest{
		Branch: "  ",
		Fixes:  []FixContext{{CommentID: "IC_1", FixPrompt: "x"}},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "branch")

	// Empty Fixes slice — a caller bug — surfaces a "fixes" error.
	_, err = fixer.Fix(t.Context(), CodeFixRequest{
		Branch: "honeycomb/run-1",
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "fixes")

	// A whitespace-only prompt inside a non-empty batch surfaces a
	// per-fix "prompt is required" error so the agent can't smuggle
	// an empty fix past the boundary.
	_, err = fixer.Fix(t.Context(), CodeFixRequest{
		Branch: "honeycomb/run-1",
		Fixes:  []FixContext{{CommentID: "IC_blank", FixPrompt: " "}},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "prompt")
}

func TestSubagentCodeFixer_TimeoutOptionClamped(t *testing.T) {
	git := &fakeFixerGit{}
	runner := &recordingRunner{}
	commit := &recordingCommit{}
	fixer, err := NewSubagentCodeFixer(git, runner.Run, commit.Run, WithSubagentTimeout(time.Millisecond))
	require.NoError(t, err)
	// Clamped to >=1s. Not directly observable through the public API;
	// confirm via the private field.
	assert.Equal(t, time.Second, fixer.timeout)
}

func TestCommitMessageFor(t *testing.T) {
	cases := []struct {
		name    string
		prompt  string
		path    string
		line    int
		wantSub string
	}{
		{"no path", "Fix the thing", "", 0, "pr-fix: Fix the thing"},
		{"path only", "Fix", "a/b.go", 0, "pr-fix(a/b.go): Fix"},
		{"path and line", "Fix", "a/b.go", 5, "pr-fix(a/b.go:5): Fix"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := commitMessageFor(tc.prompt, tc.path, tc.line)
			assert.Equal(t, tc.wantSub, got)
		})
	}

	t.Run("truncates long prompts", func(t *testing.T) {
		long := strings.Repeat("a", 200)
		msg := commitMessageFor(long, "", 0)
		// "pr-fix: " + up to 59 runes + "…"
		assert.Less(t, len([]rune(msg)), 80)
		assert.Contains(t, msg, "…")
	})
}
