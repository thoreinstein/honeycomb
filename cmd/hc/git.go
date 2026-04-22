package main

import (
	"context"
	"os/exec"
	"strings"
	"time"
)

// gitRunner executes a git invocation and returns its combined stdout/stderr.
// Mirrors the CommandRunner pattern used elsewhere in the codebase
// (internal/worktree, internal/ticket/github) so tests can swap a stub in
// without touching exec.Command. Tests don't exist yet for the TUI bootstrap
// path but the indirection is cheap and keeps the style consistent — future
// callers that need a deterministic seam have somewhere to plug in.
type gitRunner func(ctx context.Context, args ...string) ([]byte, error)

// defaultGitRunner runs git with the supplied args under context cancellation.
// Using CommandContext (rather than Command) means a hung git invocation
// can't stall TUI startup — the caller's short-lived context bounds the
// call.
func defaultGitRunner(ctx context.Context, args ...string) ([]byte, error) {
	return exec.CommandContext(ctx, "git", args...).CombinedOutput()
}

// detectBranch returns the current branch name for the git repository
// rooted at repoRoot. Returns an empty string when repoRoot is empty, when
// the directory isn't a git repo, or when git is detached HEAD — the TUI
// header bar treats empty as "no branch" and renders the session section
// without the "@ branch" suffix.
//
// The returned string has any trailing whitespace trimmed; `git branch
// --show-current` emits a trailing newline we don't want to bleed into
// the header.
func detectBranch(ctx context.Context, runner gitRunner, repoRoot string) string {
	if repoRoot == "" {
		return ""
	}
	if runner == nil {
		runner = defaultGitRunner
	}
	// Bound the call — terminal emulators can be slow to spawn subprocesses
	// on some systems and a wedged git shouldn't delay TUI startup. 2s is
	// generous for a local invocation and still imperceptible if git is
	// healthy.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	out, err := runner(ctx, "-C", repoRoot, "branch", "--show-current")
	if err != nil {
		// Most failures here mean "not a git repo" or "git missing" — both
		// are handled the same way: drop the branch, let the header render
		// just the repo name. A future caller that wants diagnostics can
		// wrap this with a logger.
		return ""
	}
	return strings.TrimSpace(string(out))
}
