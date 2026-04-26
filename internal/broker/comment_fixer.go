package broker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"

	hclog "github.com/theappiary/honeycomb/internal/log"
)

// CodeFixRunner executes the subagent that actually edits files in
// the worktree. The runner is responsible for shelling out (e.g. to
// `hc agent`, a Claude Code CLI invocation, or a test stub) and
// returning an error if the subagent failed. It must NOT commit —
// commit/push is centralised in SubagentCodeFixer so every fixer
// goes through the same code path.
//
// The dir argument is the absolute path to the worktree. Fixes
// carries 1+ FixContext entries — a single-comment APPLY produces a
// one-element slice; a batched APPLY flush produces multiple. The
// runner is responsible for composing the prompt the subagent sees
// (typically a numbered list when len(Fixes) > 1) and reading any
// referenced files before editing.
type CodeFixRunner func(ctx context.Context, args CodeFixRunnerArgs) error

// CodeFixRunnerArgs is the payload handed to a CodeFixRunner. Kept
// as a struct so additional fields (e.g. model override) can be
// added without breaking callers.
type CodeFixRunnerArgs struct {
	Dir      string
	RunID    string
	TicketID string
	Branch   string
	// Fixes is the batch of comment-driven instructions the runner
	// must apply in a single subagent invocation. Length is always
	// >= 1 because SubagentCodeFixer.Fix rejects empty batches at
	// the boundary; a single-comment APPLY is just a one-element
	// slice so runners don't have to special-case len(1) vs len(N).
	Fixes []FixContext
}

// CodeFixGitClient is the narrow git contract the SubagentCodeFixer
// needs: enough to stage a commit, capture its SHA, and push the
// branch. Consumer-side interface so tests don't need a real
// worktree manager; production passes *worktree.Manager plus a
// CommitRunner backed by exec.CommandContext.
type CodeFixGitClient interface {
	// Path returns the absolute filesystem path of the worktree for
	// the given branch. Used to scope `git add / commit / status`
	// invocations to the right directory.
	Path(branch string) string
	// Push pushes the branch to the remote. Mirrors
	// worktree.Manager.Push.
	Push(ctx context.Context, branch, remote string, setUpstream bool) error
}

// CommitRunner commits any pending changes in the worktree and
// returns the new commit SHA, or "" if nothing changed. Separate
// from CodeFixRunner so tests can substitute a deterministic commit
// helper even when the edit step is a no-op. The default (exec-
// based) implementation lives in DefaultCommitRunner; tests pass
// their own.
type CommitRunner func(ctx context.Context, dir, message string) (CommitResult, error)

// CommitResult is the outcome of a CommitRunner invocation. SHA is
// empty when there was nothing to commit — that is not an error,
// the fixer surfaces it as CodeFixResult.NoChange = true.
type CommitResult struct {
	SHA       string
	NothingTo bool
}

// SubagentCodeFixer implements CodeFixer by running an external
// subagent in the run's worktree, committing its changes, and
// pushing the branch. All external invocations go through injected
// callbacks so the fixer is fully testable without exec.
//
// The sequence for a successful fix:
//
//  1. Resolve worktree path via git.Path(branch).
//  2. Invoke the CodeFixRunner (e.g. `hc agent` or Claude Code CLI).
//  3. Invoke the CommitRunner to stage any dirty paths and create
//     a new commit. No-op when the worktree is clean post-subagent.
//  4. Push via git.Push with setUpstream=false (the branch already
//     exists remotely at this point — PRAutoOpener pushed it).
//
// A failure at any step aborts and returns an error; the caller
// (PRCommentsAgent.handleApply) posts no reply, and the iteration
// counter is NOT bumped so the next tick can retry after a
// transient failure (e.g. push rejected due to lock contention).
type SubagentCodeFixer struct {
	git     CodeFixGitClient
	runner  CodeFixRunner
	commit  CommitRunner
	remote  string
	timeout time.Duration
}

// SubagentCodeFixerOption configures a SubagentCodeFixer.
type SubagentCodeFixerOption func(*SubagentCodeFixer)

// WithSubagentRemote overrides the git remote used on push.
// Default is "origin".
func WithSubagentRemote(remote string) SubagentCodeFixerOption {
	return func(f *SubagentCodeFixer) {
		if strings.TrimSpace(remote) != "" {
			f.remote = remote
		}
	}
}

// WithSubagentTimeout caps the **total** wall-clock runtime of a
// single Fix invocation — the subagent run plus the commit and push
// that follow. Values below 1s are coerced to 1s to avoid a
// configuration typo disabling the cap entirely. Default 15m — an
// LLM-driven edit + commit + push should finish well inside that.
//
// Each of the three phases additionally carries a per-step ceiling
// (60s for commit and push; the full `d` budget for the subagent
// call) so a wedged git/commit can't burn the whole remaining
// budget on its own. All per-step contexts are derived from the
// total-budget context, so the total cap is the binding constraint
// whenever it fires first.
func WithSubagentTimeout(d time.Duration) SubagentCodeFixerOption {
	return func(f *SubagentCodeFixer) {
		if d < time.Second {
			d = time.Second
		}
		f.timeout = d
	}
}

// NewSubagentCodeFixer wires a SubagentCodeFixer. All three
// callbacks are required — a nil runner would always produce a
// no-op fix; a nil git client would crash on path lookup; a nil
// commit runner would treat every invocation as "nothing changed"
// and never actually persist the subagent's edits.
func NewSubagentCodeFixer(git CodeFixGitClient, runner CodeFixRunner, commit CommitRunner, opts ...SubagentCodeFixerOption) (*SubagentCodeFixer, error) {
	switch {
	case git == nil:
		return nil, errors.New("subagent fixer: git client is required")
	case runner == nil:
		return nil, errors.New("subagent fixer: runner is required")
	case commit == nil:
		return nil, errors.New("subagent fixer: commit runner is required")
	}
	f := &SubagentCodeFixer{
		git:     git,
		runner:  runner,
		commit:  commit,
		remote:  "origin",
		timeout: 15 * time.Minute,
	}
	for _, o := range opts {
		o(f)
	}
	return f, nil
}

// Fix runs the subagent against the worktree and pushes the
// resulting commit. See SubagentCodeFixer for the step sequence.
//
// req.Fixes carries one or more FixContext entries. A single-comment
// APPLY produces a one-element slice; the PRCommentsAgent's batch
// flush produces multiples. The runner sees the whole slice at once
// so the LLM can apply every instruction in a single session,
// producing one commit and one push for the whole batch.
func (f *SubagentCodeFixer) Fix(ctx context.Context, req CodeFixRequest) (CodeFixResult, error) {
	logger := hclog.FromContext(ctx).With(
		hclog.KeyRunID, req.RunID, hclog.KeyTicketID, req.TicketID,
		"branch", req.Branch,
	)

	if strings.TrimSpace(req.Branch) == "" {
		return CodeFixResult{}, errors.New("subagent fixer: branch is required")
	}
	if len(req.Fixes) == 0 {
		return CodeFixResult{}, errors.New("subagent fixer: fixes is required")
	}
	for i, fc := range req.Fixes {
		if strings.TrimSpace(fc.FixPrompt) == "" {
			return CodeFixResult{}, fmt.Errorf("subagent fixer: fix %d: prompt is required", i)
		}
	}

	dir := f.git.Path(req.Branch)
	if strings.TrimSpace(dir) == "" {
		return CodeFixResult{}, fmt.Errorf("subagent fixer: worktree path empty for branch %q", req.Branch)
	}

	// Single total-budget context governs the whole Fix invocation
	// end-to-end. Per-step contexts derive from it so commit and
	// push inherit the remaining budget when the total is close to
	// expiry — previously they each got a fresh 60s from the parent
	// ctx, so Fix could run ~15m + 60s + 60s before returning.
	totalCtx, totalCancel := context.WithTimeout(ctx, f.timeout)
	defer totalCancel()

	logger.InfoContext(ctx, "subagent fixer: running",
		"dir", dir, "fixes", len(req.Fixes))
	err := f.runner(totalCtx, CodeFixRunnerArgs{
		Dir:      dir,
		RunID:    req.RunID,
		TicketID: req.TicketID,
		Branch:   req.Branch,
		Fixes:    req.Fixes,
	})
	if err != nil {
		return CodeFixResult{}, fmt.Errorf("subagent fixer: run: %w", err)
	}

	// Commit whatever the subagent left in the worktree. The commit
	// message echoes a truncated subject so `git log` reads naturally;
	// a longer body goes into the PR reply rather than the commit.
	// Single-fix batches keep the historical pr-fix(<file>:<line>):
	// shape; multi-fix batches use a synthetic "applied N pr review
	// comments" subject so the SHA is searchable in `git log` without
	// privileging one comment over another.
	message := commitMessageForBatch(req.Fixes)
	commitCtx, commitCancel := context.WithTimeout(totalCtx, 60*time.Second)
	cr, err := f.commit(commitCtx, dir, message)
	commitCancel()
	if err != nil {
		return CodeFixResult{}, fmt.Errorf("subagent fixer: commit: %w", err)
	}
	if cr.NothingTo {
		logger.InfoContext(ctx, "subagent fixer: no changes to commit")
		return CodeFixResult{NoChange: true}, nil
	}

	// Push. setUpstream is false — the branch already has a remote-
	// tracking ref from PRAutoOpener's initial push.
	pushCtx, pushCancel := context.WithTimeout(totalCtx, 60*time.Second)
	err = f.git.Push(pushCtx, req.Branch, f.remote, false)
	pushCancel()
	if err != nil {
		return CodeFixResult{}, fmt.Errorf("subagent fixer: push: %w", err)
	}

	logger.InfoContext(ctx, "subagent fixer: pushed", "sha", cr.SHA, "fixes", len(req.Fixes))
	return CodeFixResult{CommitSHA: cr.SHA}, nil
}

// DefaultCommitRunner returns a CommitRunner backed by exec. It
// runs `git add -A` followed by `git commit -m <message>`, then
// `git rev-parse HEAD` to capture the new SHA. When `git status
// --porcelain` reports no changes, the commit is skipped and the
// result is (NothingTo: true). Stderr is captured and surfaced on
// any failure so the operator sees why git rejected the commit.
func DefaultCommitRunner() CommitRunner {
	return func(ctx context.Context, dir, message string) (CommitResult, error) {
		run := func(args ...string) ([]byte, error) {
			cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if err != nil {
				return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
			}
			return out, nil
		}

		status, err := run("status", "--porcelain")
		if err != nil {
			return CommitResult{}, fmt.Errorf("git status: %w", err)
		}
		if len(bytes.TrimSpace(status)) == 0 {
			return CommitResult{NothingTo: true}, nil
		}

		if _, err := run("add", "-A"); err != nil {
			return CommitResult{}, fmt.Errorf("git add: %w", err)
		}
		if _, err := run("commit", "-m", message); err != nil {
			return CommitResult{}, fmt.Errorf("git commit: %w", err)
		}

		shaBytes, err := run("rev-parse", "HEAD")
		if err != nil {
			return CommitResult{}, fmt.Errorf("git rev-parse: %w", err)
		}
		return CommitResult{SHA: strings.TrimSpace(string(shaBytes))}, nil
	}
}

// commitMessageFor builds a one-line commit subject from the fix
// prompt, prefixing with "pr-fix:" so `git log` can distinguish
// bot-applied commits from human ones at a glance. The prompt is
// truncated to 60 runes to fit under the conventional 72-char
// subject ceiling after the prefix; any remaining text is dropped
// (the full prompt is preserved in the PR reply, so the commit
// message doesn't need to carry it).
func commitMessageFor(prompt, path string, line int) string {
	const maxRunes = 60
	subject := strings.TrimSpace(strings.ReplaceAll(prompt, "\n", " "))
	runes := []rune(subject)
	if len(runes) > maxRunes {
		subject = string(runes[:maxRunes-1]) + "…"
	}
	prefix := "pr-fix: "
	if path != "" && line > 0 {
		prefix = fmt.Sprintf("pr-fix(%s:%d): ", path, line)
	} else if path != "" {
		prefix = fmt.Sprintf("pr-fix(%s): ", path)
	}
	return prefix + subject
}

// commitMessageForBatch picks the right commit subject for an N-fix
// batch. A one-element slice keeps the historical pr-fix(<file>:<line>):
// shape so single-comment APPLY behaviour is unchanged; a multi-element
// slice produces a "pr-fix: applied N pr review comments" subject —
// privileging any one comment in the message would be misleading and
// the per-comment detail lives in the PR replies anyway.
func commitMessageForBatch(fixes []FixContext) string {
	if len(fixes) == 0 {
		// Defensive: SubagentCodeFixer.Fix rejects empty batches at
		// the boundary, so this only fires if a future caller bypasses
		// validation. Return a generic subject rather than crashing.
		return "pr-fix: (no fixes provided)"
	}
	if len(fixes) == 1 {
		f := fixes[0]
		return commitMessageFor(f.FixPrompt, f.CommentPath, f.CommentLine)
	}
	return fmt.Sprintf("pr-fix: applied %d pr review comments", len(fixes))
}
