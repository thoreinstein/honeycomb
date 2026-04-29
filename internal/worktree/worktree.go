package worktree

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// CommandRunner executes an external command and returns its combined output.
type CommandRunner func(ctx context.Context, name string, args ...string) ([]byte, error)

func defaultRunner(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	return cmd.CombinedOutput()
}

// Manager creates and removes git worktrees.
type Manager struct {
	repoRoot string
	baseDir  string
	runner   CommandRunner
}

// Option configures a Manager.
type Option func(*Manager)

// WithRunner sets a custom CommandRunner (for testing).
func WithRunner(r CommandRunner) Option {
	return func(m *Manager) { m.runner = r }
}

// NewManager creates a worktree manager for the given repo root.
// Worktrees are created under <repoRoot>/.worktrees/.
func NewManager(repoRoot string, opts ...Option) *Manager {
	m := &Manager{
		repoRoot: repoRoot,
		baseDir:  filepath.Join(repoRoot, ".worktrees"),
		runner:   defaultRunner,
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

// BaseDir returns the directory under which Honeycomb worktrees are created.
func (m *Manager) BaseDir() string {
	return m.baseDir
}

// RepoRoot returns the absolute path to the repository root that the manager
// was configured with. This is the safe "non-isolated" working directory for
// stages that do not use a per-task worktree — handing it to the process
// manager guarantees child processes launch with an explicit, intended dir
// rather than inheriting the broker's cwd.
func (m *Manager) RepoRoot() string {
	return m.repoRoot
}

// Create creates a new worktree on a new branch.
// Returns the absolute path to the worktree directory.
func (m *Manager) Create(ctx context.Context, branch string) (string, error) {
	path := filepath.Join(m.baseDir, branch)
	// Ensure parent directories exist for nested branch names (e.g., honeycomb/<id>).
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", fmt.Errorf("create worktree parent dir: %w", err)
	}
	out, err := m.runner(ctx, "git", "-C", m.repoRoot, "worktree", "add", path, "-b", branch)
	if err != nil {
		return "", fmt.Errorf("create worktree %q: %w: %s", branch, err, bytes.TrimSpace(out))
	}
	return path, nil
}

// Path returns the filesystem path for a worktree branch.
func (m *Manager) Path(branch string) string {
	return filepath.Join(m.baseDir, branch)
}

// Push pushes the branch to the given remote. When setUpstream is true,
// the push uses `-u` so subsequent `git push` calls (and `git status`)
// can report divergence against the newly created remote-tracking ref;
// this is the right mode for the first push of a fresh worktree branch.
// Push runs git from within the worktree's directory (not the shared
// repo root) so it operates on the worktree's HEAD and does not touch
// the main checkout.
func (m *Manager) Push(ctx context.Context, branch, remote string, setUpstream bool) error {
	if strings.TrimSpace(branch) == "" {
		return errors.New("push: branch is required")
	}
	if strings.TrimSpace(remote) == "" {
		return errors.New("push: remote is required")
	}
	wtPath := filepath.Join(m.baseDir, branch)
	args := []string{"-C", wtPath, "push"}
	if setUpstream {
		args = append(args, "-u")
	}
	args = append(args, remote, branch)
	if out, err := m.runner(ctx, "git", args...); err != nil {
		return fmt.Errorf("push branch %q to %q: %w: %s", branch, remote, err, bytes.TrimSpace(out))
	}
	return nil
}

// Remove removes a worktree and deletes its branch.
// Uses --force because stage processes (e.g., implement) typically leave
// modified or untracked files in the worktree.
func (m *Manager) Remove(ctx context.Context, branch string) error {
	path := filepath.Join(m.baseDir, branch)
	if out, err := m.runner(ctx, "git", "-C", m.repoRoot, "worktree", "remove", "--force", path); err != nil {
		return fmt.Errorf("remove worktree %q: %w: %s", branch, err, bytes.TrimSpace(out))
	}
	if out, err := m.runner(ctx, "git", "-C", m.repoRoot, "branch", "-D", branch); err != nil {
		return fmt.Errorf("delete branch %q: %w: %s", branch, err, bytes.TrimSpace(out))
	}
	return nil
}

// SyncMain refreshes the host repository's main branch via fast-forward
// pull so the next pipeline run starts from up-to-date code. Runs from
// the manager's repo root — that's the operator's main checkout, not a
// worktree — so it is the only path that touches the host repository
// directly. Failure is intentionally surfaced (not swallowed) so the
// MergeCleanupAgent's Phase-4 caller can decide whether to retry, log,
// or treat as advisory; the caller is responsible for the post-merge
// "the run already shipped, don't wedge cleanup" semantics.
//
// Implementation steps, in order:
//
//  1. `git -C <root> remote get-url origin` — probe whether an origin
//     remote is configured. The probe distinguishes two failure modes:
//     git's canonical "No such remote 'origin'" message means the
//     remote simply isn't configured (the documented Honeycomb local-
//     only development mode — see AGENTS.md "No remote configured
//     yet"); SyncMain returns nil to short-circuit Phase 4. Every
//     other probe error (broken git config, repo unreachable, exec
//     failure) is propagated to the caller so a real sync failure
//     surfaces as a retry-able WARN rather than a silent success.
//  2. `git -C <root> checkout main` — make main the active branch on
//     the host checkout. If main is already current the command is a
//     no-op; if the operator was on a different branch with dirty
//     state the checkout will fail loudly, which is the desired
//     behaviour (cleanup must not silently mutate operator state).
//  3. `git -C <root> pull --ff-only origin main` — fast-forward only.
//     A non-fast-forward situation (rebase landed on origin while the
//     operator made local commits on main) is unusual but should fail
//     loudly rather than create a merge commit on the operator's main.
//
// The branch name "main" and remote name "origin" are hard-coded for
// now — every honeycomb pipeline targets `main` as the integration
// branch on `origin` as the canonical remote, and the migration to a
// configurable trunk/remote would land in the broker config rather
// than in the worktree manager.
func (m *Manager) SyncMain(ctx context.Context) error {
	// Probe for origin first. `git remote get-url <name>` exits non-zero
	// with "error: No such remote '<name>'" when the remote isn't
	// configured. Match that sentinel narrowly: only the no-remote case
	// short-circuits. Any other failure mode (e.g. "fatal: not a git
	// repository", an exec error, a broken git config) is wrapped and
	// returned so the cleanup agent's WARN/retry loop can surface a
	// real host-repo problem instead of silently advancing to
	// CleanupStateMainSynced as if sync had succeeded.
	if out, err := m.runner(ctx, "git", "-C", m.repoRoot, "remote", "get-url", "origin"); err != nil {
		trimmed := bytes.TrimSpace(out)
		if bytes.Equal(trimmed, []byte("error: No such remote 'origin'")) {
			return nil
		}
		return fmt.Errorf("probe origin: %w: %s", err, trimmed)
	}
	if out, err := m.runner(ctx, "git", "-C", m.repoRoot, "checkout", "main"); err != nil {
		return fmt.Errorf("checkout main: %w: %s", err, bytes.TrimSpace(out))
	}
	if out, err := m.runner(ctx, "git", "-C", m.repoRoot, "pull", "--ff-only", "origin", "main"); err != nil {
		return fmt.Errorf("pull main: %w: %s", err, bytes.TrimSpace(out))
	}
	return nil
}

// WorktreeInfo describes a Honeycomb-managed git worktree. The main worktree
// and any worktrees located outside Manager.BaseDir are excluded from the
// result of List and Prune.
type WorktreeInfo struct {
	Path    string    // absolute path to the worktree directory
	Branch  string    // full branch name, e.g. "honeycomb/run-abc123"
	Commit  string    // HEAD commit SHA (may be empty for corrupt worktrees)
	ModTime time.Time // filesystem modification time of the worktree directory
	Merged  bool      // true when the branch is absent from `git ls-remote --heads origin` (treated as merged/deleted)
}

// List enumerates Honeycomb-managed worktrees (those located under
// Manager.BaseDir). The main worktree is never included.
//
// Each entry's Merged flag reflects whether the branch is missing from origin.
// If the remote lookup fails OR returns an empty branch set (offline, no remote
// configured, brand-new origin), Merged is false for every entry — `gc --merged`
// must not nuke worktrees just because we can't see what's actually on origin.
func (m *Manager) List(ctx context.Context) ([]WorktreeInfo, error) {
	out, err := m.runner(ctx, "git", "-C", m.repoRoot, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, fmt.Errorf("git worktree list: %w: %s", err, bytes.TrimSpace(out))
	}

	all, err := parseWorktreePorcelain(out)
	if err != nil {
		return nil, fmt.Errorf("parse git worktree list: %w", err)
	}

	// Fetch remote branch set. Best-effort: failure or empty result leaves
	// every entry with Merged=false. An empty result is treated as "no signal"
	// rather than "all branches absent" — otherwise a misconfigured origin
	// turns `gc --merged` into rm -rf.
	remoteBranches, _ := m.fetchRemoteBranches(ctx)

	prefix := m.baseDir + string(os.PathSeparator)
	results := make([]WorktreeInfo, 0, len(all))
	for _, wt := range all {
		// Filter to worktrees under m.baseDir. This excludes the main worktree
		// and any ad-hoc worktrees created outside Honeycomb.
		if !strings.HasPrefix(wt.Path, prefix) {
			continue
		}
		// Skip detached worktrees — Honeycomb always creates branched worktrees,
		// so detached entries are not ours to manage.
		if wt.Branch == "" {
			continue
		}

		info := wt
		if st, err := os.Stat(wt.Path); err == nil {
			info.ModTime = st.ModTime()
		}
		if len(remoteBranches) > 0 {
			info.Merged = !remoteBranches[wt.Branch]
		}
		results = append(results, info)
	}
	return results, nil
}

// parseWorktreePorcelain parses the output of `git worktree list --porcelain`.
// The porcelain format is a sequence of records separated by blank lines; each
// record has a `worktree <path>` line, optionally followed by `HEAD <sha>` and
// either `branch refs/heads/<name>` or `detached`.
//
// Returns sc.Err() so a scanner failure (e.g. token > MaxScanTokenSize) becomes
// a hard error instead of silent partial parse — `gc --merged` cannot be allowed
// to operate on an incomplete worktree set.
func parseWorktreePorcelain(out []byte) ([]WorktreeInfo, error) {
	var results []WorktreeInfo
	var cur WorktreeInfo
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	flush := func() {
		if cur.Path != "" {
			results = append(results, cur)
		}
		cur = WorktreeInfo{}
	}
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			flush()
			continue
		}
		switch {
		case strings.HasPrefix(line, "worktree "):
			cur.Path = strings.TrimPrefix(line, "worktree ")
		case strings.HasPrefix(line, "HEAD "):
			cur.Commit = strings.TrimPrefix(line, "HEAD ")
		case strings.HasPrefix(line, "branch refs/heads/"):
			cur.Branch = strings.TrimPrefix(line, "branch refs/heads/")
		}
	}
	flush()
	return results, sc.Err()
}

// fetchRemoteBranches returns the set of branch names present on `origin`.
// Returns (nil, err) if the remote lookup or its parse fails; callers treat
// nil/empty map as "remote unavailable — do not flag anything as merged".
func (m *Manager) fetchRemoteBranches(ctx context.Context) (map[string]bool, error) {
	out, err := m.runner(ctx, "git", "-C", m.repoRoot, "ls-remote", "--heads", "origin")
	if err != nil {
		return nil, fmt.Errorf("git ls-remote: %w: %s", err, bytes.TrimSpace(out))
	}
	branches := make(map[string]bool)
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		ref := fields[1]
		if !strings.HasPrefix(ref, "refs/heads/") {
			continue
		}
		branches[strings.TrimPrefix(ref, "refs/heads/")] = true
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("parse git ls-remote output: %w", err)
	}
	return branches, nil
}

// PruneFilter selects which Honeycomb-managed worktrees are eligible for removal.
//
// A worktree is pruned when ALL of the following hold:
//   - Its branch is not in ActiveIDs (as "honeycomb/<id>").
//   - If OlderThan > 0: ModTime is older than now - OlderThan.
//   - If Merged: the branch is absent from origin.
//
// DryRun reports what would be pruned without touching anything. Force passes
// --force to `git worktree remove`, allowing removal of dirty worktrees.
type PruneFilter struct {
	OlderThan time.Duration
	Merged    bool
	ActiveIDs []string
	Force     bool
	DryRun    bool
}

// Prune removes worktrees matching the filter. Returns the worktrees that were
// (or in DryRun mode, would be) removed. Individual removal errors are collected
// via errors.Join so partial progress is preserved even when some removals fail.
//
// At least one positive criterion (OlderThan > 0 or Merged) is required.
// A zero filter would otherwise prune every Honeycomb-managed worktree on disk;
// rejecting it here is defense-in-depth against a buggy caller.
func (m *Manager) Prune(ctx context.Context, filter PruneFilter) ([]WorktreeInfo, error) {
	if filter.OlderThan <= 0 && !filter.Merged {
		return nil, errors.New("prune: at least one of OlderThan or Merged is required")
	}

	worktrees, err := m.List(ctx)
	if err != nil {
		return nil, err
	}

	active := make(map[string]bool, len(filter.ActiveIDs))
	for _, id := range filter.ActiveIDs {
		active["honeycomb/"+id] = true
	}

	now := time.Now()
	var pruned []WorktreeInfo
	var errs []error
	for _, wt := range worktrees {
		if active[wt.Branch] {
			continue
		}
		if filter.Merged && !wt.Merged {
			continue
		}
		if filter.OlderThan > 0 {
			// Unknown mtime (os.Stat failed) is the safe default — do not prune.
			if wt.ModTime.IsZero() {
				continue
			}
			if now.Sub(wt.ModTime) < filter.OlderThan {
				continue
			}
		}

		if filter.DryRun {
			pruned = append(pruned, wt)
			continue
		}

		if rmErr := m.removeWorktree(ctx, wt, filter.Force); rmErr != nil {
			errs = append(errs, rmErr)
			continue
		}
		pruned = append(pruned, wt)
	}
	return pruned, errors.Join(errs...)
}

// removeWorktree removes a single worktree and deletes its branch.
// Without Force, a dirty worktree triggers an error from `git worktree remove`
// and the branch is left intact. A branch that's already gone (manually deleted
// by the user before reaping) is treated as success — the goal is reaching the
// post-state, not enforcing that we did every step.
func (m *Manager) removeWorktree(ctx context.Context, wt WorktreeInfo, force bool) error {
	removeArgs := []string{"-C", m.repoRoot, "worktree", "remove"}
	if force {
		removeArgs = append(removeArgs, "--force")
	}
	removeArgs = append(removeArgs, wt.Path)
	if out, err := m.runner(ctx, "git", removeArgs...); err != nil {
		return fmt.Errorf("remove worktree %q: %w: %s", wt.Branch, err, bytes.TrimSpace(out))
	}
	if out, err := m.runner(ctx, "git", "-C", m.repoRoot, "branch", "-D", wt.Branch); err != nil {
		if branchAlreadyGone(out) {
			return nil
		}
		return fmt.Errorf("delete branch %q: %w: %s", wt.Branch, err, bytes.TrimSpace(out))
	}
	return nil
}

// branchAlreadyGone reports whether a `git branch -D` failure indicates the
// branch was already absent. `git branch -D missing` writes
// "error: branch 'missing' not found." to stderr and exits non-zero.
func branchAlreadyGone(out []byte) bool {
	return bytes.Contains(out, []byte("not found"))
}
