package worktree

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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
