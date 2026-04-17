package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/theappiary/honeycomb/internal/worktree"
)

var worktreeCmd = &cobra.Command{
	Use:   "worktree",
	Short: "Manage Honeycomb-created git worktrees",
	Long: `Inspect and reap the git worktrees Honeycomb creates under .worktrees/
when running worktree-isolated pipeline stages.`,
}

var worktreeLsCmd = &cobra.Command{
	Use:   "ls",
	Short: "List Honeycomb-managed worktrees",
	RunE: func(cmd *cobra.Command, args []string) error {
		return cmdWorktreeList(cmd.Context(), cmd.OutOrStdout())
	},
}

var (
	gcOlderThan string
	gcMerged    bool
	gcForce     bool
	gcDryRun    bool
)

var worktreeGcCmd = &cobra.Command{
	Use:   "gc",
	Short: "Prune Honeycomb-managed worktrees",
	Long: `Remove git worktrees under .worktrees/ that match the given filters.
The main worktree is never touched. Pass --dry-run to preview without removing.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		filter, err := buildGcFilter()
		if err != nil {
			return err
		}
		return cmdWorktreeGc(cmd.Context(), cmd.OutOrStdout(), filter)
	},
}

func init() {
	worktreeGcCmd.Flags().StringVar(&gcOlderThan, "older-than", "", "only prune worktrees older than this duration (e.g. 24h, 7d)")
	worktreeGcCmd.Flags().BoolVar(&gcMerged, "merged", false, "only prune worktrees whose branch is gone from origin")
	worktreeGcCmd.Flags().BoolVar(&gcForce, "force", false, "force-remove dirty worktrees")
	worktreeGcCmd.Flags().BoolVar(&gcDryRun, "dry-run", false, "print what would be pruned without removing anything")

	worktreeCmd.AddCommand(worktreeLsCmd, worktreeGcCmd)
	rootCmd.AddCommand(worktreeCmd)
}

// buildGcFilter validates and converts CLI flags into a PruneFilter.
// Accepts both Go-native duration strings (e.g. "24h", "30m") and day suffixes
// ("7d") — the latter are not supported by time.ParseDuration directly.
func buildGcFilter() (worktree.PruneFilter, error) {
	filter := worktree.PruneFilter{
		Merged: gcMerged,
		Force:  gcForce,
		DryRun: gcDryRun,
	}
	if gcOlderThan != "" {
		d, err := parseHumanDuration(gcOlderThan)
		if err != nil {
			return worktree.PruneFilter{}, fmt.Errorf("--older-than %q: %w", gcOlderThan, err)
		}
		filter.OlderThan = d
	}
	// Require at least one criterion so `hc worktree gc` with no flags does
	// not wipe every Honeycomb worktree on disk.
	if filter.OlderThan == 0 && !filter.Merged {
		return worktree.PruneFilter{}, fmt.Errorf("at least one of --older-than or --merged is required")
	}
	return filter, nil
}

// parseHumanDuration extends time.ParseDuration with a "Nd" day suffix.
// "7d" parses to 7*24h. Everything else is delegated to time.ParseDuration.
func parseHumanDuration(s string) (time.Duration, error) {
	if strings.HasSuffix(s, "d") {
		var days int
		if _, err := fmt.Sscanf(s, "%dd", &days); err == nil && days >= 0 {
			return time.Duration(days) * 24 * time.Hour, nil
		}
	}
	return time.ParseDuration(s)
}

// cmdWorktreeList prints a tabular listing of Honeycomb-managed worktrees.
func cmdWorktreeList(ctx context.Context, out io.Writer) error {
	mgr, err := newWorktreeManagerFromCWD(ctx)
	if err != nil {
		return err
	}
	entries, err := mgr.List(ctx)
	if err != nil {
		return fmt.Errorf("list worktrees: %w", err)
	}
	if len(entries) == 0 {
		fmt.Fprintln(out, "No Honeycomb-managed worktrees found.") //nolint:errcheck
		return nil
	}

	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "BRANCH\tAGE\tMERGED\tPATH") //nolint:errcheck
	now := time.Now()
	for _, e := range entries {
		age := "-"
		if !e.ModTime.IsZero() {
			age = formatAge(now.Sub(e.ModTime))
		}
		merged := "no"
		if e.Merged {
			merged = "yes"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", e.Branch, age, merged, e.Path) //nolint:errcheck
	}
	return tw.Flush()
}

// cmdWorktreeGc runs Prune with the given filter and reports results.
func cmdWorktreeGc(ctx context.Context, out io.Writer, filter worktree.PruneFilter) error {
	mgr, err := newWorktreeManagerFromCWD(ctx)
	if err != nil {
		return err
	}
	pruned, pruneErr := mgr.Prune(ctx, filter)

	verb := "Removed"
	if filter.DryRun {
		verb = "Would remove"
	}
	if len(pruned) == 0 {
		fmt.Fprintln(out, "No worktrees matched the filter.") //nolint:errcheck
	} else {
		fmt.Fprintf(out, "%s %d worktree(s):\n", verb, len(pruned)) //nolint:errcheck
		for _, wt := range pruned {
			fmt.Fprintf(out, "  %s\t%s\n", wt.Branch, wt.Path) //nolint:errcheck
		}
	}
	return pruneErr
}

// newWorktreeManagerFromCWD resolves the main repository root via git and
// returns a Manager rooted there. Works from any subdirectory, including
// inside a linked worktree (--git-common-dir points to the main .git dir).
func newWorktreeManagerFromCWD(ctx context.Context) (*worktree.Manager, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("getwd: %w", err)
	}
	root, err := mainRepoRoot(ctx, cwd)
	if err != nil {
		return nil, err
	}
	return worktree.NewManager(root), nil
}

// mainRepoRoot returns the filesystem path of the main worktree (parent of the
// common .git directory). This is distinct from `git rev-parse --show-toplevel`,
// which returns the top of the linked worktree when invoked inside one.
func mainRepoRoot(ctx context.Context, dir string) (string, error) {
	out, err := exec.CommandContext(ctx, "git", "-C", dir, "rev-parse", "--path-format=absolute", "--git-common-dir").Output()
	if err != nil {
		return "", fmt.Errorf("git rev-parse --git-common-dir: %w", err)
	}
	gitDir := strings.TrimSpace(string(out))
	if gitDir == "" {
		return "", fmt.Errorf("git rev-parse --git-common-dir returned empty output")
	}
	return filepath.Dir(gitDir), nil
}

// formatAge renders a duration as a short human label: "3m", "2h", "5d".
func formatAge(d time.Duration) string {
	if d < time.Minute {
		return "<1m"
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	if d < 24*time.Hour {
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dd", int(d.Hours())/24)
}
