package main

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/theappiary/honeycomb/internal/defaults"
)

var (
	initForce        bool
	initPipelineOnly bool
	initPromptsOnly  bool
)

var initCmd = &cobra.Command{
	Use:   "init",
	Short: "Scaffold a .honeycomb/ directory in the current repo",
	Long: `Initialize a Honeycomb configuration in the current directory.

Creates .honeycomb/pipeline.toml and .honeycomb/prompts/*.md, seeded
from the embedded defaults. Refuses to overwrite an existing
.honeycomb/ directory unless --force is passed.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		return runInit(cmd.OutOrStdout(), ".")
	},
}

func init() {
	initCmd.Flags().BoolVar(&initForce, "force", false, "Overwrite an existing .honeycomb/ directory")
	initCmd.Flags().BoolVar(&initPipelineOnly, "pipeline-only", false, "Write only pipeline.toml (skip prompts)")
	initCmd.Flags().BoolVar(&initPromptsOnly, "prompts-only", false, "Write only prompts/ (skip pipeline.toml)")
	rootCmd.AddCommand(initCmd)
}

// runInit performs the scaffold operation in the given working directory.
// It writes to out for user-facing feedback so tests can capture the output.
func runInit(out io.Writer, workDir string) error {
	if initPipelineOnly && initPromptsOnly {
		return fmt.Errorf("--pipeline-only and --prompts-only are mutually exclusive")
	}

	targetDir := filepath.Join(workDir, ".honeycomb")
	promptsDir := filepath.Join(targetDir, "prompts")

	writePipeline := !initPromptsOnly
	writePrompts := !initPipelineOnly

	// Safety: refuse to clobber an existing .honeycomb/ unless --force is set.
	// With --force, remove the relevant paths entirely so stale files from
	// older defaults do not linger after renames or removals upstream.
	//
	// If .honeycomb exists but is not a directory (e.g. the user dropped a
	// file there by accident), scoped removal via ReadDir would fail with
	// ENOTDIR — so when --force is passed we unconditionally RemoveAll the
	// path and let MkdirAll rebuild it as a directory. Scoped --force flags
	// don't meaningfully apply to a non-directory path.
	if info, err := os.Stat(targetDir); err == nil {
		if !initForce {
			return fmt.Errorf(".honeycomb/ already exists; pass --force to overwrite")
		}
		if !info.IsDir() {
			if err := os.RemoveAll(targetDir); err != nil {
				return fmt.Errorf("remove %s: %w", targetDir, err)
			}
		} else if err := removeForRewrite(targetDir, promptsDir, writePipeline, writePrompts); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat %s: %w", targetDir, err)
	}

	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return fmt.Errorf("create %s: %w", targetDir, err)
	}

	if writePipeline {
		pipelinePath := filepath.Join(targetDir, "pipeline.toml")
		if err := copyEmbeddedFile("pipeline.toml", pipelinePath); err != nil {
			return err
		}
		// Progress messages are best-effort; a failure to print should not
		// fail the scaffold after files have already been written.
		fmt.Fprintf(out, "wrote %s\n", pipelinePath) //nolint:errcheck
	}

	if writePrompts {
		if err := os.MkdirAll(promptsDir, 0o755); err != nil {
			return fmt.Errorf("create %s: %w", promptsDir, err)
		}

		entries, err := fs.ReadDir(defaults.FS, "prompts")
		if err != nil {
			return fmt.Errorf("read embedded prompts: %w", err)
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".md") {
				continue
			}
			src := "prompts/" + e.Name()
			dst := filepath.Join(promptsDir, e.Name())
			if err := copyEmbeddedFile(src, dst); err != nil {
				return err
			}
			fmt.Fprintf(out, "wrote %s\n", dst) //nolint:errcheck // best-effort progress message
		}
	}

	printNextSteps(out, writePipeline, writePrompts)
	return nil
}

// removeForRewrite wipes whichever parts of an existing .honeycomb/ directory
// we are about to rewrite, so that stale files from older defaults do not
// survive a --force re-scaffold.
//
//   - default (pipeline + prompts): remove the entire .honeycomb/ directory.
//   - --pipeline-only: remove only the top-level files so a stale pipeline.toml
//     or sibling file goes away, but preserve prompts/ the user may have
//     edited outside the scope of this run.
//   - --prompts-only: remove the prompts/ subdirectory so obsolete prompt
//     files are dropped, but leave pipeline.toml alone.
func removeForRewrite(targetDir, promptsDir string, writePipeline, writePrompts bool) error {
	switch {
	case writePipeline && writePrompts:
		if err := os.RemoveAll(targetDir); err != nil {
			return fmt.Errorf("remove %s: %w", targetDir, err)
		}
	case writePipeline:
		entries, err := os.ReadDir(targetDir)
		if err != nil {
			return fmt.Errorf("read %s: %w", targetDir, err)
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			p := filepath.Join(targetDir, e.Name())
			if err := os.Remove(p); err != nil {
				return fmt.Errorf("remove %s: %w", p, err)
			}
		}
	case writePrompts:
		if err := os.RemoveAll(promptsDir); err != nil {
			return fmt.Errorf("remove %s: %w", promptsDir, err)
		}
	}
	return nil
}

// copyEmbeddedFile copies a file from the embedded defaults FS to dst on disk,
// creating it with 0o644 permissions. Overwrites any existing file at dst.
func copyEmbeddedFile(embeddedPath, dst string) error {
	content, err := defaults.FS.ReadFile(embeddedPath)
	if err != nil {
		return fmt.Errorf("read embedded %s: %w", embeddedPath, err)
	}
	if err := os.WriteFile(dst, content, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", dst, err)
	}
	return nil
}

// printNextSteps renders the onboarding guidance shown after a successful init.
// The pipeline and prompts steps are listed only when the corresponding files
// were actually written, so --pipeline-only and --prompts-only don't tell the
// user to edit files they explicitly skipped. Output errors are treated as
// non-fatal — the scaffold has already succeeded by the time this runs, and
// progress text should never mask a real failure.
func printNextSteps(out io.Writer, wrotePipeline, wrotePrompts bool) {
	lines := []string{"", "Next steps:"}
	step := 1
	if wrotePipeline {
		lines = append(lines, fmt.Sprintf("  %d. Review .honeycomb/pipeline.toml and adjust stages, runners, and models.", step))
		step++
	}
	if wrotePrompts {
		lines = append(lines, fmt.Sprintf("  %d. Edit .honeycomb/prompts/*.md to customize each stage's behavior.", step))
		step++
	}
	lines = append(lines, fmt.Sprintf("  %d. Run `hc up` to start the substrate, then `hc run <ticket-id>` to execute the pipeline.", step))
	for _, line := range lines {
		fmt.Fprintln(out, line) //nolint:errcheck // best-effort guidance text
	}
}
