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

	// Safety: refuse to clobber an existing .honeycomb/ unless --force is set.
	if _, err := os.Stat(targetDir); err == nil {
		if !initForce {
			return fmt.Errorf(".honeycomb/ already exists; pass --force to overwrite")
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat %s: %w", targetDir, err)
	}

	writePipeline := !initPromptsOnly
	writePrompts := !initPipelineOnly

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

	printNextSteps(out)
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
// Output errors are treated as non-fatal — the scaffold has already succeeded by
// the time this runs, and progress text should never mask a real failure.
func printNextSteps(out io.Writer) {
	lines := []string{
		"",
		"Next steps:",
		"  1. Review .honeycomb/pipeline.toml and adjust stages, runners, and models.",
		"  2. Edit .honeycomb/prompts/*.md to customize each stage's behavior.",
		"  3. Run `hc up` to start the substrate, then `hc run <ticket-id>` to execute the pipeline.",
	}
	for _, line := range lines {
		fmt.Fprintln(out, line) //nolint:errcheck // best-effort guidance text
	}
}
