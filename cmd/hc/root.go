package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	tea "charm.land/bubbletea/v2"
	"github.com/theappiary/honeycomb/internal/config"
	hclog "github.com/theappiary/honeycomb/internal/log"
	"github.com/theappiary/honeycomb/internal/substrate"
	"github.com/theappiary/honeycomb/internal/tui"
)

var (
	jsonFlag bool
	verbose  bool
)

var rootCmd = &cobra.Command{
	Use:           "hc",
	Short:         "Honeycomb — AI development pipeline",
	SilenceUsage:  true,
	SilenceErrors: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		if !isTerminal() {
			return fmt.Errorf("TUI requires an interactive terminal; run `hc --help` for CLI usage")
		}
		return cmdTUI(contextFromFlags(cmd.Context()))
	},
}

func init() {
	rootCmd.PersistentFlags().BoolVar(&jsonFlag, "json", false, "Output structured logs as JSON")
	rootCmd.PersistentFlags().BoolVarP(&verbose, "verbose", "v", false, "Verbose logging (debug level)")
}

// contextFromFlags builds an slog logger from the persistent flags and returns
// a context with the logger stored via the internal/log package.
func contextFromFlags(ctx context.Context) context.Context {
	level := slog.LevelInfo
	if verbose {
		level = slog.LevelDebug
	}
	logger := hclog.New(os.Stderr, hclog.Options{
		JSON:  jsonFlag,
		Level: level,
	})
	slog.SetDefault(logger)
	return hclog.NewContext(ctx, logger)
}

// isTerminal reports whether stdin is connected to a terminal.
func isTerminal() bool {
	fi, err := os.Stdin.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

// cmdTUI starts the substrate (if not already running), then launches
// the interactive Bubbletea TUI. Tears down the substrate on exit if
// we started it.
func cmdTUI(ctx context.Context) error {
	cfg, err := config.Resolve()
	if err != nil {
		return err
	}

	if err := cfg.EnsureDataDirs(); err != nil {
		return err
	}

	mgr := substrate.NewManager(cfg)
	weStarted := false

	// Start substrate if it's not already running.
	if !isSubstrateRunning(cfg) {
		lockFile, err := acquireLock(cfg)
		if err != nil {
			return err
		}
		defer lockFile.Close() //nolint:errcheck

		if err := mgr.Up(ctx); err != nil {
			return fmt.Errorf("substrate up: %w", err)
		}
		weStarted = true
		defer func() {
			if err := mgr.Down(ctx); err != nil {
				fmt.Fprintf(os.Stderr, "substrate down: %v\n", err)
			}
		}()
	}

	p := tea.NewProgram(tui.New())
	_, err = p.Run()

	_ = weStarted // will be used for status display in later tickets
	return err
}
