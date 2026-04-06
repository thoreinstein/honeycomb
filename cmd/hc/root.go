package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	tea "charm.land/bubbletea/v2"
	hclog "github.com/theappiary/honeycomb/internal/log"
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

// cmdTUI launches the interactive Bubbletea TUI.
func cmdTUI(_ context.Context) error {
	p := tea.NewProgram(tui.New())
	_, err := p.Run()
	return err
}
