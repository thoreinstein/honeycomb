package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/spf13/cobra"

	hclog "github.com/theappiary/honeycomb/internal/log"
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

// cmdTUI is a placeholder for the interactive TUI mode.
func cmdTUI(_ context.Context) error {
	return nil
}
