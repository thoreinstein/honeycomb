package main

import (
	"github.com/spf13/cobra"
)

// runForeground, when set via --foreground, bypasses the daemon and
// runs the full pipeline in-process for the duration of the command.
// The foreground path is the legacy behaviour pre-daemonization; it
// exists so operators without a running daemon (tests, offline
// debugging, single-shot dev loops) can still drive a ticket end-to-
// end without starting `hc up` first.
var runForeground bool

var runCmd = &cobra.Command{
	Use:   "run <ticket-id>",
	Short: "Submit a ticket to the honeycomb daemon (or run in-process with --foreground)",
	Long: `By default, submits a RUN_REQUEST to the honeycomb daemon
(started by ` + "`hc up`" + `) and exits; the daemon drives the pipeline and
persists progress so the client doesn't need to stay attached.

With --foreground, starts the substrate and runs the pipeline in-
process until completion. Useful for tests, offline debugging, or a
one-shot dev loop that doesn't want to keep a daemon running.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		ctx := contextFromFlags(cmd.Context())
		if runForeground {
			return cmdRun(ctx, args[0])
		}
		return cmdRunClient(ctx, args[0])
	},
}

func init() {
	runCmd.Flags().BoolVar(&runForeground, "foreground", false,
		"Run the pipeline in-process instead of submitting to the daemon (legacy behaviour; starts and stops its own substrate)")
	rootCmd.AddCommand(runCmd)
}
