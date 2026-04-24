package main

import (
	"github.com/spf13/cobra"
)

var upCmd = &cobra.Command{
	Use:   "up",
	Short: "Run the substrate and honeycomb daemon in the foreground",
	Long: `Starts the substrate services (Dolt SQL + embedded NNTP) AND the
honeycomb broker in daemon mode. The daemon stays alive after startup,
watching the repo's control newsgroup for RUN_REQUEST articles posted by
` + "`hc run`" + ` clients and driving each through the configured pipeline.

Background agents (PR poller, PR comments agent, merge cleanup agent,
PR auto-opener) are hosted by the daemon so they keep running between
pipeline runs — this is what enables post-merge cleanup to fire even
when the operator has already walked away from the original ` + "`hc run`" + `.

On startup the daemon also rehydrates any runs whose PRs merged while
it was offline, so the merge cleanup agent's state machine can resume
from the correct phase.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		return cmdUp(contextFromFlags(cmd.Context()))
	},
}

func init() {
	rootCmd.AddCommand(upCmd)
}
