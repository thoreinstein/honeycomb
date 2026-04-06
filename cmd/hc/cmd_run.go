package main

import (
	"github.com/spf13/cobra"
)

var runCmd = &cobra.Command{
	Use:   "run <ticket-id>",
	Short: "Run a ticket through the pipeline",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return cmdRun(contextFromFlags(cmd.Context()), args[0])
	},
}

func init() {
	rootCmd.AddCommand(runCmd)
}
