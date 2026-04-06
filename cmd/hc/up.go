package main

import (
	"github.com/spf13/cobra"
)

var upCmd = &cobra.Command{
	Use:   "up",
	Short: "Start the substrate services (foreground)",
	RunE: func(cmd *cobra.Command, args []string) error {
		return cmdUp(contextFromFlags(cmd.Context()))
	},
}

func init() {
	rootCmd.AddCommand(upCmd)
}
