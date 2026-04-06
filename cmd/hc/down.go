package main

import (
	"github.com/spf13/cobra"
)

var downCmd = &cobra.Command{
	Use:   "down",
	Short: "Stop the substrate services",
	RunE: func(cmd *cobra.Command, args []string) error {
		return cmdDown(contextFromFlags(cmd.Context()))
	},
}

func init() {
	rootCmd.AddCommand(downCmd)
}
