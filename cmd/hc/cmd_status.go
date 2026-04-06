package main

import (
	"github.com/spf13/cobra"
)

var statusCmd = &cobra.Command{
	Use:   "status",
	Short: "Show substrate service status",
	RunE: func(cmd *cobra.Command, args []string) error {
		return cmdStatus(contextFromFlags(cmd.Context()))
	},
}

func init() {
	rootCmd.AddCommand(statusCmd)
}
