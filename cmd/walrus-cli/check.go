package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

type checkResult struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

var checkCmd = &cobra.Command{
	Use:   "check",
	Short: "Check configured source and sink connections via the daemon",
	RunE: func(cmd *cobra.Command, args []string) error {
		var results []checkResult
		if err := getJSON("/api/v1/check", &results); err != nil {
			return err
		}

		failed := false
		for _, r := range results {
			if r.Detail != "" {
				fmt.Printf("%s %s (%s)\n", r.Name, r.Status, r.Detail)
			} else {
				fmt.Printf("%s %s\n", r.Name, r.Status)
			}
			if r.Status != "ok" {
				failed = true
			}
		}
		if failed {
			os.Exit(1)
		}
		return nil
	},
}
