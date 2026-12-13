package main

import (
	"encoding/json"
	"fmt"
	"net/url"

	"github.com/spf13/cobra"
)

var discoverTable string

var discoverCmd = &cobra.Command{
	Use:   "discover",
	Short: "Show a table schema from the source via the daemon",
	RunE: func(cmd *cobra.Command, args []string) error {
		var out any
		path := "/api/v1/discover?table=" + url.QueryEscape(discoverTable)
		if err := getJSON(path, &out); err != nil {
			return err
		}

		b, err := json.MarshalIndent(out, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(b))
		return nil
	},
}

func init() {
	discoverCmd.Flags().StringVar(&discoverTable, "table", "orders", "table name (or schema.table)")
}
