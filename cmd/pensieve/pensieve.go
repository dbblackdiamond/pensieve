// Command pensieve is the entrypoint for the Pensieve timeseries-native
// episodic memory system. It delegates all subcommand dispatch to internal/cli.
package main

import (
	"log"

	"github.com/dbblackdiamond/pensieve/internal/cli"
)

func main() {
	if err := cli.Run(); err != nil {
		log.Fatalf("pensieve exiting with error: %s", err)
	}
}
