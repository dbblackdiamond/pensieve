// Package cli is Pensieve's composition root and subcommand dispatcher. It is the
// only package that wires concrete adapters into the core. Dependencies point
// inward: adapters -> ports -> domain.
package cli

import (
	"flag"
	"fmt"
	"os"
)

const usage = "available commands: local, dev, migrate, backfill, reembed, resync-claims"

// Run parses the subcommand and dispatches to the matching run mode. It is the
// single entrypoint called by cmd/pensieve.
func Run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("no command provided; %s", usage)
	}

	cmd := os.Args[1]
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	configFile := fs.String("config", "", "path to a KEY=VALUE env config file")
	// backfill takes additional flags; register them before parsing so they are
	// recognized (and surfaced in -h) for that subcommand.
	var bfFlags *backfillFlags
	var reFlags *reembedFlags
	var rcFlags *resyncClaimsFlags
	if cmd == "backfill" {
		bfFlags = registerBackfillFlags(fs)
	}
	if cmd == "reembed" {
		reFlags = registerReembedFlags(fs)
	}
	if cmd == "resync-claims" {
		rcFlags = registerResyncClaimsFlags(fs)
	}
	if err := fs.Parse(os.Args[2:]); err != nil {
		return err
	}
	// A config file supplies env vars; explicit environment still wins.
	if *configFile != "" {
		if err := loadEnvFile(*configFile, false); err != nil {
			return err
		}
	}

	switch cmd {
	case "local":
		return runLocal()
	case "dev":
		return runDev()
	case "migrate":
		direction := "up"
		if fs.NArg() > 0 {
			direction = fs.Arg(0)
		}
		return runMigrate(direction)
	case "backfill":
		return runBackfill(bfFlags)
	case "reembed":
		return runReembed(reFlags)
	case "resync-claims":
		return runResyncClaims(rcFlags)
	default:
		return fmt.Errorf("unknown command %q; %s", cmd, usage)
	}
}
