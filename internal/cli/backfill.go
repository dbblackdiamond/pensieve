package cli

import (
	"context"
	"flag"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/backfill"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	metapg "github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/timescaledb"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// backfillFlags holds the parsed `pensieve backfill` options.
type backfillFlags struct {
	stage       string
	heal        bool
	participant string
	from        string
	to          string
	limit       int
	priority    string
}

// registerBackfillFlags defines the backfill subcommand flags on fs.
func registerBackfillFlags(fs *flag.FlagSet) *backfillFlags {
	f := &backfillFlags{}
	fs.StringVar(&f.stage, "stage", "extraction", "stage to re-drive: vector|episode|extraction|graph_sync (re-drive mode)")
	fs.BoolVar(&f.heal, "heal", false, "heal mode: enroll ledger records missing a processing_state row (requires -participant)")
	fs.StringVar(&f.participant, "participant", "", "participant UUID (mandatory for -heal; optional filter otherwise)")
	fs.StringVar(&f.from, "from", "", "scan window start, RFC3339 (heal mode; default epoch)")
	fs.StringVar(&f.to, "to", "", "scan window end, RFC3339 (heal mode; default now)")
	fs.IntVar(&f.limit, "limit", 1000, "max records to re-drive per run (re-drive mode)")
	fs.StringVar(&f.priority, "priority", meta.PriorityNormal, "enrichment priority for re-enqueued records")
	return f
}

// runBackfill connects to Postgres and runs one backfill operation. NOTE on
// delivery: the re-enqueue targets the in-process memq, so re-driven tasks are
// seen only by in-process consumers. Cross-process delivery to a running server
// awaits the shared redpanda queue (carried forward from P2-8). Heal's
// InitProcessing, by contrast, is durable in Postgres immediately — so an operator
// can heal orphaned records now and let the server's normal reconciliation pick
// them up.
func runBackfill(f *backfillFlags) error {
	cfg := LoadConfig()
	logging.Configure(logging.ParseLevel(cfg.LogLevel))
	log := logging.Logger()

	if cfg.PostgresConnStr == "" {
		return fmt.Errorf("backfill: PENSIEVE_POSTGRES_CONNSTR is required")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, cfg.PostgresConnStr)
	if err != nil {
		return fmt.Errorf("backfill: connect postgres: %w", err)
	}
	defer pool.Close()

	procStore := metapg.New(pool)
	ledger := timescaledb.New(pool)
	if err := ledger.Bootstrap(ctx); err != nil {
		return fmt.Errorf("backfill: bootstrap ledger: %w", err)
	}
	q := memq.New()
	runner := backfill.New(procStore, ledger, q)

	if f.heal {
		participant, err := uuid.Parse(f.participant)
		if err != nil {
			return fmt.Errorf("backfill -heal requires a valid -participant UUID: %w", err)
		}
		from, to, err := parseWindow(f.from, f.to)
		if err != nil {
			return err
		}
		n, err := runner.Heal(ctx, participant, from, to, f.priority)
		if err != nil {
			return err
		}
		log.Info("backfill heal complete", "participant", participant, "healed", n,
			"note", "InitProcessing is durable; re-enqueue needs the shared queue (redpanda)")
		return nil
	}

	stage, err := parseStage(f.stage)
	if err != nil {
		return err
	}
	n, err := runner.RedriveStage(ctx, stage, f.priority, f.limit)
	if err != nil {
		return err
	}
	log.Info("backfill re-drive complete", "stage", stage, "enqueued", n,
		"note", "enqueued to in-process memq; cross-process delivery needs the shared queue (redpanda)")
	return nil
}

// parseWindow parses the optional -from/-to RFC3339 bounds, defaulting to
// [epoch, now).
func parseWindow(fromStr, toStr string) (time.Time, time.Time, error) {
	from := time.Unix(0, 0).UTC()
	to := time.Now().UTC()
	if fromStr != "" {
		t, err := time.Parse(time.RFC3339, fromStr)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("backfill -from: %w", err)
		}
		from = t
	}
	if toStr != "" {
		t, err := time.Parse(time.RFC3339, toStr)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("backfill -to: %w", err)
		}
		to = t
	}
	return from, to, nil
}

// parseStage maps a stage flag value to a meta.Stage, rejecting unknown stages.
func parseStage(s string) (meta.Stage, error) {
	switch meta.Stage(s) {
	case meta.StageVector, meta.StageEpisode, meta.StageExtraction, meta.StageGraphSync, meta.StageConsolidation:
		return meta.Stage(s), nil
	default:
		return "", fmt.Errorf("backfill: unknown -stage %q (want vector|episode|extraction|graph_sync|consolidation)", s)
	}
}
