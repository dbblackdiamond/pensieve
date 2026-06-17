package cli

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	metapg "github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/timescaledb"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// runDev starts Pensieve against the external stack: the TimescaleDB ledger and
// the Postgres MetadataStore (co-located in one instance for the MVP), with an
// in-memory queue (Redpanda lands in Phase 2). The MetadataStore schema must be
// applied first via `pensieve migrate up`; the ledger DDL is bootstrapped here.
func runDev() error {
	cfg := LoadConfig()
	logging.Configure(logging.ParseLevel(cfg.LogLevel))
	log := logging.Logger()
	log.Info("starting pensieve", "mode", "dev", "grpc", cfg.GRPCAddr, "http", cfg.HTTPAddr)

	if cfg.PostgresConnStr == "" {
		return fmt.Errorf("dev mode: PENSIEVE_POSTGRES_CONNSTR is required")
	}

	// One pool serves both the TimescaleDB ledger and the Postgres MetadataStore:
	// the MVP co-locates them in a single instance (plan §4). Phase 2 separates
	// them (and points the ledger at QuestDB) by giving each its own pool/DSN.
	// Operational prerequisite: run `pensieve migrate up` first to create
	// processing_state, else the first ingest fails on InitProcessing.
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, cfg.PostgresConnStr)
	if err != nil {
		return fmt.Errorf("dev: connect postgres: %w", err)
	}
	defer pool.Close()

	ledger := timescaledb.New(pool)
	if err := ledger.Bootstrap(ctx); err != nil {
		return fmt.Errorf("dev: bootstrap ledger: %w", err)
	}
	procStore := metapg.New(pool)
	q := memq.New()

	ingest := ingestd.New(ingestd.Config{Ledger: ledger, Processing: procStore, Queue: q})
	svc := memoryapi.New(ingest, ledger)

	return serve(cfg, svc, procStore)
}
