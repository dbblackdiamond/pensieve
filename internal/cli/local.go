package cli

import (
	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	memmeta "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// runLocal starts Pensieve with zero external dependencies: in-memory ledger,
// in-memory MetadataStore, in-memory queue. It serves the full ingest + replay
// surface over gRPC and REST.
func runLocal() error {
	cfg := LoadConfig()
	logging.Configure(logging.ParseLevel(cfg.LogLevel))
	logging.Logger().Info("starting pensieve", "mode", "local",
		"grpc", cfg.GRPCAddr, "http", cfg.HTTPAddr)

	ledger := memledger.New()
	procStore := memmeta.New()
	q := memq.New()
	ingest := ingestd.New(ingestd.Config{Ledger: ledger, Processing: procStore, Queue: q})
	svc := memoryapi.New(ingest, ledger)

	return serve(cfg, svc, procStore)
}
