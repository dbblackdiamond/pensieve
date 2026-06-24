package cli

import (
	"github.com/dbblackdiamond/pensieve/internal/embedd"
	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/stub"
	"github.com/dbblackdiamond/pensieve/internal/enrichd"
	extractstub "github.com/dbblackdiamond/pensieve/internal/enrichd/extractor/stub"
	"github.com/dbblackdiamond/pensieve/internal/episoded"
	"github.com/dbblackdiamond/pensieve/internal/episoded/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	enmem "github.com/dbblackdiamond/pensieve/internal/repo/enrichment/mem"
	epmem "github.com/dbblackdiamond/pensieve/internal/repo/episode/mem"
	memmeta "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memsem "github.com/dbblackdiamond/pensieve/internal/repo/semantic/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// runLocal starts Pensieve with zero external dependencies: in-memory ledger,
// MetadataStore, episode + semantic stores, queue, and a stub embedder. It serves
// the ingest + replay surface over gRPC/REST and runs the episode + embed
// enrichment daemons in-process against the in-memory consumer-group queue.
func runLocal() error {
	cfg := LoadConfig()
	logging.Configure(logging.ParseLevel(cfg.LogLevel))
	logging.Logger().Info("starting pensieve", "mode", "local",
		"grpc", cfg.GRPCAddr, "http", cfg.HTTPAddr)

	ledger := memledger.New()
	procStore := memmeta.New()
	episodeStore := epmem.New()
	semanticStore := memsem.New()
	enrichStore := enmem.New(procStore)
	q := memq.New()
	embedder := stub.New(cfg.EmbeddingDim)

	ingest := ingestd.New(ingestd.Config{Ledger: ledger, Processing: procStore, Queue: q})
	svc := memoryapi.New(ingest, ledger)

	episodes := episoded.New(episoded.Config{
		Consumer: q, Resolver: ledger, Ledger: ledger, Episodes: episodeStore,
		Proc: procStore, Detector: rules.New(), IdleTimeout: cfg.EpisodeIdleTimeout,
	})
	embeds := embedd.New(embedd.Config{
		Consumer: q, Resolver: ledger, Embedder: embedder, Store: semanticStore, Proc: procStore,
	})
	enrichers := enrichd.New(enrichd.Config{
		Consumer: q, Resolver: ledger, Extractor: extractstub.New(), Store: enrichStore,
	})

	return serve(cfg, svc, procStore, episodes, embeds, enrichers)
}
