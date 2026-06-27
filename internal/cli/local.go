package cli

import (
	"time"

	"github.com/dbblackdiamond/pensieve/internal/beliefd"
	"github.com/dbblackdiamond/pensieve/internal/causald"
	causalrules "github.com/dbblackdiamond/pensieve/internal/causald/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/embedd"
	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/stub"
	"github.com/dbblackdiamond/pensieve/internal/enrichd"
	extractstub "github.com/dbblackdiamond/pensieve/internal/enrichd/extractor/stub"
	"github.com/dbblackdiamond/pensieve/internal/episoded"
	"github.com/dbblackdiamond/pensieve/internal/episoded/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	consolidatestub "github.com/dbblackdiamond/pensieve/internal/consolidated/summarizer/stub"
	"github.com/dbblackdiamond/pensieve/internal/graphd"
	"github.com/dbblackdiamond/pensieve/internal/graphsync"
	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	beliefmem "github.com/dbblackdiamond/pensieve/internal/repo/belief/mem"
	causalmem "github.com/dbblackdiamond/pensieve/internal/repo/causal/mem"
	conmem "github.com/dbblackdiamond/pensieve/internal/repo/consolidated/mem"
	enmem "github.com/dbblackdiamond/pensieve/internal/repo/enrichment/mem"
	epmem "github.com/dbblackdiamond/pensieve/internal/repo/episode/mem"
	graphmem "github.com/dbblackdiamond/pensieve/internal/repo/graph/mem"
	memmeta "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memsem "github.com/dbblackdiamond/pensieve/internal/repo/semantic/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// runLocal starts Pensieve with zero external dependencies: in-memory ledger,
// MetadataStore, episode + semantic stores, queue, and a stub embedder. It serves
// the ingest + replay surface over gRPC/REST and runs the episode + embed
// enrichment daemons in-process against the in-memory consumer-group queue.
// localTick is the re-drive cadence for the Phase-4 daemons in local mode — short,
// so manual iteration sees causal/belief/graph projections settle within seconds.
const localTick = 2 * time.Second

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
	// Phase 4 companion stores + the shared graph-sync outbox (the in-memory stand-in
	// for the single graph_sync_events table the producers write and graphd drains).
	outbox := graphsync.NewMemOutbox()
	enrichStore.SetOutbox(outbox)
	causalStore := causalmem.New(procStore)
	causalStore.SetOutbox(outbox)
	beliefStore := beliefmem.New(procStore)
	beliefStore.SetOutbox(outbox)
	graphStore := graphmem.New()
	consStore := conmem.New()
	consStore.SetOutbox(outbox)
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
	// Phase 4 daemons: causal linking, belief promotion/supersession, graph sync.
	// Local uses short re-drive intervals for fast iteration: beliefd's sweep heals
	// the enrichd->beliefd ordering quickly, and causald's cold revisit + graphd's
	// drain keep the in-memory projections current within a couple of seconds.
	causals := causald.New(causald.Config{
		Consumer: q, Timeline: ledger, Episodes: episodeStore, Store: causalStore,
		Proc: procStore, Detector: causalrules.New(), ColdInterval: localTick,
	})
	beliefs := beliefd.New(beliefd.Config{
		Consumer: q, Timeline: ledger, Claims: enrichStore, Store: beliefStore, Proc: procStore,
		SweepInterval: localTick,
	})
	graphs := graphd.New(graphd.Config{Outbox: outbox, Graph: graphStore, Proc: procStore, PollInterval: localTick})

	// Phase 5: the consolidation daemon (episode-lease summarizer) + the retrieval-primitive
	// API. The retriever composes every read path (timeline/semantic/causal/belief/graph/
	// consolidated) the external orchestrator calls; reinforcement bumps salience.
	consolidator := consolidated.New(consolidated.Config{
		Episodes: episodeStore, Timeline: ledger, Store: consStore,
		Summarizer: consolidatestub.New(), Lease: consolidated.NewMemLease(),
		Watermark: cfg.EpisodeIdleTimeout, Poll: localTick,
	})
	retriever := retrieval.New(retrieval.Config{
		Embedder: embedder, Semantic: semanticStore, Timeline: ledger, Episodes: episodeStore,
		Proc: procStore, Causal: causalStore, Belief: beliefStore, Graph: graphStore,
		EpisodeByID: episodeStore, Consolidated: consStore,
	})
	api := retrievalAPI{Retriever: retriever, Reinforce: procStore}

	return serve(cfg, svc, api, procStore, episodes, embeds, enrichers, causals, beliefs, graphs, consolidator)
}
