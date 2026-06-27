package cli

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	embeddingpb "example.com/embedding/v1alpha1"

	"github.com/dbblackdiamond/pensieve/internal/beliefd"
	"github.com/dbblackdiamond/pensieve/internal/beliefd/supersession"
	supersessionllm "github.com/dbblackdiamond/pensieve/internal/beliefd/supersession/llm"
	"github.com/dbblackdiamond/pensieve/internal/causald"
	causalllm "github.com/dbblackdiamond/pensieve/internal/causald/detector/llm"
	causalrules "github.com/dbblackdiamond/pensieve/internal/causald/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	consolidatellm "github.com/dbblackdiamond/pensieve/internal/consolidated/summarizer/llm"
	consolidatestub "github.com/dbblackdiamond/pensieve/internal/consolidated/summarizer/stub"
	"github.com/dbblackdiamond/pensieve/internal/embedd"
	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/embeddingsvc"
	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/stub"
	"github.com/dbblackdiamond/pensieve/internal/enrichd"
	"github.com/dbblackdiamond/pensieve/internal/enrichd/extractor/llm"
	extractstub "github.com/dbblackdiamond/pensieve/internal/enrichd/extractor/stub"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/episoded"
	"github.com/dbblackdiamond/pensieve/internal/episoded/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/graphd"
	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	beliefpg "github.com/dbblackdiamond/pensieve/internal/repo/belief/postgres"
	causalpg "github.com/dbblackdiamond/pensieve/internal/repo/causal/postgres"
	conpg "github.com/dbblackdiamond/pensieve/internal/repo/consolidated/postgres"
	enpg "github.com/dbblackdiamond/pensieve/internal/repo/enrichment/postgres"
	episodepg "github.com/dbblackdiamond/pensieve/internal/repo/episode/postgres"
	graphmem "github.com/dbblackdiamond/pensieve/internal/repo/graph/mem"
	graphneo4j "github.com/dbblackdiamond/pensieve/internal/repo/graph/neo4j"
	gspg "github.com/dbblackdiamond/pensieve/internal/repo/graphsync/postgres"
	metapg "github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/repo/semantic/pgvector"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/timescaledb"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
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
	episodeStore := episodepg.New(pool)
	semanticStore := pgvector.New(pool)
	enrichStore := enpg.New(pool)
	// Phase 4 stores: causal links + bi-temporal belief over the same Postgres
	// MetadataStore; the graph-sync outbox is the real graph_sync_events table (read by
	// graphd through the Postgres reader), so producers and consumer share one stream.
	causalStore := causalpg.New(pool)
	beliefStore := beliefpg.New(pool)
	consStore := conpg.New(pool)
	outboxReader := gspg.New(pool)
	graphStore, graphClose, err := newGraphStore(ctx, cfg)
	if err != nil {
		return err
	}
	defer graphClose()
	q := memq.New()

	embedder, embClose, err := newEmbedder(ctx, cfg)
	if err != nil {
		return err
	}
	defer embClose()

	ingest := ingestd.New(ingestd.Config{Ledger: ledger, Processing: procStore, Queue: q})
	svc := memoryapi.New(ingest, ledger)

	// Async enrichment daemons consume the in-memory consumer-group queue. (The
	// Redpanda queue adapter is carried forward; memq runs both groups in-process.)
	episodes := episoded.New(episoded.Config{
		Consumer: q, Resolver: ledger, Ledger: ledger, Episodes: episodeStore,
		Proc: procStore, Detector: rules.New(), IdleTimeout: cfg.EpisodeIdleTimeout,
	})
	embeds := embedd.New(embedd.Config{
		Consumer: q, Resolver: ledger, Embedder: embedder, Store: semanticStore, Proc: procStore,
	})
	// Phase 3: the extraction daemon. The extractor is the real OpenAI-compatible
	// LLM when configured, else the deterministic stub (mirrors embedd's
	// stub-vs-service swap) — so the dev path stays runnable without a model.
	enrichers := enrichd.New(enrichd.Config{
		Consumer: q, Resolver: ledger, Extractor: newExtractor(cfg), Store: enrichStore,
	})

	// Phase 4 daemons. causald links later→earlier records (rules or LLM detector);
	// beliefd promotes/supersedes claims into bi-temporal assertions (lexical or LLM
	// decider); graphd drains the Postgres graph_sync_events outbox into the graph
	// store, flipping graph_sync_status once a record has no pending event left.
	causals := causald.New(causald.Config{
		Consumer: q, Timeline: ledger, Episodes: episodeStore, Store: causalStore,
		Proc: procStore, Detector: newCausalDetector(cfg),
	})
	beliefs := beliefd.New(beliefd.Config{
		Consumer: q, Timeline: ledger, Claims: enrichStore, Store: beliefStore, Proc: procStore,
		Decider: newSupersessionDecider(cfg),
	})
	graphs := graphd.New(graphd.Config{Outbox: outboxReader, Graph: graphStore, Proc: procStore})

	// Phase 5: consolidation daemon + retrieval-primitive API (see local.go for the rationale).
	// The summarizer is the deterministic stub; an LLM summarizer is a dev drop-in behind the
	// same port (carried forward alongside the other LLM backends).
	consolidator := consolidated.New(consolidated.Config{
		Episodes: episodeStore, Timeline: ledger, Store: consStore,
		Summarizer: newSummarizer(cfg),
		// Cross-process per-episode lease (multi-replica dev): Postgres pg_try_advisory_lock.
		Lease:     conpg.NewAdvisoryLease(pool),
		Watermark: cfg.EpisodeIdleTimeout,
	})
	retriever := retrieval.New(retrieval.Config{
		Embedder: embedder, Semantic: semanticStore, Timeline: ledger, Episodes: episodeStore,
		Proc: procStore, Causal: causalStore, Belief: beliefStore, Graph: graphStore,
		EpisodeByID: episodeStore, Consolidated: consStore,
	})
	api := retrievalAPI{Retriever: retriever, Reinforce: procStore}

	return serve(cfg, svc, api, procStore, episodes, embeds, enrichers, causals, beliefs, graphs, consolidator)
}

// newGraphStore selects the graph projection backend: the Neo4j adapter (multi-hop,
// bootstrapped) when PENSIEVE_NEO4J_URI is set, otherwise the in-memory graph store so
// the dev path stays runnable without Neo4j (single-hop only — multi-hop is a Neo4j
// capability). The returned close func releases the Neo4j driver.
func newGraphStore(ctx context.Context, cfg *Config) (graph.Store, func(), error) {
	log := logging.Logger()
	if cfg.Neo4jURI == "" {
		log.Info("graph store: in-memory (PENSIEVE_NEO4J_URI unset; single-hop only)")
		return graphmem.New(), func() {}, nil
	}
	store, err := graphneo4j.New(ctx, graphneo4j.Config{
		URI: cfg.Neo4jURI, Username: cfg.Neo4jUser, Password: cfg.Neo4jPassword, Database: cfg.Neo4jDatabase,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("dev: connect neo4j %q: %w", cfg.Neo4jURI, err)
	}
	if err := store.Bootstrap(ctx); err != nil {
		_ = store.Close(context.Background())
		return nil, nil, fmt.Errorf("dev: bootstrap neo4j: %w", err)
	}
	log.Info("graph store: neo4j", "uri", cfg.Neo4jURI)
	return store, func() { _ = store.Close(context.Background()) }, nil
}

// newCausalDetector selects causald's detector: the OpenAI-compatible LLM at the
// Extract* endpoint when PENSIEVE_CAUSAL_DETECTOR=llm, otherwise the lexical rules
// detector. A misconfigured LLM falls back to rules with a warning (detection is
// best-effort and recoverable on the cold-path revisit).
func newCausalDetector(cfg *Config) causald.Detector {
	log := logging.Logger()
	if !strings.EqualFold(cfg.CausalDetector, "llm") {
		return causalrules.New()
	}
	d, err := causalllm.New(causalllm.Config{
		BaseURL: cfg.ExtractBaseURL, Model: cfg.ExtractModel, APIKey: cfg.ExtractAPIKey, Timeout: cfg.ExtractTimeout,
	})
	if err != nil {
		log.Warn("causal detector: LLM misconfigured, falling back to rules", "error", err)
		return causalrules.New()
	}
	log.Info("causal detector: OpenAI-compatible LLM", "base_url", cfg.ExtractBaseURL, "model", cfg.ExtractModel)
	return d
}

// newSupersessionDecider selects beliefd's supersession decider: the OpenAI-compatible
// LLM at the Extract* endpoint when PENSIEVE_SUPERSESSION_DECIDER=llm, otherwise an
// untyped nil so beliefd applies its own default (supersession.Deterministic). The
// return type is the interface (not *Decider) so a fallback is a TRUE nil, not a
// typed-nil that would defeat beliefd's `decider == nil` check.
func newSupersessionDecider(cfg *Config) supersession.Decider {
	log := logging.Logger()
	if !strings.EqualFold(cfg.SupersessionDecider, "llm") {
		return nil // beliefd defaults to supersession.Deterministic
	}
	d, err := supersessionllm.New(supersessionllm.Config{
		BaseURL: cfg.ExtractBaseURL, Model: cfg.ExtractModel, APIKey: cfg.ExtractAPIKey, Timeout: cfg.ExtractTimeout,
	})
	if err != nil {
		log.Warn("supersession decider: LLM misconfigured, falling back to deterministic", "error", err)
		return nil
	}
	log.Info("supersession decider: OpenAI-compatible LLM", "base_url", cfg.ExtractBaseURL, "model", cfg.ExtractModel)
	return d
}

// newSummarizer selects the consolidation summarizer: the OpenAI-compatible LLM at the
// Extract* endpoint when PENSIEVE_SUMMARIZER=llm, otherwise the deterministic extractive stub
// (which keeps the dev path runnable without a model). A misconfigured LLM (e.g. the base URL
// unset, or a bad URL) falls back to the stub with a warning rather than failing startup —
// consolidation is best-effort and retried on the next poll.
func newSummarizer(cfg *Config) consolidated.Summarizer {
	log := logging.Logger()
	if !strings.EqualFold(cfg.Summarizer, "llm") {
		return consolidatestub.New()
	}
	s, err := consolidatellm.New(consolidatellm.Config{
		BaseURL: cfg.ExtractBaseURL, Model: cfg.ExtractModel, APIKey: cfg.ExtractAPIKey, Timeout: cfg.ExtractTimeout,
	})
	if err != nil {
		log.Warn("summarizer: LLM misconfigured, falling back to stub", "error", err)
		return consolidatestub.New()
	}
	log.Info("summarizer: OpenAI-compatible LLM", "base_url", cfg.ExtractBaseURL, "model", cfg.ExtractModel)
	return s
}

// newEmbedder selects the embedding backend: the real embedding service when
// PENSIEVE_EMBEDDING_ADDR is set, otherwise the deterministic stub (which keeps the
// dev path runnable without the service). The returned close func releases any
// gRPC connection.
func newEmbedder(ctx context.Context, cfg *Config) (embedd.Embedder, func(), error) {
	log := logging.Logger()
	if cfg.EmbeddingAddr == "" {
		log.Info("embedder: stub (PENSIEVE_EMBEDDING_ADDR unset)", "dim", cfg.EmbeddingDim)
		return stub.New(cfg.EmbeddingDim), func() {}, nil
	}
	// TLS uses the hostname in EmbeddingAddr as the server name. TODO: add a
	// ServerName / custom-CA override when the endpoint is an IP or LB name that
	// doesn't match the certificate, or when mutual TLS is required.
	creds := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if cfg.EmbeddingInsecure {
		creds = insecure.NewCredentials()
	}
	// grpc.NewClient is non-blocking: a bad address/options errors here, but a
	// connection failure surfaces on the first RPC (the ListModels call in New).
	conn, err := grpc.NewClient(cfg.EmbeddingAddr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, nil, fmt.Errorf("dev: configure embedding client %q: %w", cfg.EmbeddingAddr, err)
	}
	// The same gRPC connection serves the Tokenizer service, so Embed splits long text
	// by ACTUAL model tokens (exact) instead of a character estimate.
	tokenizer := embeddingsvc.NewGRPCTokenizer(embeddingpb.NewTokenizerClient(conn))
	e, err := embeddingsvc.New(ctx, embeddingpb.NewEmbeddingClient(conn), cfg.EmbeddingModel,
		embeddingsvc.WithMaxTokens(cfg.EmbeddingMaxTokens),
		embeddingsvc.WithTokenizer(tokenizer))
	if err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("dev: embedding service: %w", err)
	}
	log.Info("embedder: embedding service", "addr", cfg.EmbeddingAddr, "model", e.ModelVersion(), "max_tokens", cfg.EmbeddingMaxTokens)
	return e, func() { _ = conn.Close() }, nil
}

// newExtractor selects the enrichd extraction backend: the real OpenAI-compatible
// LLM when PENSIEVE_EXTRACT_BASE_URL is set (vLLM / Ollama / OpenAI / any compatible
// endpoint), otherwise the deterministic stub (which keeps the dev path runnable
// without a model). A misconfigured LLM (base URL set, model missing, or a bad URL)
// falls back to the stub with a warning rather than failing startup — extraction is
// best-effort and recoverable via backfill once the model is reachable.
func newExtractor(cfg *Config) enrichment.Extractor {
	log := logging.Logger()
	if cfg.ExtractBaseURL == "" {
		log.Info("extractor: stub (PENSIEVE_EXTRACT_BASE_URL unset)")
		return extractstub.New()
	}
	e, err := llm.New(llm.Config{
		BaseURL: cfg.ExtractBaseURL,
		Model:   cfg.ExtractModel,
		APIKey:  cfg.ExtractAPIKey,
		Timeout: cfg.ExtractTimeout,
	})
	if err != nil {
		log.Warn("extractor: LLM misconfigured, falling back to stub", "error", err)
		return extractstub.New()
	}
	log.Info("extractor: OpenAI-compatible LLM", "base_url", cfg.ExtractBaseURL, "model", cfg.ExtractModel)
	return e
}
