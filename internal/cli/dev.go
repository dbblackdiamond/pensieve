package cli

import (
	"context"
	"crypto/tls"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	embeddingpb "example.com/embedding/v1alpha1"

	"github.com/dbblackdiamond/pensieve/internal/embedd"
	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/embeddingsvc"
	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/stub"
	"github.com/dbblackdiamond/pensieve/internal/enrichd"
	"github.com/dbblackdiamond/pensieve/internal/enrichd/extractor/llm"
	extractstub "github.com/dbblackdiamond/pensieve/internal/enrichd/extractor/stub"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/episoded"
	"github.com/dbblackdiamond/pensieve/internal/episoded/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memoryapi"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	enpg "github.com/dbblackdiamond/pensieve/internal/repo/enrichment/postgres"
	episodepg "github.com/dbblackdiamond/pensieve/internal/repo/episode/postgres"
	metapg "github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/repo/semantic/pgvector"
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
	episodeStore := episodepg.New(pool)
	semanticStore := pgvector.New(pool)
	enrichStore := enpg.New(pool)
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

	return serve(cfg, svc, procStore, episodes, embeds, enrichers)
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
	e, err := embeddingsvc.New(ctx, embeddingpb.NewEmbeddingClient(conn), cfg.EmbeddingModel)
	if err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("dev: embedding service: %w", err)
	}
	log.Info("embedder: embedding service", "addr", cfg.EmbeddingAddr, "model", e.ModelVersion())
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
