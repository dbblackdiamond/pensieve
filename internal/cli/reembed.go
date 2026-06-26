package cli

import (
	"context"
	"flag"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/embedd"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	metapg "github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/repo/semantic/pgvector"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/timescaledb"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// reembedFlags holds the `pensieve reembed` options.
type reembedFlags struct {
	limit int
	batch int
}

// registerReembedFlags defines the reembed subcommand flags on fs.
func registerReembedFlags(fs *flag.FlagSet) *reembedFlags {
	f := &reembedFlags{}
	fs.IntVar(&f.limit, "limit", 5000, "max records to re-embed in one run")
	fs.IntVar(&f.batch, "batch", 32, "records per embed batch")
	return f
}

// runReembed re-embeds records whose vector stage previously FAILED — e.g. turns that
// hit the embedding model's token limit before chunking landed. It runs INLINE (not via
// the queue): the running server's queue is the in-process memq, unreachable from a
// second process, so this resolves + embeds + upserts directly, reusing
// embedd.ProcessBatch (which re-embeds anything not already done).
//
// It first flips vector_status=failed -> pending so the failed records re-enter the
// pending set, then drains them in batches. A record that fails AGAIN becomes failed
// (not pending), so the loop terminates; -limit is an additional safety cap.
func runReembed(f *reembedFlags) error {
	cfg := LoadConfig()
	logging.Configure(logging.ParseLevel(cfg.LogLevel))
	log := logging.Logger()

	if cfg.PostgresConnStr == "" {
		return fmt.Errorf("reembed: PENSIEVE_POSTGRES_CONNSTR is required")
	}
	if cfg.EmbeddingAddr == "" {
		return fmt.Errorf("reembed: PENSIEVE_EMBEDDING_ADDR is required (the real embedder)")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, cfg.PostgresConnStr)
	if err != nil {
		return fmt.Errorf("reembed: connect postgres: %w", err)
	}
	defer pool.Close()

	procStore := metapg.New(pool)
	ledger := timescaledb.New(pool)
	if err := ledger.Bootstrap(ctx); err != nil {
		return fmt.Errorf("reembed: bootstrap ledger: %w", err)
	}
	semanticStore := pgvector.New(pool)

	embedder, embClose, err := newEmbedder(ctx, cfg)
	if err != nil {
		return err
	}
	defer embClose()

	// Re-arm the failed records: failed -> pending so ListPending(vector) returns them.
	tag, err := pool.Exec(ctx, `
		UPDATE processing_state
		SET vector_status = 'pending', last_error = NULL, updated_at = now()
		WHERE vector_status = 'failed'`)
	if err != nil {
		return fmt.Errorf("reembed: reset failed vectors: %w", err)
	}
	log.Info("reembed: reset failed vectors to pending", "count", tag.RowsAffected())

	daemon := embedd.New(embedd.Config{
		Resolver: ledger, Embedder: embedder, Store: semanticStore, Proc: procStore, BatchSize: f.batch,
	})

	processed := 0
	for processed < f.limit {
		n := f.batch
		if rem := f.limit - processed; rem < n {
			n = rem
		}
		anchors, err := procStore.ListPending(ctx, meta.StageVector, n)
		if err != nil {
			return fmt.Errorf("reembed: list pending: %w", err)
		}
		if len(anchors) == 0 {
			break // drained: everything is now done or failed-again
		}
		tasks := make([]queue.EnrichmentTask, len(anchors))
		for i, a := range anchors {
			tasks[i] = queue.EnrichmentTask{Anchor: a, Priority: meta.PriorityNormal}
		}
		if err := daemon.ProcessBatch(ctx, tasks); err != nil {
			return fmt.Errorf("reembed: process batch: %w", err)
		}
		processed += len(anchors)
		log.Info("reembed: batch done", "processed", processed)
	}

	// Report what's left so the operator knows if any records failed again.
	stillFailed := countVectorFailed(ctx, pool, log)
	log.Info("reembed complete", "processed", processed, "still_failed", stillFailed)
	return nil
}

// countVectorFailed reports how many records remain vector_status=failed (records that
// failed to embed AGAIN — e.g. a genuinely empty turn or a non-token error).
func countVectorFailed(ctx context.Context, pool *pgxpool.Pool, log logger) int64 {
	var n int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM processing_state WHERE vector_status = 'failed'`).Scan(&n); err != nil {
		log.Warn("reembed: count remaining failed", "error", err)
		return -1
	}
	return n
}
