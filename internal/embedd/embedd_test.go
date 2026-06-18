package embedd_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/embedd"
	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/stub"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	memmeta "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memsem "github.com/dbblackdiamond/pensieve/internal/repo/semantic/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
	"github.com/dbblackdiamond/pensieve/internal/semantic"
)

// countingEmbedder wraps the stub to count Embed calls (for idempotency checks).
type countingEmbedder struct {
	*stub.Embedder
	calls atomic.Int64
}

func (c *countingEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	c.calls.Add(1)
	return c.Embedder.Embed(ctx, text)
}

func TestEmbeddPersistsVectorAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	ledger := memledger.New()
	proc := memmeta.New()
	store := memsem.New()
	emb := &countingEmbedder{Embedder: stub.New(64)}

	p, c := uuid.New(), uuid.New()
	rec := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC),
		ParticipantID:  p,
		ConversationID: c,
		RecordType:     memory.RecordTypeRawTurn,
		Role:           "user",
		Content:        "let's discuss timeseries databases",
	}
	anchor, err := ledger.Append(ctx, rec)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := proc.InitProcessing(ctx, anchor, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}

	d := embedd.New(embedd.Config{Consumer: nil, Resolver: ledger, Embedder: emb, Store: store, Proc: proc})
	task := queue.EnrichmentTask{Anchor: anchor}

	if err := d.ProcessBatch(ctx, []queue.EnrichmentTask{task}); err != nil {
		t.Fatalf("process: %v", err)
	}

	// Vector persisted with the anchor + model version; vector_status done.
	hits, _ := store.Search(ctx, p, mustEmbed(t, emb, "timeseries databases"), 1, semantic.SearchOpts{})
	if len(hits) != 1 || hits[0].Anchor != anchor {
		t.Fatalf("vector not searchable: %+v", hits)
	}
	if hits[0].ModelVersion != stub.ModelVersion {
		t.Fatalf("model version = %q, want %q", hits[0].ModelVersion, stub.ModelVersion)
	}
	ps, _ := proc.GetProcessingState(ctx, []memory.Anchor{anchor})
	if ps[anchor].VectorStatus != meta.StatusDone {
		t.Fatalf("vector_status = %v, want done", ps[anchor].VectorStatus)
	}

	// Re-process: idempotent — no second Embed call (skipped via processing_state).
	before := emb.calls.Load()
	if err := d.ProcessBatch(ctx, []queue.EnrichmentTask{task}); err != nil {
		t.Fatalf("reprocess: %v", err)
	}
	if emb.calls.Load() != before {
		t.Fatalf("re-process embedded again (%d -> %d), want idempotent skip", before, emb.calls.Load())
	}
}

func mustEmbed(t *testing.T, e *countingEmbedder, text string) []float32 {
	t.Helper()
	v, err := e.Embed(context.Background(), text)
	if err != nil {
		t.Fatalf("embed: %v", err)
	}
	return v
}
