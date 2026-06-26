package enrichd_test

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichd"
	extractstub "github.com/dbblackdiamond/pensieve/internal/enrichd/extractor/stub"
	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	enmem "github.com/dbblackdiamond/pensieve/internal/repo/enrichment/mem"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

// TestEndToEnd_RawTurnFlowsThroughEnrichd is the Phase-3 exit smoke: a raw turn
// ingested through ingestd (ledger + processing_state + queue) flows through
// enrichd — driven exactly as the daemon's consume loop drives it — and lands as
// persisted extracted_* rows + a graph_sync_event with extraction_status=done,
// using the REAL stub extractor and the REAL mem ledger (Resolve).
func TestEndToEnd_RawTurnFlowsThroughEnrichd(t *testing.T) {
	ctx := context.Background()

	ledger := memledger.New()
	procStore := metamem.New()
	enrichStore := enmem.New(procStore)
	q := memq.New()

	ingest := ingestd.New(ingestd.Config{Ledger: ledger, Processing: procStore, Queue: q})
	d := enrichd.New(enrichd.Config{
		Consumer: q, Resolver: ledger, Extractor: extractstub.New(), Store: enrichStore,
	})

	anchor, err := ingest.Ingest(ctx, ingestd.Turn{
		ParticipantID:  uuid.New(),
		ConversationID: uuid.New(),
		Role:           "user",
		Content:        "I prefer Postgres over MySQL for the Pensieve ledger",
	})
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}

	// Drain the enrichd consumer group exactly as the consume loop would.
	batch, err := q.Consume(ctx, enrichd.ConsumerGroup, 16)
	if err != nil {
		t.Fatalf("consume: %v", err)
	}
	if len(batch) != 1 || batch[0].Anchor != anchor {
		t.Fatalf("consumed %d tasks, want the ingested anchor", len(batch))
	}
	if err := d.ProcessBatch(ctx, batch); err != nil {
		t.Fatalf("process: %v", err)
	}

	// Freshness: extraction done, graph_sync still pending (no consumer in P3).
	got, _ := procStore.GetProcessingState(ctx, []memory.Anchor{anchor})
	if got[anchor].ExtractionStatus != meta.StatusDone {
		t.Fatalf("extraction_status = %q, want done", got[anchor].ExtractionStatus)
	}
	if got[anchor].GraphSyncStatus != meta.StatusPending {
		t.Fatalf("graph_sync_status = %q, want pending", got[anchor].GraphSyncStatus)
	}

	// Persisted outputs: entities (Postgres, MySQL, Pensieve), a claim, relations,
	// and one outbox event per non-empty kind.
	job, ok := enrichStore.JobByAnchor(anchor)
	if !ok {
		t.Fatal("no extraction job for the ingested anchor")
	}
	ents, claims, rels, events, _ := enrichStore.OutputCounts(ctx, job.ID)
	if ents != 3 || claims != 1 || rels != 2 {
		t.Fatalf("outputs: entities=%d claims=%d relations=%d, want 3/1/2", ents, claims, rels)
	}
	if events != 3 { // entities + claims + relations all non-empty
		t.Fatalf("graph_sync events = %d, want 3", events)
	}
}
