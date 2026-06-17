package ingestd_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/ingestd"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	memmeta "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

func newClient(t *testing.T) (*ingestd.Client, *memledger.Store, *memmeta.Store, *memq.Queue) {
	t.Helper()
	ledger := memledger.New()
	procStore := memmeta.New()
	q := memq.New()
	c := ingestd.New(ingestd.Config{Ledger: ledger, Processing: procStore, Queue: q})
	return c, ledger, procStore, q
}

func sampleTurn() ingestd.Turn {
	return ingestd.Turn{
		ParticipantID:  uuid.New(),
		ConversationID: uuid.New(),
		Role:           "user",
		Content:        "hello pensieve",
		IdempotencyKey: "k1",
	}
}

func TestIngestWritesAllThreeStores(t *testing.T) {
	ctx := context.Background()
	c, ledger, procStore, q := newClient(t)
	turn := sampleTurn()

	anchor, err := c.Ingest(ctx, turn)
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}

	// 1. Ledger row exists and is replayable.
	rows, err := ledger.Replay(ctx, turn.ParticipantID, turn.ConversationID, time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(rows) != 1 || rows[0].Anchor() != anchor || rows[0].RecordType != memory.RecordTypeRawTurn {
		t.Fatalf("ledger state wrong: %+v", rows)
	}

	// 2. processing_state pending.
	ps, _ := procStore.GetProcessingState(ctx, []memory.Anchor{anchor})
	if ps[anchor].VectorStatus != meta.StatusPending {
		t.Fatalf("processing_state not pending: %+v", ps[anchor])
	}

	// 3. Exactly one enrichment task, carrying the anchor.
	tasks := q.Drain()
	if len(tasks) != 1 || tasks[0].Anchor != anchor {
		t.Fatalf("queue state wrong: %+v", tasks)
	}
}

func TestIngestIsIdempotent(t *testing.T) {
	ctx := context.Background()
	c, ledger, procStore, _ := newClient(t)
	turn := sampleTurn()

	a1, err := c.Ingest(ctx, turn)
	if err != nil {
		t.Fatalf("first ingest: %v", err)
	}
	a2, err := c.Ingest(ctx, turn) // same idempotency key
	if err != nil {
		t.Fatalf("second ingest: %v", err)
	}
	if a1 != a2 {
		t.Fatalf("idempotency: anchors differ %v != %v", a1, a2)
	}
	rows, _ := ledger.Replay(ctx, turn.ParticipantID, turn.ConversationID, time.Time{}, time.Time{})
	if len(rows) != 1 {
		t.Fatalf("duplicate ingest produced %d ledger rows, want 1", len(rows))
	}
	ps, _ := procStore.GetProcessingState(ctx, []memory.Anchor{a1})
	if len(ps) != 1 {
		t.Fatalf("duplicate ingest produced %d processing_state rows, want 1", len(ps))
	}
}

// failingQueue fails the first n Enqueue calls, then succeeds.
type failingQueue struct {
	inner   *memq.Queue
	failYet int
}

func (f *failingQueue) Enqueue(ctx context.Context, task queue.EnrichmentTask) error {
	if f.failYet > 0 {
		f.failYet--
		return errors.New("queue unavailable")
	}
	return f.inner.Enqueue(ctx, task)
}

func TestIngestLedgerFirstCrashRecovery(t *testing.T) {
	ctx := context.Background()
	ledger := memledger.New()
	procStore := memmeta.New()
	realQ := memq.New()
	fq := &failingQueue{inner: realQ, failYet: 1}
	c := ingestd.New(ingestd.Config{Ledger: ledger, Processing: procStore, Queue: fq})
	turn := sampleTurn()

	// Enqueue fails: ingest errors, but the record is durable and pending.
	if _, err := c.Ingest(ctx, turn); err == nil {
		t.Fatal("expected ingest error when enqueue fails")
	}
	rows, _ := ledger.Replay(ctx, turn.ParticipantID, turn.ConversationID, time.Time{}, time.Time{})
	if len(rows) != 1 {
		t.Fatalf("ledger should hold the record despite enqueue failure: %d rows", len(rows))
	}
	if realQ.Len() != 0 {
		t.Fatalf("nothing should be enqueued yet: %d", realQ.Len())
	}

	// Reconcile re-enqueues the pending record (queue now healthy).
	n, err := c.Reconcile(ctx, 100)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if n != 1 || realQ.Len() != 1 {
		t.Fatalf("reconcile re-enqueued %d (queue depth %d), want 1", n, realQ.Len())
	}
	if tasks := realQ.Drain(); tasks[0].Anchor != rows[0].Anchor() {
		t.Fatal("reconciled task does not carry the record's anchor")
	}
}

func TestIngestValidates(t *testing.T) {
	ctx := context.Background()
	c, _, _, _ := newClient(t)
	if _, err := c.Ingest(ctx, ingestd.Turn{ConversationID: uuid.New(), Content: "x"}); err == nil {
		t.Fatal("expected error for missing participant_id")
	}
	if _, err := c.Ingest(ctx, ingestd.Turn{ParticipantID: uuid.New(), Content: "x"}); err == nil {
		t.Fatal("expected error for missing conversation_id")
	}
}
