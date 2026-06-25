package graphd_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causald"
	causalrules "github.com/dbblackdiamond/pensieve/internal/causald/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/graphd"
	"github.com/dbblackdiamond/pensieve/internal/graphsync"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	causalmem "github.com/dbblackdiamond/pensieve/internal/repo/causal/mem"
	graphmem "github.com/dbblackdiamond/pensieve/internal/repo/graph/mem"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

// TestCausalEventDrainsIntoGraph is the end-to-end §5.2a payload-contract test:
// causald writes a causal_link_created event into the shared outbox; graphd drains
// it into a two-endpoint edge whose BOTH TimelineRecordReference nodes carry anchors
// from the payload (no Resolve by graphd), then flips graph_sync_status.
func TestCausalEventDrainsIntoGraph(t *testing.T) {
	ctx := context.Background()
	ledger := memledger.New()
	m := metamem.New()
	outbox := graphsync.NewMemOutbox()
	cs := causalmem.New(m)
	cs.SetOutbox(outbox)
	gs := graphmem.New()

	pid, conv := uuid.New(), uuid.New()
	a1 := appendTurn(t, ledger, m, pid, conv, 0, "We should use TimescaleDB.")
	a2 := appendTurn(t, ledger, m, pid, conv, 1, "As I said earlier, TimescaleDB it is.")

	cd := causald.New(causald.Config{
		Timeline: ledger, Store: cs, Proc: m, Detector: causalrules.New(),
		Clock: func() time.Time { return base.Add(time.Hour) },
	})
	if err := cd.ProcessBatch(ctx, []queue.EnrichmentTask{{Anchor: a1}, {Anchor: a2}}); err != nil {
		t.Fatalf("causald: %v", err)
	}

	gd := graphd.New(graphd.Config{Outbox: outbox, Graph: gs, Proc: m})
	if err := gd.Drain(ctx); err != nil {
		t.Fatalf("graphd drain: %v", err)
	}

	// Two TimelineRecordReference nodes + one back_references edge, all anchored.
	if gs.NodeCount() != 2 {
		t.Fatalf("graph node count = %d, want 2", gs.NodeCount())
	}
	if gs.EdgeCount() != 1 {
		t.Fatalf("graph edge count = %d, want 1", gs.EdgeCount())
	}
	// Single-hop: source -> earlier target resolves back to a1's anchor.
	hops, err := gs.GraphToTimeline(ctx, graph.Query{SeedKey: "rec:" + a2.RecordID.String(), EdgeType: graph.EdgeBackReference})
	if err != nil {
		t.Fatalf("graph to timeline: %v", err)
	}
	if len(hops) != 1 || hops[0] != a1 {
		t.Fatalf("graph_to_timeline = %+v, want [a1]", hops)
	}
	// Aggregate flip: no pending event remains for a2 -> graph_sync_status done.
	if st := graphSyncStatus(t, m, a2); st != meta.StatusDone {
		t.Fatalf("graph_sync_status(a2) = %q, want done", st)
	}
}

// TestAggregateFlipWaitsForAllEvents: two pending events for one anchor must keep
// graph_sync_status pending until BOTH drain (§13/F6).
func TestAggregateFlipWaitsForAllEvents(t *testing.T) {
	ctx := context.Background()
	m := metamem.New()
	outbox := graphsync.NewMemOutbox()
	gs := graphmem.New()

	pid := uuid.New()
	anchor := memory.NewAnchor(uuid.New(), base)
	if err := m.InitProcessing(ctx, anchor, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	// Two events for the same anchor (drained as no-ops here; the point is the
	// per-anchor aggregate flip, not the node-building).
	outbox.Put(anchor, pid, []enrichment.GraphSyncEvent{{Type: enrichment.EventEntitiesExtracted, Payload: []byte(`{"count":1}`)}})
	outbox.Put(anchor, pid, []enrichment.GraphSyncEvent{{Type: enrichment.EventClaimsExtracted, Payload: []byte(`{"count":1}`)}})

	gd := graphd.New(graphd.Config{Outbox: outbox, Graph: gs, Proc: m, BatchSize: 1})
	// Drain only the first event.
	if err := gd.Drain(ctx); err != nil {
		t.Fatalf("drain 1: %v", err)
	}
	if st := graphSyncStatus(t, m, anchor); st == meta.StatusDone {
		t.Fatal("graph_sync_status flipped done with an event still pending")
	}
	// Drain the rest.
	if err := gd.Drain(ctx); err != nil {
		t.Fatalf("drain 2: %v", err)
	}
	if st := graphSyncStatus(t, m, anchor); st != meta.StatusDone {
		t.Fatalf("graph_sync_status = %q after all events drained, want done", st)
	}
}

// TestMalformedEventIsConsumedNotStuck: a malformed causal event must be consumed
// (dropped) so it cannot block the anchor's graph_sync_status forever (§13/F-graphd).
func TestMalformedEventIsConsumedNotStuck(t *testing.T) {
	ctx := context.Background()
	m := metamem.New()
	outbox := graphsync.NewMemOutbox()
	gs := graphmem.New()

	pid := uuid.New()
	anchor := memory.NewAnchor(uuid.New(), base)
	if err := m.InitProcessing(ctx, anchor, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	// A causal_link_created event with an unparseable payload.
	outbox.Put(anchor, pid, []enrichment.GraphSyncEvent{{Type: enrichment.EventCausalLinkCreated, Payload: []byte(`{not json`)}})

	gd := graphd.New(graphd.Config{Outbox: outbox, Graph: gs, Proc: m})
	if err := gd.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}
	if n, _ := outbox.PendingForAnchor(ctx, anchor); n != 0 {
		t.Fatalf("malformed event still pending (%d) — would block status forever", n)
	}
	if st := graphSyncStatus(t, m, anchor); st != meta.StatusDone {
		t.Fatalf("graph_sync_status = %q after malformed event drained, want done", st)
	}
	if gs.NodeCount() != 0 {
		t.Fatalf("malformed event produced %d nodes, want 0", gs.NodeCount())
	}
}

// --- helpers ---

func appendTurn(t *testing.T, ledger *memledger.Store, m *metamem.Store, pid, conv uuid.UUID, minute int, content string) memory.Anchor {
	t.Helper()
	rec := &memory.TimelineRecord{
		RecordID: uuid.New(), TimestampStart: base.Add(time.Duration(minute) * time.Minute),
		ParticipantID: pid, ConversationID: conv, TurnID: uuid.New(),
		RecordType: memory.RecordTypeRawTurn, Content: content,
	}
	a, err := ledger.Append(context.Background(), rec)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := m.InitProcessing(context.Background(), a, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	return a
}

func graphSyncStatus(t *testing.T, m *metamem.Store, a memory.Anchor) meta.StageStatus {
	t.Helper()
	got, _ := m.GetProcessingState(context.Background(), []memory.Anchor{a})
	return got[a].GraphSyncStatus
}
