//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/graphd"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	causalpg "github.com/dbblackdiamond/pensieve/internal/repo/causal/postgres"
	graphmem "github.com/dbblackdiamond/pensieve/internal/repo/graph/mem"
	gspg "github.com/dbblackdiamond/pensieve/internal/repo/graphsync/postgres"
	metapg "github.com/dbblackdiamond/pensieve/internal/repo/meta/postgres"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/pgtc"
	"github.com/dbblackdiamond/pensieve/migrations"
)

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

// TestPostgresOutboxDrainEndToEnd proves the real outbox path: the causal Postgres
// store emits a graph_sync_events row (backed by its bookkeeping job) inside its tx,
// the Postgres reader drains it through graphd into the graph, and graphd flips
// graph_sync_status=done once no pending event remains for the anchor (§13/F6).
func TestPostgresOutboxDrainEndToEnd(t *testing.T) {
	pool := pgtc.StartPgvector(t)
	ctx := context.Background()
	for _, name := range []string{
		"001_metadata.up.sql", "002_episodes_semantic.up.sql",
		"003_enrichment_substrate.up.sql", "004_assertions.up.sql",
	} {
		up, err := migrations.FS.ReadFile(name)
		if err != nil {
			t.Fatalf("read migration %s: %v", name, err)
		}
		if _, err := pool.Exec(ctx, string(up)); err != nil {
			t.Fatalf("apply migration %s: %v", name, err)
		}
	}

	m := metapg.New(pool)
	cs := causalpg.New(pool)
	reader := gspg.New(pool)
	g := graphmem.New()
	d := graphd.New(graphd.Config{Outbox: reader, Graph: g, Proc: m})

	pid := uuid.New()
	src := memory.NewAnchor(uuid.New(), base.Add(2*time.Minute))
	tgt := memory.NewAnchor(uuid.New(), base.Add(1*time.Minute))
	if err := m.InitProcessing(ctx, src, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}

	link := causal.Link{
		CausalLinkID:  causal.DeterministicID(src, tgt, causal.LinkBackReference, "rules-causal-v1"),
		Source:        src,
		Target:        tgt,
		ParticipantID: pid,
		LinkType:      causal.LinkBackReference,
		Confidence:    0.8,
	}
	ev := causalEvent(t, pid, src, tgt, link.CausalLinkID)
	if err := cs.WriteLinks(ctx, src, []causal.Link{link}, []enrichment.GraphSyncEvent{ev}); err != nil {
		t.Fatalf("write links: %v", err)
	}

	// One pending event for the source anchor before draining.
	if n, err := reader.PendingForAnchor(ctx, src); err != nil || n != 1 {
		t.Fatalf("pending-for-anchor before drain = %d (err %v), want 1", n, err)
	}

	if err := d.Drain(ctx); err != nil {
		t.Fatalf("drain: %v", err)
	}

	// The edge landed in the graph, the event is consumed, and graph_sync_status=done.
	if g.EdgeCount() != 1 {
		t.Fatalf("graph edge count = %d, want 1", g.EdgeCount())
	}
	if n, err := reader.PendingForAnchor(ctx, src); err != nil || n != 0 {
		t.Fatalf("pending-for-anchor after drain = %d (err %v), want 0", n, err)
	}
	st, err := m.GetProcessingState(ctx, []memory.Anchor{src})
	if err != nil {
		t.Fatalf("state: %v", err)
	}
	if st[src].GraphSyncStatus != meta.StatusDone {
		t.Fatalf("graph_sync_status = %q, want done", st[src].GraphSyncStatus)
	}
}

func causalEvent(t *testing.T, pid uuid.UUID, src, tgt memory.Anchor, linkID uuid.UUID) enrichment.GraphSyncEvent {
	t.Helper()
	payload := mustJSON(t, map[string]any{
		"causal_link_id": linkID.String(),
		"link_type":      "back_reference",
		"confidence":     0.8,
		"source": map[string]any{
			"record_id": src.RecordID.String(), "ts_micros": src.TSMicros,
			"conversation_id": uuid.New().String(), "turn_id": uuid.New().String(),
		},
		"target": map[string]any{
			"record_id": tgt.RecordID.String(), "ts_micros": tgt.TSMicros,
			"conversation_id": uuid.New().String(), "turn_id": uuid.New().String(),
		},
	})
	return enrichment.GraphSyncEvent{Type: enrichment.EventCausalLinkCreated, Payload: payload}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}
