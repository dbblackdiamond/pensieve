//go:build integration

package neo4j_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/repo/graph/graphtest"
	"github.com/dbblackdiamond/pensieve/internal/testsupport/neo4jtc"
)

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

// TestNeo4jGraphContract runs the SHARED graph.Store contract (anchor invariant,
// upsert idempotency, single-hop graph_to_timeline) against real Neo4j — the same
// suite the mem adapter passes — so both adapters agree on the port's guarantees.
func TestNeo4jGraphContract(t *testing.T) {
	store := neo4jtc.Start(t)
	graphtest.RunSuite(t, func(t *testing.T) graph.Store {
		if err := store.Purge(context.Background()); err != nil {
			t.Fatalf("purge: %v", err)
		}
		return store
	})
}

// TestNeo4jMultiHopTraversal is the §5.4 fidelity proof: multi-hop pathfinding lives
// ONLY in the Neo4j adapter. It builds a continuation chain a->b->c->d and asserts
// Reachable returns the full downstream set bounded by depth, while the port's
// single-hop GraphToTimeline returns only the direct neighbour. A mem adapter cannot
// satisfy this — that is the point of the split.
func TestNeo4jMultiHopTraversal(t *testing.T) {
	store := neo4jtc.Start(t)
	ctx := context.Background()
	if err := store.Purge(ctx); err != nil {
		t.Fatalf("purge: %v", err)
	}
	pid := uuid.New()

	// Four record nodes a(min1) .. d(min4), chained by 'continues' edges a->b->c->d.
	a := node("rec:a", pid, 1)
	b := node("rec:b", pid, 2)
	c := node("rec:c", pid, 3)
	d := node("rec:d", pid, 4)
	edges := []graph.Edge{
		edge(graph.EdgeContinues, a, b),
		edge(graph.EdgeContinues, b, c),
		edge(graph.EdgeContinues, c, d),
	}
	if err := store.Upsert(ctx, []graph.Node{a, b, c, d}, edges); err != nil {
		t.Fatalf("upsert chain: %v", err)
	}

	// Single-hop from a: only b.
	hop, err := store.GraphToTimeline(ctx, graph.Query{SeedKey: "rec:a", EdgeType: graph.EdgeContinues})
	if err != nil {
		t.Fatalf("single hop: %v", err)
	}
	if len(hop) != 1 || hop[0] != b.Anchor {
		t.Fatalf("single-hop from a = %+v, want [b]", hop)
	}

	// Multi-hop depth 2 from a: b and c (not d).
	reach2, err := store.Reachable(ctx, "rec:a", graph.EdgeContinues, 2)
	if err != nil {
		t.Fatalf("reachable depth 2: %v", err)
	}
	if !sameAnchors(reach2, b.Anchor, c.Anchor) {
		t.Fatalf("reachable depth 2 = %+v, want [b c]", reach2)
	}

	// Multi-hop full depth from a: b, c, d.
	reachAll, err := store.Reachable(ctx, "rec:a", graph.EdgeContinues, 10)
	if err != nil {
		t.Fatalf("reachable full: %v", err)
	}
	if !sameAnchors(reachAll, b.Anchor, c.Anchor, d.Anchor) {
		t.Fatalf("reachable full = %+v, want [b c d]", reachAll)
	}
}

func node(key string, pid uuid.UUID, minute int) graph.Node {
	return graph.Node{
		Key:   key,
		Label: graph.LabelTimelineRecord,
		Anchored: graph.Anchored{
			Anchor:        memory.NewAnchor(uuid.New(), base.Add(time.Duration(minute)*time.Minute)),
			ParticipantID: pid,
		},
	}
}

func edge(t graph.EdgeType, from, to graph.Node) graph.Edge {
	return graph.Edge{Type: t, From: from.Key, To: to.Key, Anchored: from.Anchored}
}

func sameAnchors(got []memory.Anchor, want ...memory.Anchor) bool {
	if len(got) != len(want) {
		return false
	}
	seen := make(map[memory.Anchor]bool, len(got))
	for _, a := range got {
		seen[a] = true
	}
	for _, w := range want {
		if !seen[w] {
			return false
		}
	}
	return true
}
