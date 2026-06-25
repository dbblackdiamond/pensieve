// Package graphtest provides the shared graph.Store contract suite. It pins the ONE
// correctness property every adapter (mem and Neo4j) must enforce — the anchor
// invariant (a detached node is rejected, §10.4) — plus upsert idempotency and
// single-hop GraphToTimeline. Multi-hop traversal is NOT tested here: it is the
// Neo4j adapter's job and is gated behind testcontainers; a multi-hop test passing
// under the mem adapter would itself be a bug (§5.4).
package graphtest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

// RunSuite executes the contract against a fresh store factory.
func RunSuite(t *testing.T, newStore func(t *testing.T) graph.Store) {
	t.Run("RejectsDetachedNode", func(t *testing.T) { testDetachedNode(t, newStore(t)) })
	t.Run("RejectsDetachedEdge", func(t *testing.T) { testDetachedEdge(t, newStore(t)) })
	t.Run("UpsertIsIdempotent", func(t *testing.T) { testIdempotent(t, newStore(t)) })
	t.Run("SingleHopGraphToTimeline", func(t *testing.T) { testSingleHop(t, newStore(t)) })
}

func testDetachedNode(t *testing.T, s graph.Store) {
	// A node with a ZERO anchor must be rejected.
	bad := graph.Node{Key: "rec:1", Label: graph.LabelTimelineRecord}
	if err := s.Upsert(context.Background(), []graph.Node{bad}, nil); !errors.Is(err, graph.ErrDetachedNode) {
		t.Fatalf("upsert of anchorless node: err = %v, want ErrDetachedNode", err)
	}
}

func testDetachedEdge(t *testing.T, s graph.Store) {
	bad := graph.Edge{Type: graph.EdgeBackReference, From: "a", To: "b"}
	if err := s.Upsert(context.Background(), nil, []graph.Edge{bad}); !errors.Is(err, graph.ErrDetachedNode) {
		t.Fatalf("upsert of anchorless edge: err = %v, want ErrDetachedNode", err)
	}
}

func testIdempotent(t *testing.T, s graph.Store) {
	ctx := context.Background()
	n := node("rec:1", 1)
	e := graph.Edge{Type: graph.EdgeBackReference, From: "rec:2", To: "rec:1", Anchored: anchored(2)}
	n2 := node("rec:2", 2)
	if err := s.Upsert(ctx, []graph.Node{n, n2}, []graph.Edge{e}); err != nil {
		t.Fatalf("upsert 1: %v", err)
	}
	if err := s.Upsert(ctx, []graph.Node{n, n2}, []graph.Edge{e}); err != nil {
		t.Fatalf("upsert 2: %v", err)
	}
	got, err := s.GraphToTimeline(ctx, graph.Query{SeedKey: "rec:2", EdgeType: graph.EdgeBackReference})
	if err != nil {
		t.Fatalf("graph to timeline: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("idempotent re-upsert produced %d neighbours, want 1", len(got))
	}
}

func testSingleHop(t *testing.T, s graph.Store) {
	ctx := context.Background()
	later := node("rec:later", 5)
	earlier := node("rec:earlier", 1)
	edge := graph.Edge{Type: graph.EdgeBackReference, From: later.Key, To: earlier.Key, Anchored: later.Anchored}
	if err := s.Upsert(ctx, []graph.Node{later, earlier}, []graph.Edge{edge}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	got, err := s.GraphToTimeline(ctx, graph.Query{SeedKey: later.Key, EdgeType: graph.EdgeBackReference})
	if err != nil {
		t.Fatalf("graph to timeline: %v", err)
	}
	if len(got) != 1 || got[0] != earlier.Anchor {
		t.Fatalf("single-hop = %+v, want [earlier anchor]", got)
	}
}

func node(key string, minute int) graph.Node {
	return graph.Node{Key: key, Label: graph.LabelTimelineRecord, Anchored: anchored(minute)}
}

func anchored(minute int) graph.Anchored {
	return graph.Anchored{
		Anchor:        memory.NewAnchor(uuid.New(), base.Add(time.Duration(minute)*time.Minute)),
		ParticipantID: uuid.New(),
	}
}
