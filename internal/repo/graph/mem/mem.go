// Package mem is the in-memory graph.Store for `make local` and unit tests. Per the
// adapter-fidelity split (§5.4) it implements ONLY upsert, single-hop
// GraphToTimeline, and the anchor invariant — NOT multi-hop traversal. A multi-hop
// test passing under this adapter would itself be a bug; that correctness lives in
// the Neo4j adapter (integration-gated).
package mem

import (
	"context"
	"sort"
	"sync"

	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Store is a concurrency-safe in-memory graph store.
type Store struct {
	mu    sync.Mutex
	nodes map[string]graph.Node
	edges []graph.Edge
}

// New returns an empty in-memory graph store.
func New() *Store {
	return &Store{nodes: make(map[string]graph.Node)}
}

// Upsert implements graph.Store. It enforces the anchor invariant on every node and
// edge before mutating anything (all-or-nothing), then upserts idempotently.
func (s *Store) Upsert(ctx context.Context, nodes []graph.Node, edges []graph.Edge) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, n := range nodes {
		if !n.Valid() {
			return graph.ErrDetachedNode
		}
	}
	for _, e := range edges {
		if !e.Valid() {
			return graph.ErrDetachedNode
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range nodes {
		s.nodes[n.Key] = n // upsert by key
	}
	for _, e := range edges {
		if !s.hasEdge(e) {
			s.edges = append(s.edges, e)
		}
	}
	return nil
}

// GraphToTimeline implements graph.Store: a SINGLE-HOP neighbour lookup. It follows
// edges of q.EdgeType out of the seed and returns the neighbours' anchors.
func (s *Store) GraphToTimeline(ctx context.Context, q graph.Query) ([]memory.Anchor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var anchors []memory.Anchor
	for _, e := range s.edges {
		if e.From != q.SeedKey || (q.EdgeType != "" && e.Type != q.EdgeType) {
			continue
		}
		if n, ok := s.nodes[e.To]; ok {
			anchors = append(anchors, n.Anchor)
		}
	}
	sort.Slice(anchors, func(i, j int) bool {
		if anchors[i].TSMicros != anchors[j].TSMicros {
			return anchors[i].TSMicros < anchors[j].TSMicros
		}
		return anchors[i].RecordID.String() < anchors[j].RecordID.String()
	})
	if q.Limit > 0 && len(anchors) > q.Limit {
		anchors = anchors[:q.Limit]
	}
	return anchors, nil
}

func (s *Store) hasEdge(e graph.Edge) bool {
	for _, x := range s.edges {
		if x.Type == e.Type && x.From == e.From && x.To == e.To {
			return true
		}
	}
	return false
}

// --- inspection (test-only) ---

// NodeCount returns the number of nodes (for tests).
func (s *Store) NodeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.nodes)
}

// EdgeCount returns the number of edges (for tests).
func (s *Store) EdgeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.edges)
}

// Node returns a node by key (for tests).
func (s *Store) Node(key string) (graph.Node, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.nodes[key]
	return n, ok
}
