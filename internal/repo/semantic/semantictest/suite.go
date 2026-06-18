// Package semantictest provides the shared semantic.Store contract suite, run
// against every adapter (mem, pgvector) so search/isolation/upsert semantics are
// verified by construction. Vectors are low-dimensional and well-separated so
// ordering is unambiguous even on an approximate (ANN) backend over small data.
package semantictest

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/semantic"
)

// Dim is the embedding dimension the suite (and any engine-backed adapter under
// test) must use.
const Dim = 8

// RunSuite executes the semantic.Store contract against a factory returning a
// fresh, empty store (with embedding dimension Dim) on each call.
func RunSuite(t *testing.T, newStore func(t *testing.T) semantic.Store) {
	t.Run("UpsertSearchTopK", func(t *testing.T) { testUpsertSearchTopK(t, newStore(t)) })
	t.Run("ParticipantIsolation", func(t *testing.T) { testParticipantIsolation(t, newStore(t)) })
	t.Run("ConversationAndTypeFilter", func(t *testing.T) { testFilters(t, newStore(t)) })
	t.Run("ReUpsertOverwrites", func(t *testing.T) { testReUpsert(t, newStore(t)) })
}

// unit returns a Dim-length one-hot vector at position i (so distinct i are
// orthogonal: cosine 0 between them, cosine 1 with itself).
func unit(i int) []float32 {
	v := make([]float32, Dim)
	v[i%Dim] = 1
	return v
}

func vec(p, c uuid.UUID, tsMicros int64, rt memory.RecordType, emb []float32) semantic.MemoryVector {
	return semantic.MemoryVector{
		Anchor:         memory.Anchor{RecordID: uuid.New(), TSMicros: tsMicros},
		ParticipantID:  p,
		ConversationID: c,
		RecordType:     rt,
		Embedding:      emb,
		ModelVersion:   "stub-v1",
		Content:        "content",
	}
}

func testUpsertSearchTopK(t *testing.T, s semantic.Store) {
	ctx := context.Background()
	p, c := uuid.New(), uuid.New()

	v0 := vec(p, c, 1000, memory.RecordTypeRawTurn, unit(0))
	v1 := vec(p, c, 2000, memory.RecordTypeRawTurn, unit(1))
	v2 := vec(p, c, 3000, memory.RecordTypeRawTurn, unit(2))
	for _, v := range []semantic.MemoryVector{v0, v1, v2} {
		mustUpsert(t, s, v)
	}

	// Query aligned with v1's direction → v1 is the top hit.
	hits, err := s.Search(ctx, p, unit(1), 2, semantic.SearchOpts{})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(hits) != 2 {
		t.Fatalf("got %d hits, want 2 (k bound)", len(hits))
	}
	if hits[0].Anchor != v1.Anchor {
		t.Fatalf("top hit = %v, want v1 %v", hits[0].Anchor, v1.Anchor)
	}
	if hits[0].Score <= hits[1].Score {
		t.Fatalf("hits not ranked by descending score: %v", []float32{hits[0].Score, hits[1].Score})
	}
	if hits[0].Score < 0.99 {
		t.Fatalf("self-aligned cosine = %v, want ~1", hits[0].Score)
	}
	if hits[0].ConversationID != c || hits[0].ModelVersion != "stub-v1" {
		t.Fatalf("hit metadata not carried: conv=%v model=%v", hits[0].ConversationID, hits[0].ModelVersion)
	}
}

func testParticipantIsolation(t *testing.T, s semantic.Store) {
	ctx := context.Background()
	p1, p2, c := uuid.New(), uuid.New(), uuid.New()
	mustUpsert(t, s, vec(p1, c, 1000, memory.RecordTypeRawTurn, unit(0)))
	mustUpsert(t, s, vec(p2, c, 2000, memory.RecordTypeRawTurn, unit(0)))

	hits, err := s.Search(ctx, p1, unit(0), 10, semantic.SearchOpts{})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(hits) != 1 {
		t.Fatalf("got %d hits, want 1 (participant-scoped)", len(hits))
	}
	if hits[0].ParticipantID != p1 {
		t.Fatalf("leaked vector from participant %v", hits[0].ParticipantID)
	}
}

func testFilters(t *testing.T, s semantic.Store) {
	ctx := context.Background()
	p, c1, c2 := uuid.New(), uuid.New(), uuid.New()
	mustUpsert(t, s, vec(p, c1, 1000, memory.RecordTypeRawTurn, unit(0)))
	mustUpsert(t, s, vec(p, c2, 2000, memory.RecordTypeRawTurn, unit(0)))
	mustUpsert(t, s, vec(p, c1, 3000, memory.RecordTypeEpisodeSummary, unit(0)))

	// Conversation filter.
	hits, _ := s.Search(ctx, p, unit(0), 10, semantic.SearchOpts{ConversationID: &c1})
	if len(hits) != 2 {
		t.Fatalf("conversation filter: got %d, want 2", len(hits))
	}
	for _, h := range hits {
		if h.ConversationID != c1 {
			t.Fatalf("conversation filter leaked %v", h.ConversationID)
		}
	}

	// Record-type filter.
	hits, _ = s.Search(ctx, p, unit(0), 10, semantic.SearchOpts{RecordTypes: []memory.RecordType{memory.RecordTypeEpisodeSummary}})
	if len(hits) != 1 || hits[0].RecordType != memory.RecordTypeEpisodeSummary {
		t.Fatalf("type filter: got %d hits, first=%v", len(hits), recordTypeOf(hits))
	}
}

func testReUpsert(t *testing.T, s semantic.Store) {
	ctx := context.Background()
	p, c := uuid.New(), uuid.New()
	v := vec(p, c, 1000, memory.RecordTypeRawTurn, unit(0))
	mustUpsert(t, s, v)

	// Re-embed the same Anchor with a new direction + model version.
	v.Embedding = unit(3)
	v.ModelVersion = "stub-v2"
	mustUpsert(t, s, v)

	hits, _ := s.Search(ctx, p, unit(0), 10, semantic.SearchOpts{})
	if len(hits) != 1 {
		t.Fatalf("re-upsert produced %d rows, want 1 (overwrite)", len(hits))
	}
	if hits[0].ModelVersion != "stub-v2" {
		t.Fatalf("model version not overwritten: %v", hits[0].ModelVersion)
	}
	// Now aligned with unit(3): a unit(3) query should score ~1.
	hits, _ = s.Search(ctx, p, unit(3), 1, semantic.SearchOpts{})
	if hits[0].Score < 0.99 {
		t.Fatalf("embedding not overwritten: unit(3) score=%v", hits[0].Score)
	}
}

func recordTypeOf(hits []semantic.SemanticHit) memory.RecordType {
	if len(hits) == 0 {
		return ""
	}
	return hits[0].RecordType
}

func mustUpsert(t *testing.T, s semantic.Store, v semantic.MemoryVector) {
	t.Helper()
	if err := s.Upsert(context.Background(), v); err != nil {
		t.Fatalf("upsert: %v", err)
	}
}
