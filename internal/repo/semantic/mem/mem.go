// Package mem is an in-memory semantic.Store for `make local` and unit tests. It
// does a brute-force cosine scan — correct and dependency-free, not scalable
// (pgvector is the real backend).
package mem

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/semantic"
)

// Store is a concurrency-safe in-memory SemanticStore.
type Store struct {
	mu   sync.RWMutex
	rows map[memory.Anchor]semantic.MemoryVector
}

// New returns an empty in-memory semantic store.
func New() *Store { return &Store{rows: make(map[memory.Anchor]semantic.MemoryVector)} }

// Upsert implements semantic.Store.
func (s *Store) Upsert(ctx context.Context, v semantic.MemoryVector) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(v.Embedding) == 0 {
		return fmt.Errorf("semantic mem: empty embedding")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Copy the embedding so a later caller mutation can't corrupt the store.
	cp := v
	cp.Embedding = append([]float32(nil), v.Embedding...)
	s.rows[v.Anchor] = cp
	return nil
}

// Search implements semantic.Store: participant-scoped brute-force cosine top-k.
func (s *Store) Search(ctx context.Context, participantID uuid.UUID, query []float32, k int, opts semantic.SearchOpts) ([]semantic.SemanticHit, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if k <= 0 || len(query) == 0 {
		return nil, nil
	}
	typeSet := recordTypeSet(opts.RecordTypes)

	s.mu.RLock()
	hits := make([]semantic.SemanticHit, 0)
	for _, v := range s.rows {
		if v.ParticipantID != participantID {
			continue // hard isolation boundary
		}
		if opts.ConversationID != nil && v.ConversationID != *opts.ConversationID {
			continue
		}
		if typeSet != nil {
			if _, ok := typeSet[v.RecordType]; !ok {
				continue
			}
		}
		if len(v.Embedding) != len(query) {
			continue // dimension mismatch (e.g. stale model); skip rather than error
		}
		hits = append(hits, semantic.SemanticHit{
			Anchor:         v.Anchor,
			ParticipantID:  v.ParticipantID,
			ConversationID: v.ConversationID,
			RecordType:     v.RecordType,
			ModelVersion:   v.ModelVersion,
			Score:          cosine(query, v.Embedding),
		})
	}
	s.mu.RUnlock()

	// Descending score; ties broken by Anchor for determinism.
	sort.Slice(hits, func(i, j int) bool {
		if hits[i].Score != hits[j].Score {
			return hits[i].Score > hits[j].Score
		}
		if hits[i].Anchor.TSMicros != hits[j].Anchor.TSMicros {
			return hits[i].Anchor.TSMicros < hits[j].Anchor.TSMicros
		}
		return hits[i].Anchor.RecordID.String() < hits[j].Anchor.RecordID.String()
	})
	if len(hits) > k {
		hits = hits[:k]
	}
	return hits, nil
}

func recordTypeSet(ts []memory.RecordType) map[memory.RecordType]struct{} {
	if len(ts) == 0 {
		return nil
	}
	m := make(map[memory.RecordType]struct{}, len(ts))
	for _, t := range ts {
		m[t] = struct{}{}
	}
	return m
}

// cosine returns the cosine similarity of two equal-length vectors. Zero-norm
// vectors yield 0.
func cosine(a, b []float32) float32 {
	var dot, na, nb float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return float32(dot / (math.Sqrt(na) * math.Sqrt(nb)))
}
