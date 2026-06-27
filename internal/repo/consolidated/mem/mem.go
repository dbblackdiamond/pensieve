// Package mem is an in-memory consolidated.Store for `make local` and unit tests.
//
// It mirrors the postgres adapter's generation-keyed, supersede-never-delete writer:
// WriteConsolidation supersedes the prior active row BEFORE inserting the new one
// (so at most one active row per episode ever exists — §13/B1), and a re-drive of the
// same generation is a no-op (ON CONFLICT DO NOTHING). mem has no crash, so the strict
// single-tx guarantee is only *proven* by the postgres adapter; here both writes
// complete before the call returns.
package mem

import (
	"context"
	"sort"
	"sync"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// outboxPutter is the optional shared graph-sync outbox (graphsync.MemOutbox).
type outboxPutter interface {
	Put(anchor memory.Anchor, participantID uuid.UUID, evs []enrichment.GraphSyncEvent)
}

// Store is a concurrency-safe in-memory consolidated.Store.
type Store struct {
	mu     sync.Mutex
	rows   map[uuid.UUID]consolidated.ConsolidatedMemory // keyed by consolidated_memory_id
	outbox outboxPutter
}

// New returns an empty in-memory consolidated store.
func New() *Store {
	return &Store{rows: make(map[uuid.UUID]consolidated.ConsolidatedMemory)}
}

// SetOutbox wires the shared graph-sync outbox (cli/local.go).
func (s *Store) SetOutbox(o outboxPutter) { s.outbox = o }

// WriteConsolidation implements consolidated.Store. UPDATE-old-before-INSERT-new keeps
// at most one active row per episode; a same-generation re-drive is a no-op.
func (s *Store) WriteConsolidation(ctx context.Context, cm consolidated.ConsolidatedMemory, events []enrichment.GraphSyncEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if existing, ok := s.rows[cm.ConsolidatedMemoryID]; ok {
		// Same generation already present (crash-heal re-drive): ON CONFLICT DO NOTHING.
		// Leave it untouched and do not re-emit (the existing row is already active).
		_ = existing
		s.mu.Unlock()
		return nil
	}
	// 1. Supersede the prior active row for this episode (excluding cm's own id, which is
	//    not yet present). 2. Insert cm active. Order matters: never two active at once.
	now := cm.CreatedAt
	for id, row := range s.rows {
		if row.EpisodeID == cm.EpisodeID && row.Status == consolidated.StatusActive {
			row.Status = consolidated.StatusSuperseded
			supBy := cm.ConsolidatedMemoryID
			row.SupersededByID = &supBy
			s.rows[id] = row
		}
	}
	cm.Status = consolidated.StatusActive
	if cm.CreatedAt.IsZero() {
		cm.CreatedAt = now
	}
	s.rows[cm.ConsolidatedMemoryID] = cm
	outbox := s.outbox
	s.mu.Unlock()

	if outbox != nil && len(events) > 0 {
		outbox.Put(cm.SummaryAnchor, cm.ParticipantID, events)
	}
	return nil
}

// ActiveForEpisode implements consolidated.Store.
func (s *Store) ActiveForEpisode(ctx context.Context, episodeID uuid.UUID) (consolidated.ConsolidatedMemory, bool, error) {
	if err := ctx.Err(); err != nil {
		return consolidated.ConsolidatedMemory{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, row := range s.rows {
		if row.EpisodeID == episodeID && row.Status == consolidated.StatusActive {
			return row, true, nil
		}
	}
	return consolidated.ConsolidatedMemory{}, false, nil
}

// IsPivotal implements consolidated.Store: whether the anchor is pivotal in ANY
// generation of ANY episode (global participation check).
func (s *Store) IsPivotal(ctx context.Context, anchor memory.Anchor) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, row := range s.rows {
		for _, p := range row.PivotalAnchors {
			if p.RecordID == anchor.RecordID {
				return true, nil
			}
		}
	}
	return false, nil
}

// ReferencedSummaries implements consolidated.Store.
func (s *Store) ReferencedSummaries(ctx context.Context, episodeID uuid.UUID) (map[uuid.UUID]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[uuid.UUID]bool)
	for _, row := range s.rows {
		if row.EpisodeID == episodeID {
			out[row.SummaryAnchor.RecordID] = true
		}
	}
	return out, nil
}

// --- inspection (test-only; not part of the consolidated.Store port) ---

// All returns every persisted row (active + superseded), ordered by (episode, generation).
func (s *Store) All() []consolidated.ConsolidatedMemory {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]consolidated.ConsolidatedMemory, 0, len(s.rows))
	for _, row := range s.rows {
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].EpisodeID != out[j].EpisodeID {
			return out[i].EpisodeID.String() < out[j].EpisodeID.String()
		}
		return out[i].Generation < out[j].Generation
	})
	return out
}

// Count returns the number of persisted rows (for tests).
func (s *Store) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.rows)
}

// ActiveCountForEpisode returns the number of ACTIVE rows for an episode — the
// uniqueness invariant the suite asserts is always exactly 1 after a consolidation.
func (s *Store) ActiveCountForEpisode(episodeID uuid.UUID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, row := range s.rows {
		if row.EpisodeID == episodeID && row.Status == consolidated.StatusActive {
			n++
		}
	}
	return n
}
