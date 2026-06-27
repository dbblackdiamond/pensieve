// Package mem is an in-memory causal.Store for `make local` and unit tests.
//
// Like the Phase-3 mem enrichment store, it owns the causal_link_status freshness
// column (via the injected meta.Store), flipped in the same call that persists the
// links — mem has no crash, so the strict single-tx guarantee is only *proven* by
// the postgres adapter; here both writes complete before the call returns.
// Idempotency is by deterministic CausalLinkID: re-writing the same link is a no-op.
package mem

import (
	"context"
	"sort"
	"sync"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// outboxPutter is the optional shared graph-sync outbox (graphsync.MemOutbox).
type outboxPutter interface {
	Put(anchor memory.Anchor, participantID uuid.UUID, evs []enrichment.GraphSyncEvent)
}

// Store is a concurrency-safe in-memory causal store.
type Store struct {
	mu     sync.Mutex
	meta   meta.Store // owns the causal_link_status write (single-writer rule, §4.4)
	links  map[uuid.UUID]causal.Link
	events []storedEvent
	outbox outboxPutter
}

// SetOutbox wires the shared graph-sync outbox (cli/local.go).
func (s *Store) SetOutbox(o outboxPutter) { s.outbox = o }

type storedEvent struct {
	event  enrichment.GraphSyncEvent
	anchor memory.Anchor
}

// New returns an empty in-memory causal store. metaStore is where
// causal_link_status is flipped (the same processing_state row InitProcessing made).
func New(metaStore meta.Store) *Store {
	return &Store{
		meta:  metaStore,
		links: make(map[uuid.UUID]causal.Link),
	}
}

// WriteLinks implements causal.Store: idempotent insert of each link + outbox
// events, then flip causal_link_status=done.
func (s *Store) WriteLinks(ctx context.Context, anchor memory.Anchor, links []causal.Link, events []enrichment.GraphSyncEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	for _, l := range links {
		if _, exists := s.links[l.CausalLinkID]; exists {
			continue // ON CONFLICT DO NOTHING — deterministic id dedups
		}
		s.links[l.CausalLinkID] = l
	}
	for _, e := range events {
		s.events = append(s.events, storedEvent{event: e, anchor: anchor})
	}
	outbox := s.outbox
	s.mu.Unlock()

	if outbox != nil && len(events) > 0 {
		outbox.Put(anchor, participantOf(links), events)
	}
	// Single-writer: the substrate adapter owns the freshness column.
	return s.meta.SetStageStatus(ctx, anchor, meta.StageCausal, meta.StatusDone, "")
}

// IsTarget implements causal.Store: whether any link targets this anchor.
func (s *Store) IsTarget(ctx context.Context, anchor memory.Anchor) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range s.links {
		if l.Target.RecordID == anchor.RecordID {
			return true, nil
		}
	}
	return false, nil
}

// Has implements causal.Store: whether a link with this deterministic id exists.
func (s *Store) Has(ctx context.Context, causalLinkID uuid.UUID) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.links[causalLinkID]
	return ok, nil
}

// Chain implements causal.Store: a bounded, cycle-safe backward walk.
func (s *Store) Chain(ctx context.Context, seed memory.Anchor, opts causal.ChainOptions) ([]causal.Link, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.MaxDepth <= 0 {
		return nil, nil
	}
	s.mu.Lock()
	// Index links by source anchor for the backward walk.
	bySource := make(map[memory.Anchor][]causal.Link)
	for _, l := range s.links {
		bySource[l.Source] = append(bySource[l.Source], l)
	}
	s.mu.Unlock()

	visited := map[memory.Anchor]bool{seed: true}
	var out []causal.Link
	type frame struct {
		anchor memory.Anchor
		depth  int
	}
	queue := []frame{{anchor: seed, depth: 0}}
	for len(queue) > 0 {
		f := queue[0]
		queue = queue[1:]
		if f.depth >= opts.MaxDepth {
			continue
		}
		next := bySource[f.anchor]
		sortLinks(next)
		for _, l := range next {
			if l.Confidence < opts.MinConfidence {
				continue
			}
			out = append(out, l)
			if opts.Limit > 0 && len(out) >= opts.Limit {
				return out[:opts.Limit], nil
			}
			if !visited[l.Target] { // cycle guard
				visited[l.Target] = true
				queue = append(queue, frame{anchor: l.Target, depth: f.depth + 1})
			}
		}
	}
	return out, nil
}

// participantOf returns the participant of a link batch (all links of one source
// share its participant).
func participantOf(links []causal.Link) uuid.UUID {
	if len(links) > 0 {
		return links[0].ParticipantID
	}
	return uuid.Nil
}

// sortLinks gives a deterministic walk order (earliest target first, then id).
func sortLinks(ls []causal.Link) {
	sort.Slice(ls, func(i, j int) bool {
		if ls[i].Target.TSMicros != ls[j].Target.TSMicros {
			return ls[i].Target.TSMicros < ls[j].Target.TSMicros
		}
		return ls[i].CausalLinkID.String() < ls[j].CausalLinkID.String()
	})
}

// --- inspection (test-only; not part of the causal.Store port) ---

// All returns every persisted link (for tests).
func (s *Store) All() []causal.Link {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]causal.Link, 0, len(s.links))
	for _, l := range s.links {
		out = append(out, l)
	}
	sortLinks(out)
	return out
}

// LinkCount returns the number of persisted links (for tests).
func (s *Store) LinkCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.links)
}

// Events returns the persisted outbox events with their anchors (for tests).
func (s *Store) Events() []enrichment.GraphSyncEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]enrichment.GraphSyncEvent, len(s.events))
	for i, e := range s.events {
		out[i] = e.event
	}
	return out
}
