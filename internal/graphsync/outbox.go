// Package graphsync is the graph-sync outbox seam between the producers (enrichd,
// causald, beliefd) and the consumer (graphd). In Postgres the outbox is the single
// graph_sync_events table written transactionally with each producer's domain rows;
// in `make local` it is the shared MemOutbox here, injected into every mem producer
// store so graphd drains ONE stream (mirroring the single table).
//
// graphd flips processing_state.graph_sync_status to done only when NO pending event
// remains for an anchor (PendingForAnchor) — a record emits MANY events across
// producers, so a per-event flip would lie about freshness (§13/F6).
package graphsync

import (
	"context"
	"sync"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Event is one outbox row: a self-sufficient graph-sync event with its anchor and
// participant (the payload carries the rest of the §5.2a contract).
type Event struct {
	EventID       uuid.UUID
	Anchor        memory.Anchor
	ParticipantID uuid.UUID
	Type          enrichment.GraphSyncEventType
	Payload       []byte
}

// Reader is what graphd drains.
type Reader interface {
	// Pending returns up to limit unconsumed events, oldest first.
	Pending(ctx context.Context, limit int) ([]Event, error)
	// MarkConsumed marks one event consumed.
	MarkConsumed(ctx context.Context, eventID uuid.UUID) error
	// PendingForAnchor counts the anchor's still-pending events (the aggregate flip).
	PendingForAnchor(ctx context.Context, anchor memory.Anchor) (int, error)
}

// MemOutbox is a concurrency-safe in-memory graph-sync outbox. Producers Put events;
// graphd reads them via the Reader interface.
type MemOutbox struct {
	mu     sync.Mutex
	seq    uint64
	order  []uuid.UUID
	events map[uuid.UUID]pendingEvent
}

type pendingEvent struct {
	ev   Event
	seq  uint64
	done bool
}

// NewMemOutbox returns an empty in-memory outbox.
func NewMemOutbox() *MemOutbox {
	return &MemOutbox{events: make(map[uuid.UUID]pendingEvent)}
}

// Put appends one event per supplied GraphSyncEvent, stamped with the anchor and
// participant. Called by the mem producer stores inside their write critical section.
func (o *MemOutbox) Put(anchor memory.Anchor, participantID uuid.UUID, evs []enrichment.GraphSyncEvent) {
	if len(evs) == 0 {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, e := range evs {
		id := uuid.New()
		o.seq++
		o.events[id] = pendingEvent{
			ev:  Event{EventID: id, Anchor: anchor, ParticipantID: participantID, Type: e.Type, Payload: e.Payload},
			seq: o.seq,
		}
		o.order = append(o.order, id)
	}
}

// Pending implements Reader.
func (o *MemOutbox) Pending(ctx context.Context, limit int) ([]Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []Event
	for _, id := range o.order {
		pe := o.events[id]
		if pe.done {
			continue
		}
		out = append(out, pe.ev)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

// MarkConsumed implements Reader.
func (o *MemOutbox) MarkConsumed(ctx context.Context, eventID uuid.UUID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if pe, ok := o.events[eventID]; ok {
		pe.done = true
		o.events[eventID] = pe
	}
	return nil
}

// PendingForAnchor implements Reader.
func (o *MemOutbox) PendingForAnchor(ctx context.Context, anchor memory.Anchor) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, pe := range o.events {
		if !pe.done && pe.ev.Anchor == anchor {
			n++
		}
	}
	return n, nil
}
