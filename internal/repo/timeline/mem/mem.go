// Package mem is an in-memory timeline.Store adapter for `make local` and unit
// tests. It is a faithful but naive implementation of the ledger contract:
// correct semantics, no persistence, no partition pruning. It is NOT a substitute
// for the engine-backed adapters in correctness-of-scale matters — the
// TimelineStore contract suite runs against it for fast feedback, and against
// TimescaleDB/QuestDB for the load-bearing guarantees.
package mem

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Store is a concurrency-safe in-memory ledger.
type Store struct {
	mu         sync.RWMutex
	records    map[memory.Anchor]*memory.TimelineRecord
	byKey      map[string]memory.Anchor // idempotency_key -> anchor
	tombstones map[memory.Anchor]string // anchor -> tier
}

// New returns an empty in-memory store.
func New() *Store {
	return &Store{
		records:    make(map[memory.Anchor]*memory.TimelineRecord),
		byKey:      make(map[string]memory.Anchor),
		tombstones: make(map[memory.Anchor]string),
	}
}

var errNilRecord = errors.New("mem: nil record")

// Append implements timeline.Store.
func (s *Store) Append(ctx context.Context, rec *memory.TimelineRecord) (memory.Anchor, error) {
	if err := ctx.Err(); err != nil {
		return memory.Anchor{}, err
	}
	if rec == nil {
		return memory.Anchor{}, errNilRecord
	}
	if err := validate(rec); err != nil {
		return memory.Anchor{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if rec.IdempotencyKey != "" {
		if a, ok := s.byKey[rec.IdempotencyKey]; ok {
			return a, nil
		}
	}

	cp := cloneRecord(rec)
	cp.TimestampStart = cp.TimestampStart.UTC().Truncate(time.Microsecond)
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = cp.TimestampStart
	}
	a := cp.Anchor()
	s.records[a] = cp
	if cp.IdempotencyKey != "" {
		s.byKey[cp.IdempotencyKey] = a
	}
	return a, nil
}

// Resolve implements timeline.Store.
func (s *Store) Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]memory.ResolveResult, len(anchors))
	for i, a := range anchors {
		res := memory.ResolveResult{Anchor: a, Kind: memory.ResolveMissing}
		if tier, ok := s.tombstones[a]; ok {
			res.Kind, res.Tier = memory.ResolveTombstoned, tier
		} else if rec, ok := s.records[a]; ok {
			res.Kind, res.Record = memory.ResolveFound, cloneRecord(rec)
		}
		out[i] = res
	}
	return out, nil
}

// Replay implements timeline.Store.
func (s *Store) Replay(ctx context.Context, participantID, conversationID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error) {
	return s.collect(ctx, func(r *memory.TimelineRecord) bool {
		return r.ParticipantID == participantID && r.ConversationID == conversationID && inRange(r.TimestampStart, from, to)
	})
}

// ReplayRange implements timeline.Store.
func (s *Store) ReplayRange(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error) {
	return s.collect(ctx, func(r *memory.TimelineRecord) bool {
		return r.ParticipantID == participantID && inRange(r.TimestampStart, from, to)
	})
}

// Window implements timeline.Store.
func (s *Store) Window(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error) {
	return s.ReplayRange(ctx, participantID, from, to)
}

// Latest implements timeline.Store.
func (s *Store) Latest(ctx context.Context, participantID uuid.UUID, n int) ([]*memory.TimelineRecord, error) {
	if n <= 0 {
		return nil, nil
	}
	asc, err := s.collect(ctx, func(r *memory.TimelineRecord) bool {
		return r.ParticipantID == participantID
	})
	if err != nil {
		return nil, err
	}
	if len(asc) > n {
		asc = asc[len(asc)-n:]
	}
	// Reverse to newest-first.
	for i, j := 0, len(asc)-1; i < j; i, j = i+1, j-1 {
		asc[i], asc[j] = asc[j], asc[i]
	}
	return asc, nil
}

// RangeAround implements timeline.Store. A tombstoned/unknown pivot yields nil
// (tombstoned rows are removed from the map). The whole operation holds one read
// lock so the pivot and its neighbors come from a consistent snapshot.
func (s *Store) RangeAround(ctx context.Context, anchor memory.Anchor, before, after int) ([]*memory.TimelineRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	anchored, ok := s.records[anchor]
	if !ok {
		return nil, nil
	}

	conv := s.collectLocked(func(r *memory.TimelineRecord) bool {
		return r.ParticipantID == anchored.ParticipantID && r.ConversationID == anchored.ConversationID
	})
	idx := -1
	for i, r := range conv {
		if r.RecordID == anchor.RecordID {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil, nil
	}
	lo := max(0, idx-before)
	hi := min(len(conv), idx+after+1)
	return conv[lo:hi], nil
}

// Tombstone implements timeline.Tombstoner: it removes the row (simulating
// retention) but keeps a marker so Resolve reports Tombstoned, not Missing. tier
// must be non-empty.
func (s *Store) Tombstone(ctx context.Context, anchor memory.Anchor, tier string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if tier == "" {
		return fmt.Errorf("mem: tombstone tier required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tombstones[anchor] = tier
	delete(s.records, anchor)
	return nil
}

func (s *Store) collect(ctx context.Context, pred func(*memory.TimelineRecord) bool) ([]*memory.TimelineRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.collectLocked(pred), nil
}

// collectLocked gathers and sorts matching record clones. The caller must hold at
// least a read lock.
func (s *Store) collectLocked(pred func(*memory.TimelineRecord) bool) []*memory.TimelineRecord {
	var out []*memory.TimelineRecord
	for _, r := range s.records {
		if pred(r) {
			out = append(out, cloneRecord(r))
		}
	}
	sortRecords(out)
	return out
}

// validate enforces the minimum field invariants of an appendable record.
func validate(r *memory.TimelineRecord) error {
	switch {
	case r.RecordID == uuid.Nil:
		return fmt.Errorf("mem: record_id required")
	case r.ParticipantID == uuid.Nil:
		return fmt.Errorf("mem: participant_id required")
	case r.TimestampStart.IsZero():
		return fmt.Errorf("mem: timestamp_start required")
	case r.RecordType == "":
		return fmt.Errorf("mem: record_type required")
	default:
		return nil
	}
}

// inRange applies half-open [from, to) semantics; a zero bound is unbounded.
func inRange(ts, from, to time.Time) bool {
	if !from.IsZero() && ts.Before(from) {
		return false
	}
	if !to.IsZero() && !ts.Before(to) {
		return false
	}
	return true
}

// sortRecords imposes the total order (timestamp_start, record_id).
func sortRecords(rs []*memory.TimelineRecord) {
	sort.Slice(rs, func(i, j int) bool {
		if !rs[i].TimestampStart.Equal(rs[j].TimestampStart) {
			return rs[i].TimestampStart.Before(rs[j].TimestampStart)
		}
		return rs[i].RecordID.String() < rs[j].RecordID.String()
	})
}

func cloneRecord(r *memory.TimelineRecord) *memory.TimelineRecord {
	cp := *r
	if r.Metadata != nil {
		cp.Metadata = append([]byte(nil), r.Metadata...)
	}
	if r.TimestampEnd != nil {
		te := *r.TimestampEnd
		cp.TimestampEnd = &te
	}
	if r.EpisodeID != nil {
		e := *r.EpisodeID
		cp.EpisodeID = &e
	}
	return &cp
}
