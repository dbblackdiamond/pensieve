// Package mem is an in-memory meta.Store for `make local` and unit tests.
package mem

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// Store is a concurrency-safe in-memory MetadataStore.
type Store struct {
	mu      sync.RWMutex
	rows    map[memory.Anchor]meta.ProcessingState
	lastSig map[sigKey]int64 // dedup ledger: (anchor, signal) -> last counted micros
	clock   func() time.Time
}

// sigKey is the dedup key for reinforcement signals.
type sigKey struct {
	anchor memory.Anchor
	signal string
}

// New returns an empty in-memory meta store.
func New() *Store {
	return &Store{
		rows:    make(map[memory.Anchor]meta.ProcessingState),
		lastSig: make(map[sigKey]int64),
		clock:   time.Now,
	}
}

// InitProcessing implements meta.Store. It is an idempotent upsert: an existing
// row is left untouched so a retry never clobbers stage progress.
func (s *Store) InitProcessing(ctx context.Context, anchor memory.Anchor, priority string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.rows[anchor]; ok {
		return nil
	}
	s.rows[anchor] = meta.ProcessingState{
		Anchor:              anchor,
		VectorStatus:        meta.StatusPending,
		EpisodeStatus:       meta.StatusPending,
		ExtractionStatus:    meta.StatusPending,
		GraphSyncStatus:     meta.StatusPending,
		CausalLinkStatus:    meta.StatusPending,
		BeliefStatus:        meta.StatusPending,
		ConsolidationStatus: meta.StatusNotStarted,
		Priority:            priority,
		UpdatedAt:           s.clock().UTC(),
	}
	return nil
}

// GetProcessingState implements meta.Store.
func (s *Store) GetProcessingState(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]meta.ProcessingState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[memory.Anchor]meta.ProcessingState, len(anchors))
	for _, a := range anchors {
		if ps, ok := s.rows[a]; ok {
			out[a] = ps
		}
	}
	return out, nil
}

// SetStageStatus implements meta.Store.
func (s *Store) SetStageStatus(ctx context.Context, anchor memory.Anchor, stage meta.Stage, status meta.StageStatus, errMsg string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ps, ok := s.rows[anchor]
	if !ok {
		return nil
	}
	switch stage {
	case meta.StageVector:
		ps.VectorStatus = status
	case meta.StageEpisode:
		ps.EpisodeStatus = status
	case meta.StageExtraction:
		ps.ExtractionStatus = status
	case meta.StageGraphSync:
		ps.GraphSyncStatus = status
	case meta.StageCausal:
		ps.CausalLinkStatus = status
	case meta.StageBelief:
		ps.BeliefStatus = status
	case meta.StageConsolidation:
		ps.ConsolidationStatus = status
	}
	if status == meta.StatusFailed {
		ps.LastError = errMsg
	}
	ps.UpdatedAt = s.clock().UTC()
	s.rows[anchor] = ps
	return nil
}

// OldestPending implements meta.Store.
func (s *Store) OldestPending(ctx context.Context, stage meta.Stage) (time.Time, bool, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var oldest time.Time
	found := false
	for a, ps := range s.rows {
		if statusFor(ps, stage) != meta.StatusPending {
			continue
		}
		t := a.Time()
		if !found || t.Before(oldest) {
			oldest, found = t, true
		}
	}
	return oldest, found, nil
}

// ListPending implements meta.Store.
func (s *Store) ListPending(ctx context.Context, stage meta.Stage, limit int) ([]memory.Anchor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, nil
	}
	s.mu.RLock()
	pending := make([]memory.Anchor, 0)
	for a, ps := range s.rows {
		if statusFor(ps, stage) == meta.StatusPending {
			pending = append(pending, a)
		}
	}
	s.mu.RUnlock()

	sort.Slice(pending, func(i, j int) bool {
		if pending[i].TSMicros != pending[j].TSMicros {
			return pending[i].TSMicros < pending[j].TSMicros
		}
		return pending[i].RecordID.String() < pending[j].RecordID.String()
	})
	if len(pending) > limit {
		pending = pending[:limit]
	}
	return pending, nil
}

func (s *Store) ListPendingReady(ctx context.Context, stage, dependsOn meta.Stage, limit int) ([]memory.Anchor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, nil
	}
	s.mu.RLock()
	ready := make([]memory.Anchor, 0)
	for a, ps := range s.rows {
		if statusFor(ps, stage) == meta.StatusPending && statusFor(ps, dependsOn) == meta.StatusDone {
			ready = append(ready, a)
		}
	}
	s.mu.RUnlock()

	sort.Slice(ready, func(i, j int) bool {
		if ready[i].TSMicros != ready[j].TSMicros {
			return ready[i].TSMicros < ready[j].TSMicros
		}
		return ready[i].RecordID.String() < ready[j].RecordID.String()
	})
	if len(ready) > limit {
		ready = ready[:limit]
	}
	return ready, nil
}

// BumpReinforcement implements meta.Store with windowed dedup per (anchor, signal).
func (s *Store) BumpReinforcement(ctx context.Context, anchors []memory.Anchor, signal string, atMicros, windowMicros int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range anchors {
		ps, ok := s.rows[a]
		if !ok {
			continue // no processing_state row — nothing to reinforce
		}
		k := sigKey{anchor: a, signal: signal}
		if last, seen := s.lastSig[k]; seen && atMicros-last < windowMicros {
			continue // within the dedup window — do not re-count
		}
		s.lastSig[k] = atMicros
		ps.ReinforcementCount++
		ps.UpdatedAt = s.clock().UTC()
		s.rows[a] = ps
	}
	return nil
}

// SetPriority implements meta.Store.
func (s *Store) SetPriority(ctx context.Context, anchor memory.Anchor, priority string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ps, ok := s.rows[anchor]
	if !ok {
		return nil
	}
	ps.Priority = priority
	ps.UpdatedAt = s.clock().UTC()
	s.rows[anchor] = ps
	return nil
}

// ListReinforced implements meta.Store: normal-priority anchors with count >= minCount,
// most-reinforced first (then by anchor for determinism), capped at limit.
func (s *Store) ListReinforced(ctx context.Context, minCount, limit int) ([]memory.Anchor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, nil
	}
	s.mu.RLock()
	type rc struct {
		a memory.Anchor
		c int
	}
	var cand []rc
	for a, ps := range s.rows {
		if ps.Priority == meta.PriorityNormal && ps.ReinforcementCount >= minCount {
			cand = append(cand, rc{a, ps.ReinforcementCount})
		}
	}
	s.mu.RUnlock()
	sort.Slice(cand, func(i, j int) bool {
		if cand[i].c != cand[j].c {
			return cand[i].c > cand[j].c
		}
		return cand[i].a.RecordID.String() < cand[j].a.RecordID.String()
	})
	if len(cand) > limit {
		cand = cand[:limit]
	}
	out := make([]memory.Anchor, len(cand))
	for i, c := range cand {
		out[i] = c.a
	}
	return out, nil
}

func statusFor(ps meta.ProcessingState, stage meta.Stage) meta.StageStatus {
	switch stage {
	case meta.StageEpisode:
		return ps.EpisodeStatus
	case meta.StageExtraction:
		return ps.ExtractionStatus
	case meta.StageGraphSync:
		return ps.GraphSyncStatus
	case meta.StageCausal:
		return ps.CausalLinkStatus
	case meta.StageBelief:
		return ps.BeliefStatus
	case meta.StageConsolidation:
		return ps.ConsolidationStatus
	default:
		return ps.VectorStatus
	}
}
