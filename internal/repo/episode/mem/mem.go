// Package mem is an in-memory episode.Store for `make local` and unit tests.
package mem

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/episode"
)

// Store is a concurrency-safe in-memory EpisodeStore.
type Store struct {
	mu   sync.RWMutex
	rows map[uuid.UUID]episode.Episode
}

// New returns an empty in-memory episode store.
func New() *Store { return &Store{rows: make(map[uuid.UUID]episode.Episode)} }

// Create implements episode.Store.
func (s *Store) Create(ctx context.Context, e *episode.Episode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if e.EpisodeID == uuid.Nil {
		return fmt.Errorf("episode mem: episode_id required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.rows[e.EpisodeID]; ok {
		return fmt.Errorf("episode mem: %s already exists", e.EpisodeID)
	}
	s.rows[e.EpisodeID] = *e
	return nil
}

// Update implements episode.Store.
func (s *Store) Update(ctx context.Context, e *episode.Episode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.rows[e.EpisodeID]; !ok {
		return fmt.Errorf("episode mem: %s not found", e.EpisodeID)
	}
	s.rows[e.EpisodeID] = *e
	return nil
}

// OpenEpisode implements episode.Store.
func (s *Store) OpenEpisode(ctx context.Context, participantID, conversationID uuid.UUID) (*episode.Episode, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var best *episode.Episode
	for _, e := range s.rows {
		if e.Status != episode.StatusOpen || e.ParticipantID != participantID || e.ConversationID != conversationID {
			continue
		}
		if best == nil || e.StartTime.After(best.StartTime) {
			cp := e
			best = &cp
		}
	}
	if best == nil {
		return nil, false, nil
	}
	return best, true, nil
}

// Member implements episode.Store (the §6.1 membership predicate).
func (s *Store) Member(ctx context.Context, participantID, conversationID uuid.UUID, ts time.Time) (*episode.Episode, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var best *episode.Episode
	for _, e := range s.rows {
		if e.ParticipantID != participantID || e.ConversationID != conversationID {
			continue
		}
		// start_time <= ts < end_time (half-open).
		if ts.Before(e.StartTime) || !ts.Before(e.EndTime) {
			continue
		}
		if best == nil || e.StartTime.After(best.StartTime) {
			cp := e
			best = &cp
		}
	}
	if best == nil {
		return nil, false, nil
	}
	return best, true, nil
}

// Get implements episode.Store.
func (s *Store) Get(ctx context.Context, episodeID uuid.UUID) (*episode.Episode, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.rows[episodeID]
	if !ok {
		return nil, false, nil
	}
	return &e, true, nil
}

// CloseIdle implements episode.Store.
func (s *Store) CloseIdle(ctx context.Context, before time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id, e := range s.rows {
		if e.Status != episode.StatusOpen || !e.LastActivity.Before(before) {
			continue
		}
		e.EndTime = e.LastActivity.Add(time.Microsecond) // exclusive upper bound just past last activity
		e.Status = episode.StatusClosed
		e.UpdatedAt = time.Now().UTC()
		s.rows[id] = e
		n++
	}
	return n, nil
}
