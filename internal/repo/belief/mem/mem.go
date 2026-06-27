// Package mem is an in-memory belief.Store (AssertionStore) for `make local` and
// unit tests. Like the other Phase-3/4 mem stores it owns belief_status (via the
// injected meta.Store), flipped in the same call that writes the assertion/revision
// rows — mem has no crash, so the strict single-tx guarantee is proven only by the
// postgres adapter. Content is never mutated in place (§4.1): a revised belief is a
// new row; supersession only flips the old row's status/valid_until.
package mem

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// outboxPutter is the optional shared graph-sync outbox (graphsync.MemOutbox).
type outboxPutter interface {
	Put(anchor memory.Anchor, participantID uuid.UUID, evs []enrichment.GraphSyncEvent)
}

// Store is a concurrency-safe in-memory assertion store.
type Store struct {
	mu         sync.Mutex
	meta       meta.Store
	assertions map[uuid.UUID]belief.Assertion
	revisions  map[uuid.UUID]belief.Revision
	events     []enrichment.GraphSyncEvent
	outbox     outboxPutter
}

// SetOutbox wires the shared graph-sync outbox (cli/local.go).
func (s *Store) SetOutbox(o outboxPutter) { s.outbox = o }

// New returns an empty in-memory assertion store.
func New(metaStore meta.Store) *Store {
	return &Store{
		meta:       metaStore,
		assertions: make(map[uuid.UUID]belief.Assertion),
		revisions:  make(map[uuid.UUID]belief.Revision),
	}
}

// PromoteClaim implements belief.Store (no status flip — CompleteBelief owns it).
func (s *Store) PromoteClaim(ctx context.Context, a belief.Assertion, rev belief.Revision, events []enrichment.GraphSyncEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if _, exists := s.assertions[a.ClaimID]; !exists {
		s.assertions[a.ClaimID] = a // ON CONFLICT DO NOTHING
	}
	if _, exists := s.revisions[rev.RevisionID]; !exists {
		s.revisions[rev.RevisionID] = rev
	}
	s.events = append(s.events, events...)
	outbox := s.outbox
	s.mu.Unlock()
	if outbox != nil {
		outbox.Put(a.Source, a.ParticipantID, events)
	}
	return nil
}

// Supersede implements belief.Store (no status flip — CompleteBelief owns it).
func (s *Store) Supersede(ctx context.Context, oldClaimID uuid.UUID, decisionTime time.Time, a belief.Assertion, rev belief.Revision, events []enrichment.GraphSyncEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	// New active assertion (idempotent).
	if _, exists := s.assertions[a.ClaimID]; !exists {
		s.assertions[a.ClaimID] = a
	}
	// Close the old one: status superseded, superseded_by, valid_until = decisionTime.
	// Content (subject/predicate/object) is left untouched (§4.1 no in-place mutation).
	if old, ok := s.assertions[oldClaimID]; ok && old.Status == belief.StatusActive {
		newID := a.ClaimID
		old.Status = belief.StatusSuperseded
		old.SupersededByClaimID = &newID
		old.ValidUntil = decisionTime
		s.assertions[oldClaimID] = old
	}
	if _, exists := s.revisions[rev.RevisionID]; !exists {
		s.revisions[rev.RevisionID] = rev
	}
	s.events = append(s.events, events...)
	outbox := s.outbox
	s.mu.Unlock()
	if outbox != nil {
		outbox.Put(a.Source, a.ParticipantID, events)
	}
	return nil
}

// CompleteBelief implements belief.Store: flip belief_status=done (the single owner
// of the column), called once per record after all its claims are written.
func (s *Store) CompleteBelief(ctx context.Context, sourceAnchor memory.Anchor) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.meta.SetStageStatus(ctx, sourceAnchor, meta.StageBelief, meta.StatusDone, "")
}

// ActiveBySubjectPredicate implements belief.Store.
func (s *Store) ActiveBySubjectPredicate(ctx context.Context, participantID uuid.UUID, subject, predicate string) ([]belief.Assertion, error) {
	subjN, predN := belief.NormalizeSubject(subject), belief.NormalizeSubject(predicate)
	return s.filter(ctx, func(a belief.Assertion) bool {
		return a.ParticipantID == participantID && a.Status == belief.StatusActive &&
			belief.NormalizeSubject(a.Subject) == subjN && belief.NormalizeSubject(a.Predicate) == predN
	})
}

// Current implements belief.Store.
func (s *Store) Current(ctx context.Context, participantID uuid.UUID, subject string) ([]belief.Assertion, error) {
	subjN := belief.NormalizeSubject(subject)
	return s.filter(ctx, func(a belief.Assertion) bool {
		return a.ParticipantID == participantID && a.Status == belief.StatusActive &&
			belief.NormalizeSubject(a.Subject) == subjN
	})
}

// AsOfValidTime implements belief.Store: assertions whose [valid_from, valid_until)
// contains t. Reads the immutable rows directly (§7.3) — no log fallback needed.
func (s *Store) AsOfValidTime(ctx context.Context, participantID uuid.UUID, subject string, t time.Time) ([]belief.Assertion, error) {
	subjN := belief.NormalizeSubject(subject)
	return s.filter(ctx, func(a belief.Assertion) bool {
		return a.ParticipantID == participantID && belief.NormalizeSubject(a.Subject) == subjN &&
			!t.Before(a.ValidFrom) && t.Before(a.ValidUntil)
	})
}

// AsKnownAt implements belief.Store: revisions with decision_time <= k, ordered by
// decision_time (bi-temporal reconstruction from content snapshots).
func (s *Store) AsKnownAt(ctx context.Context, participantID uuid.UUID, subject string, k time.Time) ([]belief.Revision, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	subjN := belief.NormalizeSubject(subject)
	s.mu.Lock()
	var out []belief.Revision
	for _, r := range s.revisions {
		if r.ParticipantID == participantID && belief.NormalizeSubject(r.Subject) == subjN && !r.DecisionTime.After(k) {
			out = append(out, r)
		}
	}
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if !out[i].DecisionTime.Equal(out[j].DecisionTime) {
			return out[i].DecisionTime.Before(out[j].DecisionTime)
		}
		return out[i].RevisionID.String() < out[j].RevisionID.String()
	})
	return out, nil
}

// HasActiveBySource implements belief.Store: whether any active assertion was extracted
// from the given source record.
func (s *Store) HasActiveBySource(ctx context.Context, source memory.Anchor) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.assertions {
		if a.Status == belief.StatusActive && a.Source.RecordID == source.RecordID {
			return true, nil
		}
	}
	return false, nil
}

func (s *Store) filter(ctx context.Context, match func(belief.Assertion) bool) ([]belief.Assertion, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	var out []belief.Assertion
	for _, a := range s.assertions {
		if match(a) {
			out = append(out, a)
		}
	}
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ValidFrom.Before(out[j].ValidFrom) })
	return out, nil
}

// --- inspection (test-only) ---

// Assertion returns an assertion by id (for tests).
func (s *Store) Assertion(id uuid.UUID) (belief.Assertion, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.assertions[id]
	return a, ok
}

// AssertionCount returns the number of assertion rows (for tests).
func (s *Store) AssertionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.assertions)
}

// RevisionCount returns the number of revision rows (for tests).
func (s *Store) RevisionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.revisions)
}
