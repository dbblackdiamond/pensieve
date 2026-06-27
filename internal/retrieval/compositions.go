package retrieval

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// TimelineDiff returns what CHANGED for a participant (and optional subject) between two
// times (§6.5, §17.7 timeline_diff): the records APPENDED in [from, to) plus — when a
// subject and the belief reader are present — the belief REVISIONS whose decision_time falls
// in [from, to) (status transitions, the as-known-at view at the two endpoints). Combined,
// time-ordered, bounded + cursored. This is a COMPOSITION over the timeline + belief
// primitives; it owns no iteration loop (the orchestrator does — plan §1).
func (r *Retriever) TimelineDiff(ctx context.Context, participantID uuid.UUID, subject string, from, to time.Time, limit int, cursor string) (Page, error) {
	recs, err := r.tl.Window(ctx, participantID, from, to)
	if err != nil {
		return Page{}, fmt.Errorf("timeline diff window: %w", err)
	}
	base, err := r.pageFromRecords(ctx, recs, "timeline_diff", 0, "")
	if err != nil {
		return Page{}, err
	}
	out := base.Evidence

	if subject != "" && r.belief != nil {
		revs, err := r.belief.AsKnownAt(ctx, participantID, subject, to)
		if err != nil {
			return Page{}, fmt.Errorf("timeline diff belief: %w", err)
		}
		for _, ev := range revisionsToEvidence(revs, r.nowMicros()) {
			// Only the transitions inside the window are "what changed".
			t := ev.Anchor.Time()
			if (from.IsZero() || !t.Before(from)) && (to.IsZero() || t.Before(to)) {
				ev.Source = "timeline_diff"
				out = append(out, ev)
			}
		}
	}
	sortEvidenceByTime(out)
	return paginate(out, "timeline_diff", cursor, limit)
}

// EvolutionRetrieval returns temporally-separated evidence for how a topic/belief evolved
// (§6.5, §18.4 iterative_evolution_retrieval): semantic hits resolved to the timeline (the
// topic's chronological footprint) PLUS the belief revision snapshots for the subject (how
// the belief changed). ONE bounded pass — "iterative" names the evidence SHAPE, not a
// control loop on Pensieve's side (§6.5): the external orchestrator owns iteration.
func (r *Retriever) EvolutionRetrieval(ctx context.Context, participantID uuid.UUID, queryText, subject string, k int) (Page, error) {
	if r.embedder == nil || r.sem == nil {
		return Page{}, ErrStrategyUnavailable
	}
	semEv, err := r.SemanticToTimeline(ctx, participantID, queryText, k)
	if err != nil {
		return Page{}, fmt.Errorf("evolution semantic: %w", err)
	}
	out := make([]Evidence, 0, len(semEv))
	for _, ev := range semEv {
		ev.Source = "iterative_evolution_retrieval"
		out = append(out, ev)
	}
	if subject != "" && r.belief != nil {
		revs, err := r.belief.AsKnownAt(ctx, participantID, subject, r.clock().UTC())
		if err != nil {
			return Page{}, fmt.Errorf("evolution belief: %w", err)
		}
		for _, ev := range revisionsToEvidence(revs, r.nowMicros()) {
			ev.Source = "iterative_evolution_retrieval"
			out = append(out, ev)
		}
	}
	sortEvidenceByTime(out)
	// Bounded (§6.3): the merged semantic-footprint + belief-evolution set is capped so an
	// unbounded revision history cannot blow the response. The semantic side is already
	// bounded by k; the cap bounds the union.
	out = dedupByAnchor(out)
	if cap := evolutionCap(k); len(out) > cap {
		out = out[:cap]
	}
	return Page{Evidence: out}, nil
}

// evolutionCap bounds the evolution union relative to the caller's k (a small multiple, so a
// few temporally-separated windows survive but a long revision tail cannot run unbounded).
func evolutionCap(k int) int {
	if k <= 0 {
		return defaultPageLimit
	}
	if c := k * 4; c < defaultPageLimit {
		return c
	}
	return defaultPageLimit
}

// dedupByAnchor collapses evidence sharing an anchor (semantic + belief may both surface the
// same record), keeping the first (already time-sorted) occurrence.
func dedupByAnchor(evs []Evidence) []Evidence {
	seen := make(map[memory.Anchor]bool, len(evs))
	out := evs[:0:0]
	for _, ev := range evs {
		if seen[ev.Anchor] {
			continue
		}
		seen[ev.Anchor] = true
		out = append(out, ev)
	}
	return out
}
