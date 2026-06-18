// Package retrieval composes the timeline + semantic + episode stores into the
// timeline-anchored retrieval read paths (design §9, §17.7). Every result is
// normalized evidence that points back into the timeline and carries projection
// freshness with TYPED field absence (contract §5.2), so a caller never confuses
// "not in this episode" with "not yet enriched". Phase 5 formalizes these behind
// the bounded/cursored gRPC/REST primitive API; Phase 2 implements + tests them.
package retrieval

import (
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// ProjectionFreshness reports how current each async projection is for a record.
// Lag is computed from the Anchor's timestamp (contract §5.2), not a second ledger
// round-trip. Later phases extend this with causal/graph/enrichment stages.
type ProjectionFreshness struct {
	Vector    meta.StageStatus
	Episode   meta.StageStatus
	LagMicros int64 // nowMicros - anchor.TSMicros at the time of the read
}

// Evidence is one normalized, timeline-anchored retrieval result. Projected fields
// are FieldState-wrapped so absence is typed (Present / AbsentNotApplicable /
// AbsentPending).
type Evidence struct {
	Anchor        memory.Anchor
	Source        string // the retrieval strategy that produced this (e.g. "semantic_to_timeline")
	RecordType    memory.RecordType
	Snippet       string
	SemanticScore memory.FieldState[float32]
	EpisodeID     memory.FieldState[uuid.UUID]
	Freshness     ProjectionFreshness
}

// EpisodeMatch is a semantic_to_episode result: the episode a hit belongs to, the
// hit's score, and the episode's ordered timeline replay.
type EpisodeMatch struct {
	EpisodeID uuid.UUID
	Start     time.Time
	End       time.Time
	Score     float32
	Records   []*memory.TimelineRecord
}

// freshnessFor builds a ProjectionFreshness from a processing-state lookup. If the
// record has no processing_state row yet (the very live tail), both stages read as
// pending.
func freshnessFor(ps meta.ProcessingState, ok bool, anchor memory.Anchor, nowMicros int64) ProjectionFreshness {
	vec, epi := meta.StatusPending, meta.StatusPending
	if ok {
		vec, epi = ps.VectorStatus, ps.EpisodeStatus
	}
	return ProjectionFreshness{Vector: vec, Episode: epi, LagMicros: nowMicros - anchor.TSMicros}
}
