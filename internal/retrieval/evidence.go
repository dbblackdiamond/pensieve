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
// round-trip. Phase 4 added the extraction/graph-sync/causal/belief stages so a
// caller can tell "not in this projection" from "not yet computed" per stage.
type ProjectionFreshness struct {
	Vector     meta.StageStatus
	Episode    meta.StageStatus
	Extraction meta.StageStatus
	GraphSync  meta.StageStatus
	Causal     meta.StageStatus
	Belief     meta.StageStatus
	LagMicros  int64 // nowMicros - anchor.TSMicros at the time of the read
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
// record has no processing_state row yet (the very live tail), every stage reads as
// pending.
func freshnessFor(ps meta.ProcessingState, ok bool, anchor memory.Anchor, nowMicros int64) ProjectionFreshness {
	f := ProjectionFreshness{
		Vector:     meta.StatusPending,
		Episode:    meta.StatusPending,
		Extraction: meta.StatusPending,
		GraphSync:  meta.StatusPending,
		Causal:     meta.StatusPending,
		Belief:     meta.StatusPending,
		LagMicros:  nowMicros - anchor.TSMicros,
	}
	if ok {
		f.Vector = ps.VectorStatus
		f.Episode = ps.EpisodeStatus
		f.Extraction = ps.ExtractionStatus
		f.GraphSync = ps.GraphSyncStatus
		f.Causal = ps.CausalLinkStatus
		f.Belief = ps.BeliefStatus
	}
	return f
}
