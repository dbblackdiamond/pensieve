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
	Vector        meta.StageStatus
	Episode       meta.StageStatus
	Extraction    meta.StageStatus
	GraphSync     meta.StageStatus
	Causal        meta.StageStatus
	Belief        meta.StageStatus
	Consolidation meta.StageStatus // EPISODE-level (§6.1): pending if the episode changed since its active consolidation
	LagMicros     int64            // nowMicros - anchor.TSMicros at the time of the read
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
	// §17.8 projected fields, FieldState-wrapped so absence is typed (Present /
	// AbsentNotApplicable / AbsentPending / AbsentTombstoned).
	CausalRole     memory.FieldState[string]   // causal_chain_replay: the link type at this hop
	BeliefStatus   memory.FieldState[string]   // belief_state_resolution: mode-dependent (§6.2)
	GraphRelations memory.FieldState[[]string] // graph_to_timeline: the edge labels followed
	// ResolveKind records how the anchor resolved against the ledger. A Tombstoned hop is
	// still surfaced (its anchor + role/relations remain), but its Snippet is empty and the
	// wire marks it AbsentTombstoned (§5.4/§13 M4) — a chain is never silently broken. A
	// Missing anchor is dropped before becoming Evidence, so this is Found or Tombstoned.
	ResolveKind memory.ResolveKind
	Freshness   ProjectionFreshness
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
		Vector:        meta.StatusPending,
		Episode:       meta.StatusPending,
		Extraction:    meta.StatusPending,
		GraphSync:     meta.StatusPending,
		Causal:        meta.StatusPending,
		Belief:        meta.StatusPending,
		Consolidation: meta.StatusNotStarted,
		LagMicros:     nowMicros - anchor.TSMicros,
	}
	if ok {
		f.Vector = ps.VectorStatus
		f.Episode = ps.EpisodeStatus
		f.Extraction = ps.ExtractionStatus
		f.GraphSync = ps.GraphSyncStatus
		f.Causal = ps.CausalLinkStatus
		f.Belief = ps.BeliefStatus
		f.Consolidation = ps.ConsolidationStatus
	}
	return f
}

// projectedAbsent builds the default §17.8 projected-field set, all AbsentNotApplicable.
// Each strategy starts from this and overrides only the fields it populates, so a field is
// never accidentally a zero-value FieldState (which would read as Present).
func projectedAbsent() (causalRole memory.FieldState[string], beliefStatus memory.FieldState[string], graphRel memory.FieldState[[]string]) {
	return memory.AbsentNotApplicable[string](), memory.AbsentNotApplicable[string](), memory.AbsentNotApplicable[[]string]()
}
