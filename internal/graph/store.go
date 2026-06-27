// Package graph declares the GraphStore port and the node/edge domain types for the
// knowledge-graph projection (design §10). The graph does NOT own episodic memory —
// it points back into the timeline: EVERY node and edge carries temporal anchors,
// and a detached node is a bug (§10.4), rejected by Upsert.
//
// Adapter-fidelity split (§5.4): the mem adapter does upsert + single-hop
// GraphToTimeline + the anchor invariant only; all multi-hop traversal correctness
// lives in the Neo4j adapter (integration-gated). See the Phase-4 spec §5.
package graph

import (
	"context"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// NodeLabel enumerates graph node kinds (design §10.2). Record-endpoint nodes of a
// causal edge are TimelineRecordReference.
type NodeLabel string

const (
	LabelEntity             NodeLabel = "Entity"
	LabelClaim              NodeLabel = "Claim"
	LabelDecision           NodeLabel = "Decision"
	LabelEpisode            NodeLabel = "Episode"
	LabelTimelineRecord     NodeLabel = "TimelineRecordReference"
	LabelConsolidatedMemory NodeLabel = "ConsolidatedMemory" // Phase 5 consolidation projection (§5.6)
)

// EdgeType enumerates graph edge kinds (design §10.3).
type EdgeType string

const (
	EdgeMentions      EdgeType = "mentions"
	EdgeSupersedes    EdgeType = "supersedes"
	EdgeRevises       EdgeType = "revises"
	EdgeContinues     EdgeType = "continues"
	EdgeBackReference EdgeType = "back_references"
	EdgeCauses        EdgeType = "causes"
	EdgeDependsOn     EdgeType = "depends_on"
	// Phase 5 consolidation edges (§5.6): a ConsolidatedMemory belongs_to its
	// Episode and expands_on the pivotal turns / prior consolidated memory it distils.
	EdgeBelongsToEpisode EdgeType = "belongs_to_episode"
	EdgeExpandsOn        EdgeType = "expands_on"
)

// Anchored is the temporal-anchor invariant every node and edge MUST carry (design
// §10.4): an Anchor back into the timeline, plus the bounded tenant/episode dims.
type Anchored struct {
	Anchor         memory.Anchor
	ParticipantID  uuid.UUID
	ConversationID uuid.UUID
	TurnID         uuid.UUID
	EpisodeID      *uuid.UUID // resolved at sync time; nil if no episode yet
	Confidence     float64
}

// Valid reports whether the anchor invariant holds: a non-zero Anchor back into the
// timeline AND a participant (the hard tenant boundary). Upsert rejects anything for
// which this is false — a node with no timeline anchor or no tenant is detached.
func (a Anchored) Valid() bool { return !a.Anchor.IsZero() && a.ParticipantID != uuid.Nil }

// Node is one graph node, keyed by a stable identity (a record id, claim id, …).
type Node struct {
	Key   string // stable node identity within (participant, label)
	Label NodeLabel
	Anchored
}

// Edge is one graph edge between two node keys.
type Edge struct {
	Type EdgeType
	From string
	To   string
	Anchored
}

// Query is a single-hop graph_to_timeline lookup: from a seed node, follow edges of
// the given type and return the neighbours' anchors.
type Query struct {
	SeedKey  string
	EdgeType EdgeType
	Limit    int
}

// Store is the GraphStore port.
type Store interface {
	// Upsert writes nodes and edges idempotently. It REJECTS any node or edge whose
	// anchor invariant is unsatisfied (Anchored.Valid() == false) — a detached node
	// is a bug (§10.4).
	Upsert(ctx context.Context, nodes []Node, edges []Edge) error

	// GraphToTimeline returns the anchors of the seed's single-hop neighbours along
	// q.EdgeType. The caller resolves them against the ledger. Multi-hop traversal is
	// the Neo4j adapter's job, not this single-hop primitive.
	GraphToTimeline(ctx context.Context, q Query) ([]memory.Anchor, error)
}

// ErrDetachedNode is returned by Upsert when a node/edge fails the anchor invariant.
var ErrDetachedNode = detachedErr{}

type detachedErr struct{}

func (detachedErr) Error() string {
	return "graph: detached node/edge rejected — missing timeline anchor (design §10.4)"
}
