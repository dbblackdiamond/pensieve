// Package semantic declares the SemanticStore port and its document type. The
// semantic projection is a POINTER system: each stored vector carries the Anchor
// back into the timeline (contract §8), never canonical content ownership. Search
// returns Anchors + scores; the caller resolves them through the TimelineStore.
// There is intentionally no episode_id — membership is derived (contract §6.2).
package semantic

import (
	"context"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// MemoryVector is one embedded, timeline-anchored document in the semantic store.
type MemoryVector struct {
	Anchor         memory.Anchor
	ParticipantID  uuid.UUID
	ConversationID uuid.UUID
	RecordType     memory.RecordType
	Embedding      []float32
	ModelVersion   string // embedding_model_version: targets stale vectors on re-embed
	Content        string
	Summary        string
	Topics         []string
}

// SemanticHit is one search result: a pointer back into the timeline plus its
// similarity score. It carries ConversationID so semantic_to_episode can run the
// conversation-scoped membership lookup without a second round-trip.
type SemanticHit struct {
	Anchor         memory.Anchor
	ParticipantID  uuid.UUID
	ConversationID uuid.UUID
	RecordType     memory.RecordType
	ModelVersion   string
	Score          float32 // cosine similarity in [-1, 1]; higher is more similar
}

// SearchOpts narrows a search beyond the mandatory participant scope.
type SearchOpts struct {
	// ConversationID, if non-nil, restricts results to that conversation.
	ConversationID *uuid.UUID
	// RecordTypes, if non-empty, restricts results to those record types.
	RecordTypes []memory.RecordType
}

// Store is the SemanticStore port.
type Store interface {
	// Upsert inserts or replaces the vector keyed by its Anchor. Re-embedding the
	// same record (e.g. a model bump) overwrites in place.
	Upsert(ctx context.Context, v MemoryVector) error

	// Search returns up to k nearest neighbours to query, ranked by descending
	// cosine similarity, ALWAYS scoped to participantID (a hard isolation
	// boundary). query length must match the stored embedding dimension.
	Search(ctx context.Context, participantID uuid.UUID, query []float32, k int, opts SearchOpts) ([]SemanticHit, error)
}
