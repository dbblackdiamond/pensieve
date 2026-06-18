// Package episode declares the EpisodeStore port and the Episode domain type.
// Episodes are the correctable index of discourse spans; membership is DERIVED at
// read time by the conversation-scoped predicate (contract §6.1), never
// denormalized into projections. The store lives in the Postgres MetadataStore and
// never SQL-joins the swappable ledger. See docs/specs/2026-06-17-phase-2-episodes-semantic.md.
package episode

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Status is an episode's lifecycle state. Episodes are provisional throughout
// Phase 2 (boundaries are corrected in Phase 5).
type Status string

const (
	// StatusOpen: the episode is still accumulating turns; end_time is the +∞
	// sentinel (memory.MaxTime) so the membership predicate matches the live tail.
	StatusOpen Status = "open"
	// StatusClosed: the episode has been bounded (by a detected boundary or the
	// soft-close idle sweep); end_time collapses to last_activity.
	StatusClosed Status = "closed"
)

// Episode is a temporally + semantically coherent span of one conversation
// (design §8.3). EndTime is memory.MaxTime while open.
type Episode struct {
	EpisodeID      uuid.UUID
	ParticipantID  uuid.UUID
	ConversationID uuid.UUID
	StartTime      time.Time
	EndTime        time.Time // memory.MaxTime while open
	LastActivity   time.Time // ts of the most recent member; drives gap detection + soft-close
	StartRecordID  *uuid.UUID
	EndRecordID    *uuid.UUID
	TopicSummary   string
	Status         Status
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// Store is the EpisodeStore port.
type Store interface {
	// Create inserts a new (typically open) episode. EpisodeID must be set.
	Create(ctx context.Context, e *Episode) error

	// Update persists the mutable fields of an existing episode (end_time,
	// last_activity, end_record_id, topic_summary, status) by EpisodeID.
	Update(ctx context.Context, e *Episode) error

	// OpenEpisode returns the single open episode for (participant, conversation),
	// or ok=false if none is open.
	OpenEpisode(ctx context.Context, participantID, conversationID uuid.UUID) (e *Episode, ok bool, err error)

	// Member returns the episode whose conversation-scoped span contains ts — the
	// §6.1 predicate: participant + conversation match AND start_time <= ts <
	// end_time. If several match (overlap edge cases) the most recently started one
	// wins. ok=false if none contains ts.
	Member(ctx context.Context, participantID, conversationID uuid.UUID, ts time.Time) (e *Episode, ok bool, err error)

	// Get returns an episode by id.
	Get(ctx context.Context, episodeID uuid.UUID) (e *Episode, ok bool, err error)

	// CloseIdle closes every open episode whose last_activity is strictly before
	// `before` (end_time := last_activity, status := closed), returning the count.
	// This is the soft-close watermark sweep: an idle open episode becomes
	// consolidatable and gets a bounded upper edge. Idempotent.
	CloseIdle(ctx context.Context, before time.Time) (int, error)
}
