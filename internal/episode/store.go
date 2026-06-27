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

// Boundary is the new span a retrospective boundary MOVE sets on an episode (spec §5.5).
// EndTime uses the +∞ sentinel (memory.MaxTime) while the episode is still open.
type Boundary struct {
	StartTime     time.Time
	EndTime       time.Time
	StartRecordID *uuid.UUID
	EndRecordID   *uuid.UUID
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

	// MoveBoundary applies a retrospective boundary MOVE (spec §5.5, design §8.4): a pure
	// episodes UPDATE of start_time/end_time/start_record_id/end_record_id (+ corrected_at,
	// correction_count++). It does NOT mutate the ledger and needs NO projection backfill —
	// raw-turn membership is derived at read time (contract §3.5), so the move is reflected
	// immediately. Same episode_id (a move, not a merge/split, which is out of scope, §5.5).
	MoveBoundary(ctx context.Context, episodeID uuid.UUID, b Boundary, at time.Time) error

	// ListConsolidatable returns up to limit episodes eligible for consolidation
	// (design §5.1): every closed episode, plus every open episode idle since before
	// idleBefore (the soft-close watermark, reused from Phase 2). Ordered by updated_at
	// so recently-changed episodes consolidate promptly. The consolidation poller
	// signature-checks each candidate and skips it cheaply when unchanged.
	ListConsolidatable(ctx context.Context, idleBefore time.Time, limit int) ([]Episode, error)
}
