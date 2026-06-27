// Package consolidated holds the consolidation domain: the ConsolidatedMemory type,
// the ConsolidatedStore + Summarizer ports, and the episode-lease summarizer daemon
// (design §15–§16). Consolidation's unit (an episode) is MUTABLE (re-opens), RECURRING
// (boundaries are correctable + reversible), and NON-DETERMINISTICALLY summarized (an
// LLM) — so it cannot reuse Phase-4's content-derived-id idempotency. Instead each
// re-consolidation advances a monotonic per-episode GENERATION (never a content hash),
// the ledger episode_summary record is the SOLE home of the narrative, a per-episode
// lease serializes pollers, and boundary correction NEVER mutates the ledger.
//
// See docs/specs/2026-06-26-phase-5-consolidation-retrieval-api.md §3–§5.
package consolidated

import (
	"context"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// RetentionTier is the age-tier retention RECOMMENDATION for an episode's records
// (design §16.4). It is advice, not a delete: raw turns are never deleted.
type RetentionTier string

const (
	TierRecent RetentionTier = "recent" // full turn-level fidelity
	TierMedium RetentionTier = "medium" // summary + pivotal turns
	TierOld    RetentionTier = "old"    // distilled claims/relationships + consolidated memory
)

// Status is a consolidated memory's lifecycle. Supersession is tracked via status +
// SupersededByID, NEVER by deleting rows (§16.4).
type Status string

const (
	StatusActive     Status = "active"
	StatusSuperseded Status = "superseded"
)

// ConsolidatedMemory is one GENERATION of an episode's consolidation (design §5.1,
// §16.3). The id is deterministic in (episode_id, generation) — NOT content — so a
// reverted content state advances the monotonic generation to a fresh id and never
// collides with an already-superseded row (§13/B2).
type ConsolidatedMemory struct {
	ConsolidatedMemoryID uuid.UUID
	EpisodeID            uuid.UUID // the consolidation UNIT's identity, not a membership pointer (§4.1)
	Generation           int       // monotonic; a reverted content state still advances it
	ParticipantID        uuid.UUID
	ConversationID       uuid.UUID
	ContentSignature     string        // SHA-256(members + Content + bounds); EXCLUDES status (§13/M8)
	SummaryAnchor        memory.Anchor // the episode_summary ledger record — the summary's SOLE home (§3.2)
	Topics               []string
	PivotalAnchors       []memory.Anchor // pivotal turns (§5.3); never tombstoned
	RetentionTier        RetentionTier
	Status               Status
	SupersededByID       *uuid.UUID
	CreatedAt            time.Time
}

// consolidatedNamespace scopes the deterministic consolidated_memory_id so it never
// collides with another subsystem's deterministic ids.
var consolidatedNamespace = uuid.MustParse("c0a1d2e3-f405-4617-8829-0a1b2c3d4e5f")

// DeterministicID derives the stable consolidated_memory_id from (episode, generation),
// so a crash-retry of the SAME generation is an ON CONFLICT no-op while a genuine change
// (a fresh generation) always yields a new id that cannot collide with a superseded row.
func DeterministicID(episodeID uuid.UUID, generation int) uuid.UUID {
	return uuid.NewSHA1(consolidatedNamespace, []byte(episodeID.String()+"|"+strconv.Itoa(generation)))
}

// Store is the ConsolidatedStore port — the generation-keyed, supersede-never-delete
// projection writer (design §5.1). It owns NO per-record processing_state fan-out (§4.4):
// consolidation status is tracked at the episode level on the active row.
type Store interface {
	// WriteConsolidation persists one generation in ONE transaction (§5.1 step 4):
	//   1. UPDATE the prior active row(s) for this episode -> superseded (superseded_by_id
	//      = cm.ConsolidatedMemoryID), EXCLUDING cm's own id — so the partial unique index
	//      never sees two active rows (§13/B1: UPDATE-old-before-INSERT-new);
	//   2. INSERT cm as active ON CONFLICT (consolidated_memory_id) DO NOTHING (the same-
	//      generation crash-heal no-op);
	//   3. emit the consolidated_memory_created outbox event(s) (§5.6).
	// It is idempotent: a re-drive of the same generation leaves exactly one active row.
	WriteConsolidation(ctx context.Context, cm ConsolidatedMemory, events []enrichment.GraphSyncEvent) error

	// ActiveForEpisode returns the active consolidation for an episode (ok=false if none).
	// The active row is always the highest generation (supersede-never-delete keeps it so),
	// so the daemon derives the next generation as ActiveForEpisode().Generation + 1.
	ActiveForEpisode(ctx context.Context, episodeID uuid.UUID) (cm ConsolidatedMemory, ok bool, err error)

	// IsPivotal reports whether the anchor is a pivotal turn of ANY consolidation
	// generation, of ANY episode (a GLOBAL participation check, §5.4/§13 M4). A pivotal
	// turn is never tombstone-eligible — including when pivotal to an episode other than
	// the one being retention-swept.
	IsPivotal(ctx context.Context, anchor memory.Anchor) (bool, error)

	// ReferencedSummaries returns the summary_record_ids named by EVERY consolidation
	// generation (active + superseded) for an episode. The ledger→projection reconciliation
	// (§5.1a) uses it to tell a superseded summary record (known, fine) from an
	// abandoned-generation one (a crash left an episode_summary record with no projection
	// row — flagged as an orphan).
	ReferencedSummaries(ctx context.Context, episodeID uuid.UUID) (map[uuid.UUID]bool, error)
}
