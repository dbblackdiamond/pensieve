package memory

import (
	"time"

	"github.com/google/uuid"
)

// RecordType enumerates the kinds of temporally-anchored memory objects stored in
// the timeline ledger. raw_turn is the v1 ingest type; the rest are written by
// enrichment/consolidation in later phases.
type RecordType string

const (
	RecordTypeRawTurn          RecordType = "raw_turn"
	RecordTypeEpisodeStart     RecordType = "episode_start"
	RecordTypeEpisodeEnd       RecordType = "episode_end"
	RecordTypeEpisodeSummary   RecordType = "episode_summary"
	RecordTypeAssertionCreated RecordType = "assertion_created"
	RecordTypeAssertionRevised RecordType = "assertion_revised"
	RecordTypeCausalLink       RecordType = "causal_link_created"
	// RecordTypeConsolidatedMemory marks an episode_summary's companion
	// consolidated_memory_created ledger record (design §5.1). Phase 5.
	RecordTypeConsolidatedMemory RecordType = "consolidated_memory_created"
	// RecordTypeEpisodeReassigned is the append-only audit record a retrospective
	// boundary move appends for a synthetic record whose episode membership changed
	// (spec §5.5). The ledger is never mutated; read-time derivation consults these.
	RecordTypeEpisodeReassigned RecordType = "episode_reassigned"
)

// TimelineRecord is one append-only entry in the timeline ledger (design §7.3).
//
// Field modeling follows the portability contract: ParticipantID, ConversationID
// and RecordType are bounded dimensions (indexed / QuestDB SYMBOL); RecordID and
// TurnID are high-cardinality identifiers (plain columns, never indexed alone);
// Metadata is an opaque blob never filtered server-side. EpisodeID is nil for
// raw_turn (membership is derived) and write-once for synthetic enrichment records.
type TimelineRecord struct {
	RecordID       uuid.UUID
	TimestampStart time.Time  // the partition + ordering axis; UTC, microsecond precision
	TimestampEnd   *time.Time // optional span end

	ParticipantID  uuid.UUID
	ConversationID uuid.UUID
	TurnID         uuid.UUID
	EpisodeID      *uuid.UUID // nil for raw_turn (derived); write-once for synthetic records

	RecordType RecordType
	Role       string

	Content  string
	Summary  string
	Metadata []byte // opaque JSON; stored and returned, never server-filtered

	// IdempotencyKey deduplicates retried ingests; a repeated key within the
	// adapter's dedup window must not produce a second row.
	IdempotencyKey string

	CreatedAt time.Time
}

// Anchor returns the record's pointer.
func (r *TimelineRecord) Anchor() Anchor {
	return NewAnchor(r.RecordID, r.TimestampStart)
}
