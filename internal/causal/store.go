// Package causal declares the CausalStore port and the causal-link domain type.
// Causal linking is first-class (design §11): it relates a LATER record to an
// EARLIER one, so it is the one projection whose write is not forward per-item.
// Links are timeline-anchored at both ends (composite Anchors, contract §1) and
// referential integrity to the ledger is application-enforced, never an FK.
//
// The store lives in the Postgres MetadataStore and never SQL-joins the swappable
// ledger. See docs/specs/2026-06-23-phase-4-causality-graph-belief.md §4.3, §6.
package causal

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// LinkType enumerates the causal relations between two timeline records (design
// §11.2). The conservative MVP detector (§21.3) emits only back_reference and
// continuation; the rest are reserved for the cold path and belief supersession.
type LinkType string

const (
	LinkBackReference LinkType = "back_reference" // a later turn explicitly refers to an earlier one
	LinkContinuation  LinkType = "continuation"   // a later turn resumes a prior thread
	LinkConsequence   LinkType = "consequence"    // a decision/conclusion follows from earlier discussion
	LinkRevision      LinkType = "revision"       // a later assertion modifies an earlier one
	LinkSupersession  LinkType = "supersession"   // a later belief replaces an earlier one
	LinkSupport       LinkType = "support"        // a prior event is evidence for a later claim
)

// Link is one causal edge between two timeline records. Direction (design §11.3):
// Source = the LATER record creating the link; Target = the EARLIER record
// referenced/continued/revised/depended-on. The invariant Source.TSMicros >=
// Target.TSMicros is enforced on write.
type Link struct {
	// CausalLinkID is DETERMINISTIC — DeterministicID(source, target, type,
	// detectorVersion) — so a re-drive (sweep, backfill, fast+cold both detecting
	// the same link) collapses to one row via ON CONFLICT, not a duplicate.
	CausalLinkID  uuid.UUID
	Source        memory.Anchor
	Target        memory.Anchor
	ParticipantID uuid.UUID
	LinkType      LinkType
	Confidence    float64
	Evidence      string
	CreatedAt     time.Time
}

// linkNamespace scopes DeterministicID so causal-link UUIDs never collide with
// another subsystem's deterministic ids.
var linkNamespace = uuid.MustParse("6f3c2b1a-9d4e-5f60-8a71-2c3d4e5f6071")

// DeterministicID derives a stable causal_link_id from the link's identity, so the
// same logical link always hashes to the same UUID and re-drives are ON CONFLICT
// no-ops. detectorVersion is included so a detector change forks a new link id
// (mirroring the extractor model_version convention).
func DeterministicID(source, target memory.Anchor, lt LinkType, detectorVersion string) uuid.UUID {
	key := source.RecordID.String() + "|" + sourceTS(source) + "|" +
		target.RecordID.String() + "|" + sourceTS(target) + "|" +
		string(lt) + "|" + detectorVersion
	return uuid.NewSHA1(linkNamespace, []byte(key))
}

func sourceTS(a memory.Anchor) string {
	return time.UnixMicro(a.TSMicros).UTC().Format(time.RFC3339Nano)
}

// Detection is one link a Detector proposes for a later record: the earlier Target
// record, the link kind, a confidence, and the matched evidence. The daemon turns
// each Detection into a Link (Source = the later record being processed).
type Detection struct {
	Target     *memory.TimelineRecord
	LinkType   LinkType
	Confidence float64
	Evidence   string
}

// ChainOptions bounds a causal_chain_replay walk. MaxDepth is MANDATORY (a
// recursive/unbounded walk is not expressible without it); MinConfidence prunes
// low-confidence edges; Limit caps total links returned. Cycle detection (a
// visited-anchor set) is always on — retrospective episode correction +
// cross-episode continuations can form cycles.
type ChainOptions struct {
	MaxDepth      int
	MinConfidence float64
	Limit         int
}

// Store is the CausalStore port. The writer owns processing_state.causal_link_status
// and flips it alongside the causal_links rows + outbox events (§4.4 single-writer
// rule); causald never makes a separate SetStageStatus call for the causal stage.
type Store interface {
	// WriteLinks persists detected links for one source record in ONE transaction:
	// each link is inserted ON CONFLICT (deterministic CausalLinkID) DO NOTHING
	// (idempotent — §13/F12), the outbox events are appended, and
	// processing_state.causal_link_status is set to done. anchor is the source
	// record (for the status write). An empty links slice still marks the record
	// done (processed, zero links).
	WriteLinks(ctx context.Context, anchor memory.Anchor, links []Link, events []enrichment.GraphSyncEvent) error

	// Has reports whether a link with the given deterministic id already exists. The
	// cold-path revisit uses it to skip links it has already written, so a re-sweep
	// neither re-appends the causal_link_created ledger record nor re-emits its outbox
	// event (it would otherwise churn the graph and grow the outbox unboundedly).
	Has(ctx context.Context, causalLinkID uuid.UUID) (bool, error)

	// Chain walks causal_links backward (Target <- Source) from seed, bounded by
	// opts, returning the traversed links in walk order. Cycles terminate via a
	// visited set; the walk never exceeds MaxDepth or Limit.
	Chain(ctx context.Context, seed memory.Anchor, opts ChainOptions) ([]Link, error)

	// IsTarget reports whether the anchor is the TARGET of any causal link — i.e. an
	// earlier record some later record depends on. A causal target is load-bearing for
	// causal_chain_replay and is never tombstone-eligible (§5.4/§13 M4).
	IsTarget(ctx context.Context, anchor memory.Anchor) (bool, error)
}
