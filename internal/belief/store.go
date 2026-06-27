// Package belief declares the AssertionStore port and the bi-temporal belief types
// (design §12, contract §9). Belief has TWO time axes: valid time (when a belief was
// true in the world) and decision time (when Pensieve learned it). `assertions` is
// the mutable CURRENT VIEW; `assertion_revisions` is the append-only TEMPORAL SOURCE
// that snapshots content, so the log alone reconstructs belief value over time.
//
// Content is IMMUTABLE on an assertion row (§4.1): a revised belief is a NEW row,
// the old one's valid_until closed — never an in-place edit — so the as-of-valid-T
// read off `assertions` is unconditionally correct. The store lives in the Postgres
// MetadataStore and never SQL-joins the ledger.
package belief

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Status is an assertion's lifecycle state. Supersession is tracked via status +
// SupersededByClaimID, NEVER by deleting rows (§12).
type Status string

const (
	StatusActive      Status = "active"
	StatusSuperseded  Status = "superseded"
	StatusInvalidated Status = "invalidated"
)

// ChangeType labels a revision-log row.
type ChangeType string

const (
	ChangeCreated     ChangeType = "created"
	ChangeRevised     ChangeType = "revised"
	ChangeSuperseded  ChangeType = "superseded"
	ChangeInvalidated ChangeType = "invalidated"
)

// Assertion is one row of the mutable current view (`assertions`). ValidUntil uses
// the +∞ sentinel memory.MaxTime while the belief still holds.
type Assertion struct {
	ClaimID             uuid.UUID
	Source              memory.Anchor // the record the belief was extracted from
	ParticipantID       uuid.UUID
	Subject             string
	Predicate           string
	Object              string
	Confidence          float64
	ValidFrom           time.Time
	ValidUntil          time.Time // memory.MaxTime while still true
	Status              Status
	SupersededByClaimID *uuid.UUID
	CreatedAt           time.Time
}

// Revision is one append-only row of the temporal source (`assertion_revisions`),
// carrying the content snapshot AS OF this change.
type Revision struct {
	RevisionID     uuid.UUID
	ClaimID        uuid.UUID
	ParticipantID  uuid.UUID
	Subject        string
	Predicate      string
	Object         string
	ChangeType     ChangeType
	PriorStatus    Status
	NewStatus      Status
	ValidFrom      time.Time
	ValidUntil     time.Time
	DecisionTime   time.Time     // = the assertion timeline record's timestamp_start (§4.5)
	EvidenceAnchor memory.Anchor // the record that drove this change
	Confidence     float64
	CreatedAt      time.Time
}

var (
	claimNamespace = uuid.MustParse("a1b2c3d4-e5f6-4071-8123-456789abcdef")
	revNamespace   = uuid.MustParse("b2c3d4e5-f607-4182-9234-56789abcdef0")
)

// DeterministicClaimID derives a stable claim_id from the belief identity, so a
// re-drive of the same promotion is an ON CONFLICT no-op (§4.5, §13/F2).
func DeterministicClaimID(participantID uuid.UUID, subject, predicate, object string, source memory.Anchor) uuid.UUID {
	key := participantID.String() + "|" + NormalizeSubject(subject) + "|" + strings.ToLower(strings.TrimSpace(predicate)) +
		"|" + strings.ToLower(strings.TrimSpace(object)) + "|" + source.RecordID.String()
	return uuid.NewSHA1(claimNamespace, []byte(key))
}

// DeterministicRevisionID derives a stable revision_id from the revision identity.
func DeterministicRevisionID(claimID, supersedingClaimID uuid.UUID, change ChangeType) uuid.UUID {
	key := claimID.String() + "|" + supersedingClaimID.String() + "|" + string(change)
	return uuid.NewSHA1(revNamespace, []byte(key))
}

// NormalizeSubject is the MVP stand-in for entity resolution (§7.2, §13/F7): it
// lower-cases and trims so "Paris"/"paris " match. A real entity-resolution pass
// (against extracted_entities / the graph) is the dev follow-on.
func NormalizeSubject(s string) string { return strings.ToLower(strings.TrimSpace(s)) }

// FunctionalPredicates is the allow-list of single-valued predicates eligible for
// supersession (§7.2, §13/F7). A new value for a functional predicate REPLACES the
// old; everything else is additive (a user can "like" many things) and never
// supersedes. Keyed by the normalized predicate.
var FunctionalPredicates = map[string]bool{
	"lives_in":           true,
	"located_in":         true,
	"current_status":     true,
	"default_preference": true,
	"prefers":            true,
	"works_at":           true,
	"named":              true,
	"is":                 true,
}

// IsFunctional reports whether a predicate is supersession-eligible.
func IsFunctional(predicate string) bool {
	return FunctionalPredicates[strings.ToLower(strings.TrimSpace(predicate))]
}

// Store is the AssertionStore port. belief_status is owned by the store but flipped
// by CompleteBelief — called ONCE per record after ALL its claims are written — so a
// record with several claims cannot be marked done while a later claim is unwritten
// (a re-drive would then skip it). PromoteClaim/Supersede therefore do NOT touch
// belief_status; they only persist domain rows + outbox events, idempotently.
type Store interface {
	// PromoteClaim inserts a new active assertion + its 'created' revision + outbox
	// events — ONE tx, idempotent on the deterministic ClaimID/RevisionID. It does
	// NOT flip belief_status (the daemon calls CompleteBelief once, after all claims).
	//
	// INVARIANT: a.Source is the record being processed — the outbox event is anchored
	// there, and CompleteBelief(a.Source) must mark that same record's belief_status,
	// so graphd's per-anchor aggregate flip lines up. beliefd builds the Assertion with
	// Source = rec.Anchor(), satisfying this.
	PromoteClaim(ctx context.Context, a Assertion, rev Revision, events []enrichment.GraphSyncEvent) error

	// Supersede inserts the new active assertion, marks oldClaimID superseded
	// (superseded_by = new claim, valid_until = decisionTime, status superseded),
	// appends the 'superseded' revision, emits events — ONE tx, idempotent. It does
	// NOT flip belief_status. decisionTime is the assertion_revised record's TS (§4.5).
	Supersede(ctx context.Context, oldClaimID uuid.UUID, decisionTime time.Time, a Assertion, rev Revision, events []enrichment.GraphSyncEvent) error

	// CompleteBelief flips belief_status=done for a record once all its claims are
	// written (or it had none). Idempotent. This is the single point that owns the
	// belief freshness column.
	CompleteBelief(ctx context.Context, sourceAnchor memory.Anchor) error

	// ActiveBySubjectPredicate returns active assertions matching (participant,
	// normalized subject, predicate) — the supersession-detection lookup.
	ActiveBySubjectPredicate(ctx context.Context, participantID uuid.UUID, subject, predicate string) ([]Assertion, error)

	// Current returns active assertions for (participant, subject) — current-belief. (P4-14)
	Current(ctx context.Context, participantID uuid.UUID, subject string) ([]Assertion, error)

	// AsOfValidTime returns assertions whose [valid_from, valid_until) contains t —
	// historical as-of valid-time T, read off the immutable rows (§7.3). (P4-15)
	AsOfValidTime(ctx context.Context, participantID uuid.UUID, subject string, t time.Time) ([]Assertion, error)

	// AsKnownAt replays revisions with decision_time <= k — bi-temporal as-known-at
	// decision-time K, reconstructed from the content snapshots (§7.3). (P4-15)
	AsKnownAt(ctx context.Context, participantID uuid.UUID, subject string, k time.Time) ([]Revision, error)

	// HasActiveBySource reports whether any ACTIVE assertion was extracted from the given
	// source record. Such a record is evidence for a live belief and is never
	// tombstone-eligible (§5.4/§13 M4): belief_state_resolution Resolves its anchor.
	HasActiveBySource(ctx context.Context, source memory.Anchor) (bool, error)
}
