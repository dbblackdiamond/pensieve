// Package memory holds Pensieve's dependency-free domain types: the universal
// Anchor pointer, timeline records, and resolve results. It imports no backend
// and no framework, so ports declared in terms of these types never drag a
// concrete store into the core. See docs/specs/2026-06-16-anchor-freshness-contract.md.
package memory

import (
	"time"

	"github.com/google/uuid"
)

// Anchor is the universal pointer into the timeline — the only way any projection
// (semantic, graph, causal, assertion) references a timeline record.
//
// It is the COMPOSITE of the record id and its timestamp, because every candidate
// ledger engine partitions by time and none guarantee a global unique index on an
// arbitrary id: a record is resolvable cheaply only when its time is known. The
// timestamp is stored as int64 microseconds-since-epoch (UTC) — not time.Time —
// so an Anchor is a comparable value (a valid map key) and round-trips
// byte-identically across the ledger, vector store, and the wire.
type Anchor struct {
	RecordID uuid.UUID
	TSMicros int64
}

// NewAnchor builds an Anchor from an id and timestamp, normalizing the time to
// UTC microseconds. This is the only sanctioned way to mint an Anchor's TSMicros.
func NewAnchor(id uuid.UUID, ts time.Time) Anchor {
	return Anchor{RecordID: id, TSMicros: ts.UTC().UnixMicro()}
}

// Time returns the anchor timestamp as a UTC time.Time.
func (a Anchor) Time() time.Time {
	return time.UnixMicro(a.TSMicros).UTC()
}

// IsZero reports whether the anchor is the zero value.
func (a Anchor) IsZero() bool {
	return a.RecordID == uuid.Nil && a.TSMicros == 0
}
