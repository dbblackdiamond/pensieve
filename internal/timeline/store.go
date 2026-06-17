// Package timeline declares the backend-agnostic ledger port (the core's outbound
// dependency on the timeseries substrate) and the integrity auditor. Adapters in
// internal/repo/timeline/* implement Store against TimescaleDB, QuestDB, sqlite,
// and an in-memory fake. No engine-specific concept appears in this package.
//
// See docs/specs/2026-06-16-anchor-freshness-contract.md §2.
package timeline

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Store is the timeline ledger port. Time ranges are half-open [from, to); a zero
// `from` means "from the beginning" and a zero `to` means "to the end". All
// ordered reads use the total order (timestamp_start, record_id) so same-instant
// ties are deterministic across engines.
type Store interface {
	// Append writes a record and returns its Anchor. It is SYNCHRONOUS
	// read-your-writes: the row is visible to a subsequent Resolve/Replay before
	// Append returns. It is idempotent on IdempotencyKey within the adapter's
	// dedup window: a duplicate returns the existing Anchor without writing again.
	Append(ctx context.Context, record *memory.TimelineRecord) (memory.Anchor, error)

	// Resolve is a point lookup within each anchor's time partition. The result is
	// index-aligned to anchors; each slot is Found, Tombstoned, or Missing.
	Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error)

	// Replay returns the ordered records of a conversation, scoped to participant.
	Replay(ctx context.Context, participantID, conversationID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)

	// ReplayRange returns the ordered records for a participant within [from, to).
	// Episode replay is built on this (membership comes from the MetadataStore).
	ReplayRange(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)

	// Window is ReplayRange without a conversation filter.
	Window(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)

	// Latest returns the most recent n records for a participant, newest first.
	Latest(ctx context.Context, participantID uuid.UUID, n int) ([]*memory.TimelineRecord, error)

	// RangeAround returns up to `before` records before and `after` records after
	// the anchored record (same conversation), in ascending order, including the
	// anchored record once. An unknown anchor yields an empty slice.
	RangeAround(ctx context.Context, anchor memory.Anchor, before, after int) ([]*memory.TimelineRecord, error)
}

// Tombstoner is implemented by adapters that support retention tombstones. A
// retention/compression action marks anchors so a later Resolve returns
// Tombstoned (rather than Missing) below the retention horizon.
type Tombstoner interface {
	Tombstone(ctx context.Context, anchor memory.Anchor, tier string) error
}
