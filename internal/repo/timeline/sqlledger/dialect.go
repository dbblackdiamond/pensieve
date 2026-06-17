// Package sqlledger implements the timeline.Store contract over a Postgres-wire
// connection, shared by the TimescaleDB and QuestDB adapters. The engine-specific
// parts — DDL bootstrap, idempotent append, and batch resolve — are delegated to
// a Dialect; the ordered reads, tombstones, and resolve assembly are shared, so
// both engines run byte-for-byte the same contract suite.
package sqlledger

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Columns is the fixed ledger column list, in the order scanRecord expects.
const Columns = "timeline_record_id, timestamp_start, timestamp_end, " +
	"participant_id, conversation_id, turn_id, episode_id, record_type, role, " +
	"content, summary, metadata, idempotency_key, created_at"

// Dialect captures the engine-specific behavior the shared ledger cannot express
// portably: schema creation and the batch point-lookup. Idempotent append is NOT
// here — a hypertable forbids a unique index that omits the partition column, so
// neither engine can dedup with a plain UNIQUE constraint. Both therefore use the
// shared, partition-pruned read-before-write in Ledger.Append.
type Dialect interface {
	// Bootstrap creates the ledger table and its tombstone companion if absent.
	Bootstrap(ctx context.Context, pool *pgxpool.Pool, table string) error

	// ResolveLedger returns the records present for the given anchors (tombstoned
	// anchors are filtered out by the caller first), keyed by anchor.
	ResolveLedger(ctx context.Context, pool *pgxpool.Pool, table string, anchors []memory.Anchor) (map[memory.Anchor]*memory.TimelineRecord, error)
}

// AdvisoryLocker is implemented by dialects whose engine supports a
// transaction-scoped advisory lock. When present, Ledger.Append runs the
// idempotency read-then-insert inside a transaction guarded by this lock, closing
// the concurrent-duplicate race (P1-6a). Engines without it (QuestDB, which has no
// advisory locks) fall back to the unguarded windowed dedup — concurrent ingest on
// such a ledger must be serialized upstream until a MetadataStore-side unique key
// is added.
type AdvisoryLocker interface {
	// AdvisoryLockSQL returns a statement taking a tx-scoped advisory lock keyed on
	// $1 (the idempotency key). The lock auto-releases when the transaction ends.
	AdvisoryLockSQL() string
}
