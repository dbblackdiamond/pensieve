// Package timescaledb is the TimescaleDB timeline.Store adapter — the Phase-1
// default ledger. The table is a hypertable on timestamp_start; idempotency uses
// a partial UNIQUE index; batch Resolve uses a row-tuple IN, which Postgres plans
// as a per-row chunk-excluded lookup.
package timescaledb

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/sqlledger"
)

// DefaultTable is the ledger table name.
const DefaultTable = "timeline_records"

// New returns a TimescaleDB-backed ledger with a 1h idempotency window.
func New(pool *pgxpool.Pool) *sqlledger.Ledger {
	return NewWithTable(pool, DefaultTable)
}

// NewWithTable returns a TimescaleDB-backed ledger over a specific table name
// (used by tests for isolation).
func NewWithTable(pool *pgxpool.Pool, table string) *sqlledger.Ledger {
	return sqlledger.New(pool, table, dialect{}, time.Hour)
}

type dialect struct{}

// AdvisoryLockSQL implements sqlledger.AdvisoryLocker: a transaction-scoped
// advisory lock keyed on the idempotency key, so concurrent appends with the same
// key serialize (P1-6a). It uses the two-int form of pg_advisory_xact_lock fed
// from two halves of the md5, giving a full 64-bit key space — distinct keys
// effectively never false-collide and serialize unnecessarily. (hashtext's int4
// output is only 2^31 wide, which collides at scale.) No extension required.
func (dialect) AdvisoryLockSQL() string {
	return `SELECT pg_advisory_xact_lock(
		('x' || substr(md5($1), 1, 8))::bit(32)::int,
		('x' || substr(md5($1), 9, 8))::bit(32)::int)`
}

func (dialect) Bootstrap(ctx context.Context, pool *pgxpool.Pool, table string) error {
	stmts := []string{
		`CREATE EXTENSION IF NOT EXISTS timescaledb`,
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			timeline_record_id TEXT NOT NULL,
			timestamp_start    TIMESTAMPTZ NOT NULL,
			timestamp_end      TIMESTAMPTZ,
			participant_id     TEXT NOT NULL,
			conversation_id    TEXT NOT NULL,
			turn_id            TEXT,
			episode_id         TEXT,
			record_type        TEXT NOT NULL,
			role               TEXT,
			content            TEXT,
			summary            TEXT,
			-- metadata is an opaque blob, stored verbatim and never server-filtered.
			-- TEXT (not JSONB) preserves byte-for-byte round-trip; JSONB would
			-- normalize key order/whitespace, breaking the opacity guarantee.
			metadata           TEXT,
			idempotency_key    TEXT,
			created_at         TIMESTAMPTZ NOT NULL,
			PRIMARY KEY (timeline_record_id, timestamp_start)
		)`, table),
		fmt.Sprintf(`SELECT create_hypertable('%s', 'timestamp_start', if_not_exists => TRUE)`, table),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_participant_ts ON %s (participant_id, timestamp_start)`, table, table),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_conversation_ts ON %s (conversation_id, timestamp_start)`, table, table),
		// Idempotency uses the shared windowed read-before-write (a hypertable
		// rejects a unique index that omits the partition column); this index makes
		// that dedup read prune to recent chunks.
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_idem ON %s (idempotency_key, timestamp_start)`, table, table),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s_tomb (
			record_id TEXT NOT NULL,
			ts_micros BIGINT NOT NULL,
			tier      TEXT NOT NULL,
			PRIMARY KEY (record_id, ts_micros)
		)`, table),
	}
	for _, s := range stmts {
		if _, err := pool.Exec(ctx, s); err != nil {
			return fmt.Errorf("timescaledb bootstrap: %w (stmt: %s)", err, s)
		}
	}
	return nil
}

func (dialect) ResolveLedger(ctx context.Context, pool *pgxpool.Pool, table string, anchors []memory.Anchor) (map[memory.Anchor]*memory.TimelineRecord, error) {
	// Row-tuple IN: WHERE (timeline_record_id, timestamp_start) IN ((id,ts),...).
	// Postgres plans each tuple as a chunk-excluded point lookup.
	var b strings.Builder
	args := make([]any, 0, len(anchors)*2)
	for i, a := range anchors {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "($%d, $%d)", i*2+1, i*2+2)
		args = append(args, a.RecordID.String(), a.Time())
	}
	q := fmt.Sprintf(`SELECT %s FROM %s WHERE (timeline_record_id, timestamp_start) IN (%s)`,
		sqlledger.Columns, table, b.String())
	rows, err := pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[memory.Anchor]*memory.TimelineRecord)
	for rows.Next() {
		rec, err := sqlledger.ScanRecord(rows)
		if err != nil {
			return nil, err
		}
		out[rec.Anchor()] = rec
	}
	return out, rows.Err()
}
