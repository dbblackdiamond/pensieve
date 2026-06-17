// Package questdb is the QuestDB timeline.Store adapter — the scale-target ledger
// that proves the TimelineStore port is engine-portable. The table uses a
// designated timestamp with daily partitions and SYMBOL columns for the bounded
// dimensions; high-cardinality ids are plain STRING columns (never SYMBOL, per the
// cardinality rule). The table BYPASSes the WAL so a PG-wire INSERT is
// synchronously visible (read-your-writes). Idempotency is a partition-pruned,
// time-bounded read-before-write (QuestDB has no unique constraints); batch Resolve
// is N point queries (QuestDB has no row-tuple IN).
package questdb

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/repo/timeline/sqlledger"
)

// DefaultTable is the ledger table name.
const DefaultTable = "timeline_records"

// DefaultWindow is the idempotency dedup lookback (sync API + short retries).
const DefaultWindow = time.Hour

// New returns a QuestDB-backed ledger with the default 1h idempotency window.
func New(pool *pgxpool.Pool) *sqlledger.Ledger {
	return NewWithTable(pool, DefaultTable)
}

// NewWithTable returns a QuestDB-backed ledger over a specific table name (used by
// tests for isolation).
func NewWithTable(pool *pgxpool.Pool, table string) *sqlledger.Ledger {
	return sqlledger.New(pool, table, dialect{}, DefaultWindow)
}

type dialect struct{}

func (dialect) Bootstrap(ctx context.Context, pool *pgxpool.Pool, table string) error {
	stmts := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			timeline_record_id STRING,
			timestamp_start    TIMESTAMP,
			timestamp_end      TIMESTAMP,
			participant_id     SYMBOL,
			conversation_id    SYMBOL,
			turn_id            STRING,
			episode_id         STRING,
			record_type        SYMBOL,
			role               SYMBOL,
			content            STRING,
			summary            STRING,
			metadata           STRING,
			idempotency_key    STRING,
			created_at         TIMESTAMP
		) TIMESTAMP(timestamp_start) PARTITION BY DAY BYPASS WAL`, table),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s_tomb (
			record_id STRING,
			ts_micros LONG,
			tier      STRING
		)`, table),
	}
	for _, s := range stmts {
		if _, err := pool.Exec(ctx, s); err != nil {
			return fmt.Errorf("questdb bootstrap: %w (stmt: %s)", err, s)
		}
	}
	return nil
}

func (dialect) ResolveLedger(ctx context.Context, pool *pgxpool.Pool, table string, anchors []memory.Anchor) (map[memory.Anchor]*memory.TimelineRecord, error) {
	// No row-tuple IN on QuestDB: N point queries, each an equality on the
	// designated timestamp (partition-pruned) plus the id.
	q := fmt.Sprintf(`SELECT %s FROM %s WHERE timestamp_start = $1 AND timeline_record_id = $2`,
		sqlledger.Columns, table)
	out := make(map[memory.Anchor]*memory.TimelineRecord, len(anchors))
	for _, a := range anchors {
		rec, err := scanOne(ctx, pool, q, a.Time(), a.RecordID.String())
		if err != nil {
			return nil, err
		}
		if rec != nil {
			out[rec.Anchor()] = rec
		}
	}
	return out, nil
}

func scanOne(ctx context.Context, pool *pgxpool.Pool, q string, args ...any) (*memory.TimelineRecord, error) {
	rows, err := pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, rows.Err()
	}
	return sqlledger.ScanRecord(rows)
}
