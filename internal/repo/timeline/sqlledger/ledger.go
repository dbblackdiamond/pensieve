package sqlledger

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Sentinels for unbounded time-range queries; a query shape with explicit bounds
// keeps engine planners on the partition-pruning path.
var (
	minTime = time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	maxTime = time.Date(2999, 1, 1, 0, 0, 0, 0, time.UTC)
)

// Ledger implements timeline.Store and timeline.Tombstoner over a pgx pool, using
// a Dialect for the engine-specific operations.
type Ledger struct {
	pool    *pgxpool.Pool
	table   string
	dialect Dialect
	window  time.Duration
}

// New builds a Ledger. window is the idempotency dedup lookback (e.g. 1h).
func New(pool *pgxpool.Pool, table string, dialect Dialect, window time.Duration) *Ledger {
	return &Ledger{pool: pool, table: table, dialect: dialect, window: window}
}

// Table returns the ledger table name.
func (l *Ledger) Table() string { return l.table }

// CloneHandle returns a fresh Ledger handle over the same pool, table, and
// dialect — a new connection-level view of the same data, used to simulate a
// process restart in tests (dedup must survive the new handle).
func (l *Ledger) CloneHandle() *Ledger {
	return &Ledger{pool: l.pool, table: l.table, dialect: l.dialect, window: l.window}
}

// tombTable is the companion table holding retention tombstones.
func (l *Ledger) tombTable() string { return l.table + "_tomb" }

// Bootstrap creates the schema if absent.
func (l *Ledger) Bootstrap(ctx context.Context) error {
	return l.dialect.Bootstrap(ctx, l.pool, l.table)
}

// Append implements timeline.Store. It is synchronous read-your-writes and
// idempotent on IdempotencyKey within the dedup window.
//
// Dedup is a partition-pruned read-before-write (`idempotency_key = $1 AND
// timestamp_start >= now-window`) rather than a unique constraint: a hypertable
// rejects a unique index that omits the partition column, and QuestDB has no
// unique constraints at all, so the windowed read is the only portable mechanism.
// (Hardening the read-then-insert against concurrent duplicate keys — an advisory
// lock or a MetadataStore unique index — is a follow-up; single-writer ingest does
// not hit it.)
func (l *Ledger) Append(ctx context.Context, rec *memory.TimelineRecord) (memory.Anchor, error) {
	if rec == nil {
		return memory.Anchor{}, fmt.Errorf("sqlledger: nil record")
	}
	if err := validate(rec); err != nil {
		return memory.Anchor{}, err
	}
	norm := *rec
	norm.TimestampStart = norm.TimestampStart.UTC().Truncate(time.Microsecond)
	if norm.CreatedAt.IsZero() {
		norm.CreatedAt = norm.TimestampStart
	}

	if norm.IdempotencyKey != "" {
		// When the engine supports advisory locks, run dedup+insert atomically under
		// a per-key lock (P1-6a); otherwise fall back to the unguarded windowed read.
		if locker, ok := l.dialect.(AdvisoryLocker); ok {
			return l.appendLocked(ctx, &norm, locker.AdvisoryLockSQL())
		}
		if existing, ok, err := l.dedup(ctx, &norm); err != nil {
			return memory.Anchor{}, err
		} else if ok {
			return existing, nil
		}
	}

	if err := l.insert(ctx, l.pool, &norm); err != nil {
		return memory.Anchor{}, err
	}
	return norm.Anchor(), nil
}

// appendLocked performs the idempotent append inside a transaction guarded by a
// per-key advisory lock, so concurrent appends with the same key serialize and
// produce exactly one row.
func (l *Ledger) appendLocked(ctx context.Context, rec *memory.TimelineRecord, lockSQL string) (memory.Anchor, error) {
	tx, err := l.pool.Begin(ctx)
	if err != nil {
		return memory.Anchor{}, fmt.Errorf("sqlledger append begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after a successful Commit

	if _, err := tx.Exec(ctx, lockSQL, rec.IdempotencyKey); err != nil {
		return memory.Anchor{}, fmt.Errorf("sqlledger advisory lock: %w", err)
	}

	var idStr string
	var ts time.Time
	err = tx.QueryRow(ctx, fmt.Sprintf(
		`SELECT timeline_record_id, timestamp_start FROM %s
		 WHERE idempotency_key = $1 AND timestamp_start >= $2 LIMIT 1`, l.table),
		rec.IdempotencyKey, time.Now().UTC().Add(-l.window)).Scan(&idStr, &ts)
	switch {
	case err == nil:
		a, aerr := AnchorFromText(idStr, ts)
		if aerr != nil {
			return memory.Anchor{}, aerr
		}
		if err := tx.Commit(ctx); err != nil {
			return memory.Anchor{}, fmt.Errorf("sqlledger append commit: %w", err)
		}
		return a, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return memory.Anchor{}, fmt.Errorf("sqlledger dedup: %w", err)
	}

	if err := l.insert(ctx, tx, rec); err != nil {
		return memory.Anchor{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return memory.Anchor{}, fmt.Errorf("sqlledger append commit: %w", err)
	}
	return rec.Anchor(), nil
}

// execer is satisfied by both *pgxpool.Pool and pgx.Tx.
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (l *Ledger) insert(ctx context.Context, db execer, rec *memory.TimelineRecord) error {
	insert := fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s)`, l.table, Columns, InsertPlaceholders)
	if _, err := db.Exec(ctx, insert, InsertArgs(rec)...); err != nil {
		return fmt.Errorf("sqlledger append: %w", err)
	}
	return nil
}

// dedup returns the existing anchor for rec's idempotency key if one was written
// within the dedup window of rec.TimestampStart.
func (l *Ledger) dedup(ctx context.Context, rec *memory.TimelineRecord) (memory.Anchor, bool, error) {
	var idStr string
	var ts time.Time
	// The window is anchored to wall-clock now (the contract's `now() - W`), not to
	// the record's own timestamp, so a client clock skew cannot shift the dedup
	// window off the original write.
	err := l.pool.QueryRow(ctx, fmt.Sprintf(
		`SELECT timeline_record_id, timestamp_start FROM %s
		 WHERE idempotency_key = $1 AND timestamp_start >= $2 LIMIT 1`, l.table),
		rec.IdempotencyKey, time.Now().UTC().Add(-l.window)).Scan(&idStr, &ts)
	if errors.Is(err, pgx.ErrNoRows) {
		return memory.Anchor{}, false, nil
	}
	if err != nil {
		return memory.Anchor{}, false, fmt.Errorf("sqlledger dedup: %w", err)
	}
	a, err := AnchorFromText(idStr, ts)
	return a, true, err
}

// Resolve implements timeline.Store: tombstones take precedence, then the ledger,
// else Missing. The result is index-aligned to anchors.
func (l *Ledger) Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error) {
	tombs, err := l.tombstones(ctx, anchors)
	if err != nil {
		return nil, err
	}
	need := make([]memory.Anchor, 0, len(anchors))
	for _, a := range anchors {
		if _, ok := tombs[a]; !ok {
			need = append(need, a)
		}
	}
	found := map[memory.Anchor]*memory.TimelineRecord{}
	if len(need) > 0 {
		found, err = l.dialect.ResolveLedger(ctx, l.pool, l.table, need)
		if err != nil {
			return nil, err
		}
	}
	out := make([]memory.ResolveResult, len(anchors))
	for i, a := range anchors {
		if tier, ok := tombs[a]; ok {
			out[i] = memory.ResolveResult{Anchor: a, Kind: memory.ResolveTombstoned, Tier: tier}
		} else if rec := found[a]; rec != nil {
			out[i] = memory.ResolveResult{Anchor: a, Kind: memory.ResolveFound, Record: rec}
		} else {
			out[i] = memory.ResolveResult{Anchor: a, Kind: memory.ResolveMissing}
		}
	}
	return out, nil
}

// Replay implements timeline.Store.
func (l *Ledger) Replay(ctx context.Context, participantID, conversationID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error) {
	q := fmt.Sprintf(`SELECT %s FROM %s
		WHERE participant_id = $1 AND conversation_id = $2
		  AND timestamp_start >= $3 AND timestamp_start < $4
		ORDER BY timestamp_start, timeline_record_id`, Columns, l.table)
	return l.query(ctx, q, participantID.String(), conversationID.String(), bound(from, minTime), bound(to, maxTime))
}

// ReplayRange implements timeline.Store.
func (l *Ledger) ReplayRange(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error) {
	q := fmt.Sprintf(`SELECT %s FROM %s
		WHERE participant_id = $1
		  AND timestamp_start >= $2 AND timestamp_start < $3
		ORDER BY timestamp_start, timeline_record_id`, Columns, l.table)
	return l.query(ctx, q, participantID.String(), bound(from, minTime), bound(to, maxTime))
}

// Window implements timeline.Store.
func (l *Ledger) Window(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error) {
	return l.ReplayRange(ctx, participantID, from, to)
}

// Latest implements timeline.Store.
func (l *Ledger) Latest(ctx context.Context, participantID uuid.UUID, n int) ([]*memory.TimelineRecord, error) {
	if n <= 0 {
		return nil, nil
	}
	// LIMIT is inlined as an integer literal: QuestDB rejects a bind variable in
	// LIMIT. n is an int, so there is no injection surface.
	q := fmt.Sprintf(`SELECT %s FROM %s
		WHERE participant_id = $1
		ORDER BY timestamp_start DESC, timeline_record_id DESC
		LIMIT %d`, Columns, l.table, n)
	return l.query(ctx, q, participantID.String())
}

// RangeAround implements timeline.Store. A tombstoned or missing pivot yields an
// empty result (the pivot is resolved through Resolve, so retention is honored).
func (l *Ledger) RangeAround(ctx context.Context, anchor memory.Anchor, before, after int) ([]*memory.TimelineRecord, error) {
	res, err := l.Resolve(ctx, []memory.Anchor{anchor})
	if err != nil {
		return nil, err
	}
	if res[0].Kind != memory.ResolveFound {
		return nil, nil
	}
	anchored := res[0].Record
	ts := anchored.TimestampStart
	id := anchored.RecordID.String()

	// Each bind variable is used at most once (QuestDB rejects a repeated bind), so
	// ts/id are passed twice as distinct placeholders; LIMIT is an inlined int.
	beforeQ := fmt.Sprintf(`SELECT %s FROM %s
		WHERE participant_id = $1 AND conversation_id = $2
		  AND (timestamp_start < $3 OR (timestamp_start = $4 AND timeline_record_id < $5))
		ORDER BY timestamp_start DESC, timeline_record_id DESC
		LIMIT %d`, Columns, l.table, before)
	pre, err := l.query(ctx, beforeQ, anchored.ParticipantID.String(), anchored.ConversationID.String(), ts, ts, id)
	if err != nil {
		return nil, err
	}
	// pre is newest-first; reverse to ascending.
	for i, j := 0, len(pre)-1; i < j; i, j = i+1, j-1 {
		pre[i], pre[j] = pre[j], pre[i]
	}

	afterQ := fmt.Sprintf(`SELECT %s FROM %s
		WHERE participant_id = $1 AND conversation_id = $2
		  AND (timestamp_start > $3 OR (timestamp_start = $4 AND timeline_record_id > $5))
		ORDER BY timestamp_start, timeline_record_id
		LIMIT %d`, Columns, l.table, after)
	post, err := l.query(ctx, afterQ, anchored.ParticipantID.String(), anchored.ConversationID.String(), ts, ts, id)
	if err != nil {
		return nil, err
	}

	out := make([]*memory.TimelineRecord, 0, len(pre)+1+len(post))
	out = append(out, pre...)
	out = append(out, anchored)
	out = append(out, post...)
	return out, nil
}

// Tombstone implements timeline.Tombstoner: it records a tombstone marker so a
// later Resolve reports Tombstoned. The marker survives independent of whether the
// ledger row is later physically tiered out. tier must be non-empty (it names the
// retention action, e.g. "compressed"/"archived"/"dropped").
func (l *Ledger) Tombstone(ctx context.Context, anchor memory.Anchor, tier string) error {
	if tier == "" {
		return fmt.Errorf("sqlledger: tombstone tier required")
	}
	_, err := l.pool.Exec(ctx,
		fmt.Sprintf(`INSERT INTO %s (record_id, ts_micros, tier) VALUES ($1, $2, $3)`, l.tombTable()),
		anchor.RecordID.String(), anchor.TSMicros, tier)
	return err
}

// tombstones returns the tier for each anchor that has a tombstone marker, in a
// single round-trip: a single-column `record_id IN (...)` (portable to both
// engines — no row-tuple IN) followed by a client-side match on (record_id,
// ts_micros). This keeps the orphan auditor's batch from issuing N queries.
func (l *Ledger) tombstones(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]string, error) {
	out := make(map[memory.Anchor]string)
	if len(anchors) == 0 {
		return out, nil
	}
	// wanted maps record_id -> ts_micros -> anchor, to rebuild the exact anchor.
	// The id list is inlined as quoted literals rather than bind variables:
	// QuestDB does not accept bind variables inside an IN list. This is injection-
	// safe by construction — record ids are uuid.UUID values, so .String() is
	// always canonical hex with no quote characters.
	wanted := make(map[string]map[int64]memory.Anchor, len(anchors))
	literals := make([]string, len(anchors))
	for i, a := range anchors {
		id := a.RecordID.String()
		literals[i] = "'" + id + "'"
		if wanted[id] == nil {
			wanted[id] = make(map[int64]memory.Anchor)
		}
		wanted[id][a.TSMicros] = a
	}
	q := fmt.Sprintf(`SELECT record_id, ts_micros, tier FROM %s WHERE record_id IN (%s)`,
		l.tombTable(), strings.Join(literals, ", "))
	rows, err := l.pool.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, tier string
		var tsMicros int64
		if err := rows.Scan(&id, &tsMicros, &tier); err != nil {
			return nil, err
		}
		if a, ok := wanted[id][tsMicros]; ok {
			out[a] = tier
		}
	}
	return out, rows.Err()
}

func (l *Ledger) query(ctx context.Context, sql string, args ...any) ([]*memory.TimelineRecord, error) {
	rows, err := l.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*memory.TimelineRecord
	for rows.Next() {
		rec, err := ScanRecord(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func bound(t, sentinel time.Time) time.Time {
	if t.IsZero() {
		return sentinel
	}
	return t.UTC()
}

func validate(r *memory.TimelineRecord) error {
	switch {
	case r.RecordID == uuid.Nil:
		return fmt.Errorf("sqlledger: record_id required")
	case r.ParticipantID == uuid.Nil:
		return fmt.Errorf("sqlledger: participant_id required")
	case r.TimestampStart.IsZero():
		return fmt.Errorf("sqlledger: timestamp_start required")
	case r.RecordType == "":
		return fmt.Errorf("sqlledger: record_type required")
	default:
		return nil
	}
}
