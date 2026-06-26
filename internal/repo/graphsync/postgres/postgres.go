// Package postgres is the Postgres graphsync.Reader adapter: graphd's dev-mode view
// of the graph_sync_events outbox table (migration 003). It is the engine-backed
// counterpart of graphsync.MemOutbox — the producers (enrichd in one tx, the Phase-4
// causal/belief Postgres adapters in theirs) INSERT pending rows; this reader drains
// them for graphd.
//
// It is read+ack only: it never writes domain rows (those belong to the producers'
// transactions) and never resolves the ledger. Pending returns oldest-first;
// MarkConsumed flips one row to 'consumed'; PendingForAnchor backs graphd's aggregate
// graph_sync_status flip (done only when a record has no pending event left, §13/F6).
package postgres

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/graphsync"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Reader implements graphsync.Reader over a pgx pool.
type Reader struct {
	pool *pgxpool.Pool
}

// New returns a Postgres-backed outbox reader.
func New(pool *pgxpool.Pool) *Reader { return &Reader{pool: pool} }

// Pending implements graphsync.Reader: up to limit unconsumed events, oldest first.
func (r *Reader) Pending(ctx context.Context, limit int) ([]graphsync.Event, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := r.pool.Query(ctx, `
		SELECT event_id::text, timeline_record_id, ts_micros, participant_id::text, event_type, payload
		FROM graph_sync_events
		WHERE status = 'pending'
		ORDER BY created_at, event_id
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("graphsync postgres pending: %w", err)
	}
	defer rows.Close()
	var out []graphsync.Event
	for rows.Next() {
		var (
			idStr, ridStr, pidStr, eventType string
			ts                               int64
			payload                          []byte
		)
		if err := rows.Scan(&idStr, &ridStr, &ts, &pidStr, &eventType, &payload); err != nil {
			return nil, err
		}
		id, err := uuid.Parse(idStr)
		if err != nil {
			return nil, fmt.Errorf("event_id %q: %w", idStr, err)
		}
		rid, err := uuid.Parse(ridStr)
		if err != nil {
			return nil, fmt.Errorf("timeline_record_id %q: %w", ridStr, err)
		}
		pid, err := uuid.Parse(pidStr)
		if err != nil {
			return nil, fmt.Errorf("participant_id %q: %w", pidStr, err)
		}
		out = append(out, graphsync.Event{
			EventID:       id,
			Anchor:        memory.Anchor{RecordID: rid, TSMicros: ts},
			ParticipantID: pid,
			Type:          enrichment.GraphSyncEventType(eventType),
			Payload:       payload,
		})
	}
	return out, rows.Err()
}

// MarkConsumed implements graphsync.Reader.
func (r *Reader) MarkConsumed(ctx context.Context, eventID uuid.UUID) error {
	if _, err := r.pool.Exec(ctx,
		`UPDATE graph_sync_events SET status = 'consumed' WHERE event_id = $1::uuid`,
		eventID.String()); err != nil {
		return fmt.Errorf("graphsync postgres mark consumed: %w", err)
	}
	return nil
}

// PendingForAnchor implements graphsync.Reader: the anchor's still-pending event count.
func (r *Reader) PendingForAnchor(ctx context.Context, anchor memory.Anchor) (int, error) {
	var n int
	err := r.pool.QueryRow(ctx, `
		SELECT count(*) FROM graph_sync_events
		WHERE status = 'pending' AND timeline_record_id = $1 AND ts_micros = $2`,
		anchor.RecordID.String(), anchor.TSMicros).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("graphsync postgres pending-for-anchor: %w", err)
	}
	return n, nil
}
