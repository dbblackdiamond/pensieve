// Package postgres is the Postgres causal.Store adapter (part of the MetadataStore).
// Its schema is provisioned by the shared golang-migrate set (003 created
// causal_links empty; 004 added causal_link_status), not bootstrapped here. It never
// SQL-joins the swappable ledger.
//
// It is the adapter that PROVES the §4.4 single-writer / single-tx guarantee for
// causal linking: WriteLinks inserts the causal_links rows, the graph_sync_events
// outbox rows, AND flips processing_state.causal_link_status inside ONE pgx
// transaction, so a crash can never strand the freshness column disagreeing with the
// persisted links. Idempotency is by the deterministic causal_link_id (ON CONFLICT DO
// NOTHING), so a re-drive (sweep, backfill, fast+cold both detecting the same link)
// collapses to one row.
//
// Per §5.2a every Phase-4 outbox event must have a backing enrichment_jobs row to
// satisfy the 003 `source_job_id NOT NULL` FK, so WriteLinks upserts a bookkeeping
// 'causal' job (status=done) in the same tx and threads its id into the events.
package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/repo/pgoutbox"
)

// causalModelVersion scopes the bookkeeping 'causal' job that backs the outbox
// events' source_job_id FK. It is per-producer (not per-detector): the job exists
// only to satisfy the FK and group a record's causal outbox events.
const causalModelVersion = "causald-v1"

// Store implements causal.Store over a pgx pool.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Postgres-backed CausalStore.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// WriteLinks implements causal.Store in one transaction: insert each link ON CONFLICT
// DO NOTHING (deterministic id), append the outbox events (backed by a bookkeeping
// job row), and flip causal_link_status=done. An empty links slice still marks the
// record done (processed, zero links).
func (s *Store) WriteLinks(ctx context.Context, anchor memory.Anchor, links []causal.Link, events []enrichment.GraphSyncEvent) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		for _, l := range links {
			if _, err := tx.Exec(ctx, `
				INSERT INTO causal_links
					(causal_link_id, source_record_id, source_ts_micros, target_record_id, target_ts_micros,
					 participant_id, link_type, confidence, evidence)
				VALUES ($1::uuid, $2, $3, $4, $5, $6::uuid, $7, $8, $9)
				ON CONFLICT (causal_link_id) DO NOTHING`,
				l.CausalLinkID.String(), l.Source.RecordID.String(), l.Source.TSMicros,
				l.Target.RecordID.String(), l.Target.TSMicros, l.ParticipantID.String(),
				string(l.LinkType), l.Confidence, nullIfEmpty(l.Evidence)); err != nil {
				return fmt.Errorf("insert causal_link: %w", err)
			}
		}
		if len(events) > 0 {
			pid := participantOf(links)
			jobID, err := pgoutbox.EnsureJob(ctx, tx, anchor, pid, enrichment.JobCausal, causalModelVersion)
			if err != nil {
				return err
			}
			if err := pgoutbox.InsertEvents(ctx, tx, jobID, anchor, pid, events); err != nil {
				return err
			}
		}
		// Single-writer: causal_link_status flips in the SAME tx as the links.
		return pgoutbox.SetStageStatus(ctx, tx, anchor, "causal_link_status", "done")
	})
}

// Has implements causal.Store: whether a link with this deterministic id exists.
func (s *Store) Has(ctx context.Context, causalLinkID uuid.UUID) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM causal_links WHERE causal_link_id = $1::uuid)`,
		causalLinkID.String()).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("causal postgres has: %w", err)
	}
	return exists, nil
}

// IsTarget implements causal.Store: whether any link targets this anchor.
func (s *Store) IsTarget(ctx context.Context, anchor memory.Anchor) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM causal_links WHERE target_record_id = $1)`,
		anchor.RecordID.String()).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("causal postgres is-target: %w", err)
	}
	return exists, nil
}

// Chain implements causal.Store: a bounded, cycle-safe backward walk (Target <-
// Source). It mirrors the mem adapter's BFS — one query per frontier anchor, earliest
// target first — so the shared contract suite holds identically. MaxDepth and Limit
// bound the walk; a visited set terminates cycles.
func (s *Store) Chain(ctx context.Context, seed memory.Anchor, opts causal.ChainOptions) ([]causal.Link, error) {
	if opts.MaxDepth <= 0 {
		return nil, nil
	}
	visited := map[memory.Anchor]bool{seed: true}
	var out []causal.Link
	type frame struct {
		anchor memory.Anchor
		depth  int
	}
	queue := []frame{{anchor: seed, depth: 0}}
	for len(queue) > 0 {
		f := queue[0]
		queue = queue[1:]
		if f.depth >= opts.MaxDepth {
			continue
		}
		next, err := s.linksFrom(ctx, f.anchor)
		if err != nil {
			return nil, err
		}
		for _, l := range next {
			if l.Confidence < opts.MinConfidence {
				continue
			}
			out = append(out, l)
			if opts.Limit > 0 && len(out) >= opts.Limit {
				return out[:opts.Limit], nil
			}
			if !visited[l.Target] { // cycle guard
				visited[l.Target] = true
				queue = append(queue, frame{anchor: l.Target, depth: f.depth + 1})
			}
		}
	}
	return out, nil
}

// linksFrom returns the links whose source is anchor, earliest target first then id
// (the deterministic walk order the mem adapter uses).
func (s *Store) linksFrom(ctx context.Context, anchor memory.Anchor) ([]causal.Link, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT causal_link_id::text, source_record_id, source_ts_micros, target_record_id, target_ts_micros,
		       participant_id::text, link_type, COALESCE(confidence, 0), COALESCE(evidence, ''), created_at
		FROM causal_links
		WHERE source_record_id = $1 AND source_ts_micros = $2
		ORDER BY target_ts_micros, causal_link_id`,
		anchor.RecordID.String(), anchor.TSMicros)
	if err != nil {
		return nil, fmt.Errorf("causal postgres links-from: %w", err)
	}
	defer rows.Close()
	var out []causal.Link
	for rows.Next() {
		l, err := scanLink(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

// --- inspection (test-only; not part of the causal.Store port) ---

// LinkCount returns the number of persisted links (for the contract suite).
func (s *Store) LinkCount(ctx context.Context) (int, error) {
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM causal_links`).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// --- helpers ---

func (s *Store) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("causal postgres begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after commit
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func scanLink(row pgx.Row) (causal.Link, error) {
	var (
		idStr, srcID, tgtID, pidStr, linkType, evidence string
		srcTS, tgtTS                                    int64
		conf                                            float64
		createdAt                                       time.Time
	)
	if err := row.Scan(&idStr, &srcID, &srcTS, &tgtID, &tgtTS, &pidStr, &linkType, &conf, &evidence, &createdAt); err != nil {
		return causal.Link{}, err
	}
	id, err := uuid.Parse(idStr)
	if err != nil {
		return causal.Link{}, fmt.Errorf("causal_link_id %q: %w", idStr, err)
	}
	srcRec, err := uuid.Parse(srcID)
	if err != nil {
		return causal.Link{}, fmt.Errorf("source_record_id %q: %w", srcID, err)
	}
	tgtRec, err := uuid.Parse(tgtID)
	if err != nil {
		return causal.Link{}, fmt.Errorf("target_record_id %q: %w", tgtID, err)
	}
	pid, err := uuid.Parse(pidStr)
	if err != nil {
		return causal.Link{}, fmt.Errorf("participant_id %q: %w", pidStr, err)
	}
	return causal.Link{
		CausalLinkID:  id,
		Source:        memory.Anchor{RecordID: srcRec, TSMicros: srcTS},
		Target:        memory.Anchor{RecordID: tgtRec, TSMicros: tgtTS},
		ParticipantID: pid,
		LinkType:      causal.LinkType(linkType),
		Confidence:    conf,
		Evidence:      evidence,
		CreatedAt:     createdAt.UTC(),
	}, nil
}

func participantOf(links []causal.Link) uuid.UUID {
	if len(links) > 0 {
		return links[0].ParticipantID
	}
	return uuid.Nil
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
