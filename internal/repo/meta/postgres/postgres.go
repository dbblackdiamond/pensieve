// Package postgres is the Postgres meta.Store adapter (the MetadataStore). Its
// schema is provisioned by the shared golang-migrate set, not bootstrapped here.
package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// Store implements meta.Store over a pgx pool.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Postgres-backed MetadataStore.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// InitProcessing implements meta.Store. The ON CONFLICT DO NOTHING makes it an
// idempotent upsert that never clobbers existing stage progress.
func (s *Store) InitProcessing(ctx context.Context, anchor memory.Anchor, priority string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO processing_state
			(timeline_record_id, ts_micros, vector_status, episode_status, consolidation_status, processing_priority)
		VALUES ($1, $2, 'pending', 'pending', 'not_started', $3)
		ON CONFLICT (timeline_record_id, ts_micros) DO NOTHING`,
		anchor.RecordID.String(), anchor.TSMicros, priority)
	if err != nil {
		return fmt.Errorf("postgres init processing: %w", err)
	}
	return nil
}

// GetProcessingState implements meta.Store with a single row-tuple IN batch query.
func (s *Store) GetProcessingState(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]meta.ProcessingState, error) {
	out := make(map[memory.Anchor]meta.ProcessingState, len(anchors))
	if len(anchors) == 0 {
		return out, nil
	}
	var b strings.Builder
	args := make([]any, 0, len(anchors)*2)
	for i, a := range anchors {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "($%d, $%d)", i*2+1, i*2+2)
		args = append(args, a.RecordID.String(), a.TSMicros)
	}
	q := fmt.Sprintf(`
		SELECT timeline_record_id, ts_micros, vector_status, episode_status, extraction_status,
		       graph_sync_status, causal_link_status, belief_status, consolidation_status,
		       processing_priority, retrieval_reinforcement_count, last_error, updated_at
		FROM processing_state
		WHERE (timeline_record_id, ts_micros) IN (%s)`, b.String())
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("postgres get processing state: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		ps, anchor, err := scanState(rows)
		if err != nil {
			return nil, err
		}
		out[anchor] = ps
	}
	return out, rows.Err()
}

// SetStageStatus implements meta.Store.
func (s *Store) SetStageStatus(ctx context.Context, anchor memory.Anchor, stage meta.Stage, status meta.StageStatus, errMsg string) error {
	col, err := statusColumn(stage)
	if err != nil {
		return err
	}
	var lastErr any
	if status == meta.StatusFailed {
		lastErr = errMsg
	}
	q := fmt.Sprintf(`
		UPDATE processing_state
		SET %s = $3, last_error = $4, updated_at = now()
		WHERE timeline_record_id = $1 AND ts_micros = $2`, col)
	if _, err := s.pool.Exec(ctx, q, anchor.RecordID.String(), anchor.TSMicros, string(status), lastErr); err != nil {
		return fmt.Errorf("postgres set stage status: %w", err)
	}
	return nil
}

// OldestPending implements meta.Store.
func (s *Store) OldestPending(ctx context.Context, stage meta.Stage) (time.Time, bool, error) {
	col, err := statusColumn(stage)
	if err != nil {
		return time.Time{}, false, err
	}
	q := fmt.Sprintf(`SELECT min(ts_micros) FROM processing_state WHERE %s = 'pending'`, col)
	var micros *int64
	if err := s.pool.QueryRow(ctx, q).Scan(&micros); err != nil {
		return time.Time{}, false, fmt.Errorf("postgres oldest pending: %w", err)
	}
	if micros == nil {
		return time.Time{}, false, nil
	}
	return time.UnixMicro(*micros).UTC(), true, nil
}

// ListPending implements meta.Store.
func (s *Store) ListPending(ctx context.Context, stage meta.Stage, limit int) ([]memory.Anchor, error) {
	if limit <= 0 {
		return nil, nil
	}
	col, err := statusColumn(stage)
	if err != nil {
		return nil, err
	}
	// MetadataStore is Postgres-only, so LIMIT takes a bind variable (unlike the
	// QuestDB-portable ledger, which must inline it).
	q := fmt.Sprintf(`
		SELECT timeline_record_id, ts_micros FROM processing_state
		WHERE %s = 'pending'
		ORDER BY ts_micros, timeline_record_id
		LIMIT $1`, col)
	rows, err := s.pool.Query(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres list pending: %w", err)
	}
	defer rows.Close()
	var out []memory.Anchor
	for rows.Next() {
		var idStr string
		var micros int64
		if err := rows.Scan(&idStr, &micros); err != nil {
			return nil, err
		}
		a, err := anchorFromText(idStr, micros)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// ListPendingReady implements meta.Store: records pending `stage` whose `dependsOn`
// stage is already done, oldest first. This is the non-starving sweep — records still
// blocked upstream are excluded by the query, so they cannot fill the limit window and
// shadow records that are ready to process.
func (s *Store) ListPendingReady(ctx context.Context, stage, dependsOn meta.Stage, limit int) ([]memory.Anchor, error) {
	if limit <= 0 {
		return nil, nil
	}
	col, err := statusColumn(stage)
	if err != nil {
		return nil, err
	}
	depCol, err := statusColumn(dependsOn)
	if err != nil {
		return nil, err
	}
	q := fmt.Sprintf(`
		SELECT timeline_record_id, ts_micros FROM processing_state
		WHERE %s = 'pending' AND %s = 'done'
		ORDER BY ts_micros, timeline_record_id
		LIMIT $1`, col, depCol)
	rows, err := s.pool.Query(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres list pending ready: %w", err)
	}
	defer rows.Close()
	var out []memory.Anchor
	for rows.Next() {
		var idStr string
		var micros int64
		if err := rows.Scan(&idStr, &micros); err != nil {
			return nil, err
		}
		a, err := anchorFromText(idStr, micros)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// BumpReinforcement implements meta.Store with windowed dedup per (anchor, signal), in one
// transaction per call: for each anchor, the reinforcement_signals UPSERT only "wins"
// (updates last_at) when the prior signal is older than the window; only a winning UPSERT
// bumps retrieval_reinforcement_count. A retried batch within the window is a no-op.
func (s *Store) BumpReinforcement(ctx context.Context, anchors []memory.Anchor, signal string, atMicros, windowMicros int64) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("postgres bump begin: %w", err)
	}
	defer tx.Rollback(ctx)
	for _, a := range anchors {
		// Skip anchors with no processing_state row, so the dedup window is never "consumed"
		// for a record that has nothing to reinforce (matches the mem adapter; otherwise a
		// pre-InitProcessing bump would silently swallow a later real signal — §13/M6 parity).
		var exists bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM processing_state WHERE timeline_record_id = $1 AND ts_micros = $2)`,
			a.RecordID.String(), a.TSMicros).Scan(&exists); err != nil {
			return fmt.Errorf("postgres bump exists: %w", err)
		}
		if !exists {
			continue
		}
		var counted bool
		// The UPSERT updates last_at only when outside the window (or on first insert), and
		// RETURNING tells us whether this call counts.
		err := tx.QueryRow(ctx, `
			INSERT INTO reinforcement_signals (timeline_record_id, ts_micros, signal, last_at_micros)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (timeline_record_id, ts_micros, signal) DO UPDATE
				SET last_at_micros = EXCLUDED.last_at_micros
				WHERE reinforcement_signals.last_at_micros <= EXCLUDED.last_at_micros - $5
			RETURNING true`,
			a.RecordID.String(), a.TSMicros, signal, atMicros, windowMicros).Scan(&counted)
		if err == pgx.ErrNoRows {
			continue // within the window — the conditional UPDATE matched no row; do not count
		}
		if err != nil {
			return fmt.Errorf("postgres bump signal: %w", err)
		}
		if counted {
			if _, err := tx.Exec(ctx, `
				UPDATE processing_state
				SET retrieval_reinforcement_count = retrieval_reinforcement_count + 1, updated_at = now()
				WHERE timeline_record_id = $1 AND ts_micros = $2`,
				a.RecordID.String(), a.TSMicros); err != nil {
				return fmt.Errorf("postgres bump count: %w", err)
			}
		}
	}
	return tx.Commit(ctx)
}

// SetPriority implements meta.Store.
func (s *Store) SetPriority(ctx context.Context, anchor memory.Anchor, priority string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE processing_state SET processing_priority = $3, updated_at = now()
		WHERE timeline_record_id = $1 AND ts_micros = $2`,
		anchor.RecordID.String(), anchor.TSMicros, priority)
	if err != nil {
		return fmt.Errorf("postgres set priority: %w", err)
	}
	return nil
}

// ListReinforced implements meta.Store: normal-priority anchors with count >= minCount,
// most-reinforced first, capped at limit.
func (s *Store) ListReinforced(ctx context.Context, minCount, limit int) ([]memory.Anchor, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT timeline_record_id, ts_micros FROM processing_state
		WHERE processing_priority = 'normal' AND retrieval_reinforcement_count >= $1
		ORDER BY retrieval_reinforcement_count DESC, timeline_record_id
		LIMIT $2`, minCount, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres list reinforced: %w", err)
	}
	defer rows.Close()
	var out []memory.Anchor
	for rows.Next() {
		var idStr string
		var micros int64
		if err := rows.Scan(&idStr, &micros); err != nil {
			return nil, err
		}
		a, err := anchorFromText(idStr, micros)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func scanState(row pgx.Row) (meta.ProcessingState, memory.Anchor, error) {
	var (
		idStr                                       string
		micros                                      int64
		vec, epi, extract, gsync, causal, bel, cons string
		priority                                    string
		reinforce                                   int
		lastErr                                     *string
		updatedAt                                   time.Time
	)
	if err := row.Scan(&idStr, &micros, &vec, &epi, &extract, &gsync, &causal, &bel, &cons, &priority, &reinforce, &lastErr, &updatedAt); err != nil {
		return meta.ProcessingState{}, memory.Anchor{}, err
	}
	anchor, err := anchorFromText(idStr, micros)
	if err != nil {
		return meta.ProcessingState{}, memory.Anchor{}, err
	}
	ps := meta.ProcessingState{
		Anchor:              anchor,
		VectorStatus:        meta.StageStatus(vec),
		EpisodeStatus:       meta.StageStatus(epi),
		ExtractionStatus:    meta.StageStatus(extract),
		GraphSyncStatus:     meta.StageStatus(gsync),
		CausalLinkStatus:    meta.StageStatus(causal),
		BeliefStatus:        meta.StageStatus(bel),
		ConsolidationStatus: meta.StageStatus(cons),
		Priority:            priority,
		ReinforcementCount:  reinforce,
		UpdatedAt:           updatedAt.UTC(),
	}
	if lastErr != nil {
		ps.LastError = *lastErr
	}
	return ps, anchor, nil
}

func statusColumn(stage meta.Stage) (string, error) {
	switch stage {
	case meta.StageVector:
		return "vector_status", nil
	case meta.StageEpisode:
		return "episode_status", nil
	case meta.StageExtraction:
		return "extraction_status", nil
	case meta.StageGraphSync:
		return "graph_sync_status", nil
	case meta.StageCausal:
		return "causal_link_status", nil
	case meta.StageBelief:
		return "belief_status", nil
	case meta.StageConsolidation:
		return "consolidation_status", nil
	default:
		return "", fmt.Errorf("postgres: unknown stage %q", stage)
	}
}

func anchorFromText(idStr string, micros int64) (memory.Anchor, error) {
	id, err := uuid.Parse(idStr)
	if err != nil {
		return memory.Anchor{}, fmt.Errorf("anchor record_id %q: %w", idStr, err)
	}
	return memory.Anchor{RecordID: id, TSMicros: micros}, nil
}
