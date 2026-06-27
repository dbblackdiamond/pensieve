// Package postgres is the Postgres consolidated.Store adapter (part of the
// MetadataStore). Its schema is provisioned by the shared golang-migrate set
// (005_consolidation), not bootstrapped here. It never SQL-joins the swappable ledger.
//
// It PROVES the §13/B1 ordering guarantee: WriteConsolidation UPDATEs the prior active
// row -> superseded BEFORE INSERTing the new active row, inside ONE pgx transaction, so
// the non-deferrable `consolidated_active_per_episode` partial unique index never sees
// two active rows for one episode. Idempotency is by the deterministic
// consolidated_memory_id (ON CONFLICT DO NOTHING); a re-drive of the same generation is
// a no-op. The consolidation outbox event (§5.6) is appended in the same tx, backed by a
// bookkeeping 'consolidate' enrichment_jobs row that satisfies the 003 source_job_id FK.
package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/repo/pgoutbox"
)

// consolidateModelVersion scopes the bookkeeping 'consolidate' job that backs the
// consolidation outbox event's source_job_id FK. It is per-producer (not per-generation):
// the job exists only to satisfy the FK and group a summary record's events.
const consolidateModelVersion = "consolidated-v1"

// Store implements consolidated.Store over a pgx pool.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Postgres-backed ConsolidatedStore.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// anchorJSON is the wire shape of a pivotal anchor in pivotal_record_ids.
type anchorJSON struct {
	RecordID string `json:"record_id"`
	TSMicros int64  `json:"ts_micros"`
}

// WriteConsolidation implements consolidated.Store in one transaction.
func (s *Store) WriteConsolidation(ctx context.Context, cm consolidated.ConsolidatedMemory, events []enrichment.GraphSyncEvent) error {
	pivots := make([]anchorJSON, len(cm.PivotalAnchors))
	for i, a := range cm.PivotalAnchors {
		pivots[i] = anchorJSON{RecordID: a.RecordID.String(), TSMicros: a.TSMicros}
	}
	pivotJSON, err := json.Marshal(pivots)
	if err != nil {
		return fmt.Errorf("marshal pivotal anchors: %w", err)
	}

	return s.inTx(ctx, func(tx pgx.Tx) error {
		// 1. Supersede the prior active row(s) for this episode FIRST (B1 ordering),
		//    excluding cm's own id (the same-generation heal case must not self-supersede).
		if _, err := tx.Exec(ctx, `
			UPDATE consolidated_memories
			SET status = 'superseded', superseded_by_id = $1::uuid
			WHERE episode_id = $2::uuid AND status = 'active' AND consolidated_memory_id <> $1::uuid`,
			cm.ConsolidatedMemoryID.String(), cm.EpisodeID.String()); err != nil {
			return fmt.Errorf("supersede prior active: %w", err)
		}
		// 2. Insert the new active row. ON CONFLICT DO NOTHING is the same-generation no-op.
		if _, err := tx.Exec(ctx, `
			INSERT INTO consolidated_memories
				(consolidated_memory_id, episode_id, generation, participant_id, conversation_id,
				 content_signature, summary_record_id, summary_ts_micros, topics, pivotal_record_ids,
				 retention_tier, status, superseded_by_id, created_at)
			VALUES ($1::uuid, $2::uuid, $3, $4::uuid, $5::uuid, $6, $7, $8, $9, $10::jsonb, $11, 'active', NULL, $12)
			ON CONFLICT (consolidated_memory_id) DO NOTHING`,
			cm.ConsolidatedMemoryID.String(), cm.EpisodeID.String(), cm.Generation,
			cm.ParticipantID.String(), cm.ConversationID.String(), cm.ContentSignature,
			cm.SummaryAnchor.RecordID.String(), cm.SummaryAnchor.TSMicros, cm.Topics, pivotJSON,
			string(cm.RetentionTier), createdAt(cm.CreatedAt)); err != nil {
			return fmt.Errorf("insert consolidated_memory: %w", err)
		}
		// 3. Keep episodes.consolidation_generation in step with the active generation
		//    (observability; the id derivation is self-contained in consolidated_memories).
		if _, err := tx.Exec(ctx, `
			UPDATE episodes SET consolidation_generation = $1, updated_at = now()
			WHERE episode_id = $2::uuid AND consolidation_generation < $1`,
			cm.Generation, cm.EpisodeID.String()); err != nil {
			return fmt.Errorf("bump episode generation: %w", err)
		}
		// 4. Emit the consolidation outbox event(s), backed by a bookkeeping job (§5.6).
		if len(events) > 0 {
			jobID, err := pgoutbox.EnsureJob(ctx, tx, cm.SummaryAnchor, cm.ParticipantID, enrichment.JobConsolidate, consolidateModelVersion)
			if err != nil {
				return err
			}
			if err := pgoutbox.InsertEvents(ctx, tx, jobID, cm.SummaryAnchor, cm.ParticipantID, events); err != nil {
				return err
			}
		}
		return nil
	})
}

// ActiveForEpisode implements consolidated.Store.
func (s *Store) ActiveForEpisode(ctx context.Context, episodeID uuid.UUID) (consolidated.ConsolidatedMemory, bool, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT consolidated_memory_id::text, episode_id::text, generation, participant_id::text,
		       conversation_id::text, content_signature, summary_record_id, summary_ts_micros,
		       topics, pivotal_record_ids, retention_tier, status, superseded_by_id::text, created_at
		FROM consolidated_memories
		WHERE episode_id = $1::uuid AND status = 'active'`, episodeID.String())
	cm, err := scanConsolidated(row)
	if err != nil {
		if err == pgx.ErrNoRows {
			return consolidated.ConsolidatedMemory{}, false, nil
		}
		return consolidated.ConsolidatedMemory{}, false, fmt.Errorf("active for episode: %w", err)
	}
	return cm, true, nil
}

// IsPivotal implements consolidated.Store: whether the anchor's record_id appears in any
// row's pivotal_record_ids JSONB array (global participation check). The `@>` containment is
// backed by the GIN index on pivotal_record_ids (migration 005); it ignores ts_micros,
// matching the mem adapter.
func (s *Store) IsPivotal(ctx context.Context, anchor memory.Anchor) (bool, error) {
	needle, err := json.Marshal([]map[string]string{{"record_id": anchor.RecordID.String()}})
	if err != nil {
		return false, fmt.Errorf("is pivotal marshal: %w", err)
	}
	var exists bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM consolidated_memories
			WHERE pivotal_record_ids @> $1::jsonb
		)`, string(needle)).Scan(&exists); err != nil {
		return false, fmt.Errorf("is pivotal: %w", err)
	}
	return exists, nil
}

// ReferencedSummaries implements consolidated.Store.
func (s *Store) ReferencedSummaries(ctx context.Context, episodeID uuid.UUID) (map[uuid.UUID]bool, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT DISTINCT summary_record_id FROM consolidated_memories WHERE episode_id = $1::uuid`,
		episodeID.String())
	if err != nil {
		return nil, fmt.Errorf("referenced summaries: %w", err)
	}
	defer rows.Close()
	out := make(map[uuid.UUID]bool)
	for rows.Next() {
		var idStr string
		if err := rows.Scan(&idStr); err != nil {
			return nil, err
		}
		id, err := uuid.Parse(idStr)
		if err != nil {
			return nil, fmt.Errorf("summary_record_id %q: %w", idStr, err)
		}
		out[id] = true
	}
	return out, rows.Err()
}

// --- inspection (test-only; not part of the consolidated.Store port) ---

// All returns every persisted row (active + superseded), ordered by (episode, generation).
func (s *Store) All(ctx context.Context) ([]consolidated.ConsolidatedMemory, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT consolidated_memory_id::text, episode_id::text, generation, participant_id::text,
		       conversation_id::text, content_signature, summary_record_id, summary_ts_micros,
		       topics, pivotal_record_ids, retention_tier, status, superseded_by_id::text, created_at
		FROM consolidated_memories
		ORDER BY episode_id, generation`)
	if err != nil {
		return nil, fmt.Errorf("consolidated postgres all: %w", err)
	}
	defer rows.Close()
	var out []consolidated.ConsolidatedMemory
	for rows.Next() {
		cm, err := scanConsolidated(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, cm)
	}
	return out, rows.Err()
}

// Count returns the number of persisted rows (for the contract suite).
func (s *Store) Count(ctx context.Context) (int, error) {
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM consolidated_memories`).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// ActiveCountForEpisode returns the number of ACTIVE rows for an episode (for the suite).
func (s *Store) ActiveCountForEpisode(ctx context.Context, episodeID uuid.UUID) (int, error) {
	var n int
	if err := s.pool.QueryRow(ctx,
		`SELECT count(*) FROM consolidated_memories WHERE episode_id = $1::uuid AND status = 'active'`,
		episodeID.String()).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// --- helpers ---

func (s *Store) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("consolidated postgres begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after commit
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func scanConsolidated(row pgx.Row) (consolidated.ConsolidatedMemory, error) {
	var (
		idStr, epStr, pidStr, convStr, sig, sumRec, tier, status string
		gen                                                      int
		sumTS                                                    int64
		topics                                                   []string
		pivotJSON                                                []byte
		supByStr                                                 *string
		createdAt                                                time.Time
	)
	if err := row.Scan(&idStr, &epStr, &gen, &pidStr, &convStr, &sig, &sumRec, &sumTS,
		&topics, &pivotJSON, &tier, &status, &supByStr, &createdAt); err != nil {
		return consolidated.ConsolidatedMemory{}, err
	}
	id, err := uuid.Parse(idStr)
	if err != nil {
		return consolidated.ConsolidatedMemory{}, fmt.Errorf("consolidated_memory_id %q: %w", idStr, err)
	}
	ep, err := uuid.Parse(epStr)
	if err != nil {
		return consolidated.ConsolidatedMemory{}, fmt.Errorf("episode_id %q: %w", epStr, err)
	}
	pid, err := uuid.Parse(pidStr)
	if err != nil {
		return consolidated.ConsolidatedMemory{}, fmt.Errorf("participant_id %q: %w", pidStr, err)
	}
	conv, err := uuid.Parse(convStr)
	if err != nil {
		return consolidated.ConsolidatedMemory{}, fmt.Errorf("conversation_id %q: %w", convStr, err)
	}
	sumRecID, err := uuid.Parse(sumRec)
	if err != nil {
		return consolidated.ConsolidatedMemory{}, fmt.Errorf("summary_record_id %q: %w", sumRec, err)
	}
	var pivots []anchorJSON
	if len(pivotJSON) > 0 {
		if err := json.Unmarshal(pivotJSON, &pivots); err != nil {
			return consolidated.ConsolidatedMemory{}, fmt.Errorf("pivotal_record_ids: %w", err)
		}
	}
	pivotAnchors := make([]memory.Anchor, 0, len(pivots))
	for _, p := range pivots {
		rid, err := uuid.Parse(p.RecordID)
		if err != nil {
			return consolidated.ConsolidatedMemory{}, fmt.Errorf("pivotal record_id %q: %w", p.RecordID, err)
		}
		pivotAnchors = append(pivotAnchors, memory.Anchor{RecordID: rid, TSMicros: p.TSMicros})
	}
	cm := consolidated.ConsolidatedMemory{
		ConsolidatedMemoryID: id,
		EpisodeID:            ep,
		Generation:           gen,
		ParticipantID:        pid,
		ConversationID:       conv,
		ContentSignature:     sig,
		SummaryAnchor:        memory.Anchor{RecordID: sumRecID, TSMicros: sumTS},
		Topics:               topics,
		PivotalAnchors:       pivotAnchors,
		RetentionTier:        consolidated.RetentionTier(tier),
		Status:               consolidated.Status(status),
		CreatedAt:            createdAt.UTC(),
	}
	if supByStr != nil && *supByStr != "" {
		if supBy, err := uuid.Parse(*supByStr); err == nil {
			cm.SupersededByID = &supBy
		}
	}
	return cm, nil
}

func createdAt(t time.Time) time.Time {
	if t.IsZero() {
		return time.Now().UTC()
	}
	return t.UTC()
}
