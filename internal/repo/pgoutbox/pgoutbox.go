// Package pgoutbox holds the transactional-outbox helpers shared by the Phase-4
// Postgres adapters (causal, belief). Each adapter writes its domain rows, the
// graph_sync_events outbox rows, and the processing_state freshness flip inside ONE
// pgx transaction (the §4.4 single-writer rule); these helpers carry the two pieces
// that are identical across adapters — the backing-job upsert that satisfies the 003
// `source_job_id NOT NULL` FK (§5.2a), the event insert, and the stage-status flip.
//
// It is a driven-adapter detail, NOT a port: it imports pgx and is used only by the
// repo/*/postgres adapters, never by a *d domain package.
package pgoutbox

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// jobNamespace scopes the deterministic bookkeeping job_id so a re-drive upserts the
// same row rather than forking duplicates.
var jobNamespace = uuid.MustParse("7a8b9c0d-1e2f-4031-8425-36475869708a")

// EnsureJob upserts the bookkeeping enrichment_jobs row that backs a Phase-4
// producer's outbox events (§5.2a: every event needs a source_job_id). The job is
// keyed on the substrate UNIQUE (timeline_record_id, ts_micros, job_type,
// model_version) and recorded status='done' — it represents the completed causal /
// revision work unit and exists to satisfy the FK and group the record's events. It
// returns the job_id (existing or new), so a re-drive reuses the same backing row.
func EnsureJob(ctx context.Context, tx pgx.Tx, anchor memory.Anchor, participant uuid.UUID, jobType enrichment.JobType, modelVersion string) (uuid.UUID, error) {
	// Deterministic id so the INSERT path is stable; the ON CONFLICT path returns the
	// pre-existing job_id regardless.
	det := uuid.NewSHA1(jobNamespace, []byte(anchor.RecordID.String()+"|"+fmt.Sprint(anchor.TSMicros)+"|"+string(jobType)+"|"+modelVersion))
	var jobID string
	err := tx.QueryRow(ctx, `
		INSERT INTO enrichment_jobs
			(job_id, timeline_record_id, ts_micros, participant_id, job_type, model_version,
			 status, attempts, max_attempts, next_attempt_at, lease_expires_at, last_error, created_at, updated_at)
		VALUES ($1::uuid, $2, $3, $4::uuid, $5, $6, 'done', 1, 1, now(), NULL, NULL, now(), now())
		ON CONFLICT (timeline_record_id, ts_micros, job_type, model_version) DO UPDATE
		SET updated_at = now()
		RETURNING job_id::text`,
		det.String(), anchor.RecordID.String(), anchor.TSMicros, participant.String(),
		string(jobType), modelVersion).Scan(&jobID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("pgoutbox ensure job: %w", err)
	}
	id, err := uuid.Parse(jobID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("pgoutbox job_id %q: %w", jobID, err)
	}
	return id, nil
}

// InsertEvents appends the producer's graph_sync_events outbox rows (status=pending),
// each backed by jobID. event_id is fresh per row (matching the mem outbox, which
// appends without dedup — the producer daemon's Has-guard prevents true re-emits).
func InsertEvents(ctx context.Context, tx pgx.Tx, jobID uuid.UUID, anchor memory.Anchor, participant uuid.UUID, events []enrichment.GraphSyncEvent) error {
	rid, ts := anchor.RecordID.String(), anchor.TSMicros
	for _, ev := range events {
		if _, err := tx.Exec(ctx, `
			INSERT INTO graph_sync_events
				(event_id, source_job_id, timeline_record_id, ts_micros, participant_id, event_type, payload, status)
			VALUES ($1::uuid, $2::uuid, $3, $4, $5::uuid, $6, $7, 'pending')`,
			uuid.New().String(), jobID.String(), rid, ts, participant.String(), string(ev.Type), ev.Payload); err != nil {
			return fmt.Errorf("pgoutbox insert event: %w", err)
		}
	}
	return nil
}

// stageColumns is the closed allow-list of processing_state columns SetStageStatus may
// write. The column name is interpolated into the SQL (it cannot be a bind parameter),
// so it is validated against this set — defense-in-depth against a future caller that
// passes a non-literal. The Phase-4 writers own only the causal + belief columns.
var stageColumns = map[string]bool{
	"causal_link_status": true,
	"belief_status":      true,
}

// SetStageStatus flips one processing_state status column for an anchor inside the
// caller's transaction (the single-writer freshness flip). col must be in the
// stageColumns allow-list. It errors if the column is unknown OR if no processing_state
// row matched (a missing row means InitProcessing was skipped or the anchor key is
// wrong — silently committing would strand the record pending forever).
func SetStageStatus(ctx context.Context, tx pgx.Tx, anchor memory.Anchor, col, status string) error {
	if !stageColumns[col] {
		return fmt.Errorf("pgoutbox: unknown stage column %q", col)
	}
	q := fmt.Sprintf(`
		UPDATE processing_state
		SET %s = $3, updated_at = now()
		WHERE timeline_record_id = $1 AND ts_micros = $2`, col)
	tag, err := tx.Exec(ctx, q, anchor.RecordID.String(), anchor.TSMicros, status)
	if err != nil {
		return fmt.Errorf("pgoutbox set %s: %w", col, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("pgoutbox set %s: no processing_state row for anchor %s/%d", col, anchor.RecordID, anchor.TSMicros)
	}
	return nil
}
