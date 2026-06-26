// Package postgres is the Postgres enrichment.Store adapter (part of the
// MetadataStore). Its schema is provisioned by the shared golang-migrate set
// (003_enrichment_substrate), not bootstrapped here. It never SQL-joins the ledger.
//
// It is the adapter that PROVES the §4.4 single-writer / single-tx guarantee:
// WriteExtraction and FailJob mutate the substrate rows, the job, AND
// processing_state.extraction_status inside one pgx transaction, so a crash can
// never strand extraction_status disagreeing with the job. ClaimJob is an atomic
// INSERT ... ON CONFLICT DO UPDATE ... WHERE compare-and-set, so concurrent
// claimers (consumer-vs-consumer, consumer-vs-backfill, scheduler/reaper) yield
// exactly one winner.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Store implements enrichment.Store over a pgx pool.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Postgres-backed EnrichmentStore.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

const jobCols = `job_id::text, timeline_record_id, ts_micros, participant_id::text, job_type,
	model_version, status, attempts, max_attempts, next_attempt_at, lease_expires_at, last_error,
	created_at, updated_at`

const defaultMaxAttempts = 5

// ClaimJob implements enrichment.Store as a single atomic statement. The INSERT
// seeds a fresh running job; on conflict it claims an EXISTING job only when it is
// due-pending or has an expired lease (the WHERE), so a done job or a live-leased
// running job updates nothing and RETURNING yields no row -> claimed=false.
// Concurrency is serialized by the UNIQUE conflict target.
func (s *Store) ClaimJob(ctx context.Context, key enrichment.JobKey, participantID uuid.UUID, now time.Time, leaseTTL time.Duration) (enrichment.Job, bool, error) {
	lease := now.Add(leaseTTL)
	row := s.pool.QueryRow(ctx, `
		INSERT INTO enrichment_jobs
			(job_id, timeline_record_id, ts_micros, participant_id, job_type, model_version,
			 status, attempts, max_attempts, next_attempt_at, lease_expires_at, created_at, updated_at)
		VALUES ($1::uuid, $2, $3, $4::uuid, $5, $6, 'running', 1, $7, $8, $9, $8, $8)
		ON CONFLICT (timeline_record_id, ts_micros, job_type, model_version) DO UPDATE
		SET status = 'running',
		    attempts = enrichment_jobs.attempts + 1,
		    lease_expires_at = $9,
		    updated_at = $8
		WHERE (enrichment_jobs.status = 'pending' AND enrichment_jobs.next_attempt_at <= $8)
		   OR (enrichment_jobs.status = 'running' AND enrichment_jobs.lease_expires_at < $8)
		RETURNING `+jobCols,
		uuid.New().String(), key.Anchor.RecordID.String(), key.Anchor.TSMicros,
		participantID.String(), string(key.Type), key.ModelVersion,
		defaultMaxAttempts, now, lease)

	job, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return enrichment.Job{}, false, nil // not claimable (done / live lease / not due)
	}
	if err != nil {
		return enrichment.Job{}, false, fmt.Errorf("enrichment postgres claim: %w", err)
	}
	return job, true, nil
}

// WriteExtraction implements enrichment.Store in one transaction: replace the
// job's outputs, emit outbox events, mark the job done, and flip
// extraction_status=done.
func (s *Store) WriteExtraction(ctx context.Context, jobID uuid.UUID, anchor memory.Anchor, ex enrichment.Extraction, events []enrichment.GraphSyncEvent) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		pid, model, ok, err := jobIdentity(ctx, tx, jobID)
		if err != nil {
			return err
		}
		if !ok {
			return nil // job gone; nothing to write
		}
		if err := clearOutputs(ctx, tx, jobID); err != nil {
			return err
		}
		rid, ts := anchor.RecordID.String(), anchor.TSMicros
		for _, e := range ex.Entities {
			if _, err := tx.Exec(ctx, `
				INSERT INTO extracted_entities
					(entity_id, source_job_id, timeline_record_id, ts_micros, participant_id, name, entity_type, confidence, model_version)
				VALUES ($1::uuid, $2::uuid, $3, $4, $5::uuid, $6, $7, $8, $9)`,
				uuid.New().String(), jobID.String(), rid, ts, pid, e.Name, nullIfEmpty(e.EntityType), e.Confidence, model); err != nil {
				return fmt.Errorf("insert entity: %w", err)
			}
		}
		for _, c := range ex.Claims {
			if _, err := tx.Exec(ctx, `
				INSERT INTO extracted_claims
					(claim_id, source_job_id, timeline_record_id, ts_micros, participant_id, subject, predicate, object, confidence, model_version)
				VALUES ($1::uuid, $2::uuid, $3, $4, $5::uuid, $6, $7, $8, $9, $10)`,
				uuid.New().String(), jobID.String(), rid, ts, pid, c.Subject, c.Predicate, c.Object, c.Confidence, model); err != nil {
				return fmt.Errorf("insert claim: %w", err)
			}
		}
		for _, r := range ex.Relations {
			if _, err := tx.Exec(ctx, `
				INSERT INTO extracted_relations
					(relation_id, source_job_id, timeline_record_id, ts_micros, participant_id, subject_entity, relation_type, object_entity, confidence, model_version)
				VALUES ($1::uuid, $2::uuid, $3, $4, $5::uuid, $6, $7, $8, $9, $10)`,
				uuid.New().String(), jobID.String(), rid, ts, pid, r.SubjectEntity, r.RelationType, r.ObjectEntity, r.Confidence, model); err != nil {
				return fmt.Errorf("insert relation: %w", err)
			}
		}
		for _, ev := range events {
			if _, err := tx.Exec(ctx, `
				INSERT INTO graph_sync_events
					(event_id, source_job_id, timeline_record_id, ts_micros, participant_id, event_type, payload, status)
				VALUES ($1::uuid, $2::uuid, $3, $4, $5::uuid, $6, $7, 'pending')`,
				uuid.New().String(), jobID.String(), rid, ts, pid, string(ev.Type), ev.Payload); err != nil {
				return fmt.Errorf("insert graph_sync_event: %w", err)
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE enrichment_jobs
			SET status = 'done', lease_expires_at = NULL, last_error = NULL, updated_at = now()
			WHERE job_id = $1::uuid`, jobID.String()); err != nil {
			return fmt.Errorf("mark job done: %w", err)
		}
		// Single-writer: extraction_status flips in the SAME tx as the job.
		return setExtractionStatus(ctx, tx, rid, ts, "done", nil)
	})
}

// FailJob implements enrichment.Store in one transaction.
func (s *Store) FailJob(ctx context.Context, jobID uuid.UUID, anchor memory.Anchor, attempts int, nextAttempt time.Time, errMsg string, terminal bool) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		rid, ts := anchor.RecordID.String(), anchor.TSMicros
		if terminal {
			if _, err := tx.Exec(ctx, `
				UPDATE enrichment_jobs
				SET status = 'failed', attempts = $2, lease_expires_at = NULL, last_error = $3, updated_at = now()
				WHERE job_id = $1::uuid`, jobID.String(), attempts, errMsg); err != nil {
				return fmt.Errorf("mark job failed: %w", err)
			}
			return setExtractionStatus(ctx, tx, rid, ts, "failed", &errMsg)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE enrichment_jobs
			SET status = 'pending', attempts = $2, next_attempt_at = $3, lease_expires_at = NULL, last_error = $4, updated_at = now()
			WHERE job_id = $1::uuid`, jobID.String(), attempts, nextAttempt, errMsg); err != nil {
			return fmt.Errorf("reschedule job: %w", err)
		}
		// Retry pending: status returns to pending (the record is not yet enriched).
		return setExtractionStatus(ctx, tx, rid, ts, "pending", &errMsg)
	})
}

// DueJobs implements enrichment.Store: the retry scheduler poll.
func (s *Store) DueJobs(ctx context.Context, jobType enrichment.JobType, now time.Time, limit int) ([]enrichment.Job, error) {
	return s.queryJobs(ctx, `
		SELECT `+jobCols+` FROM enrichment_jobs
		WHERE job_type = $1 AND status = 'pending' AND next_attempt_at <= $2
		ORDER BY ts_micros, timeline_record_id
		LIMIT $3`, string(jobType), now, limit)
}

// ReapStaleJobs implements enrichment.Store: the crash-recovery poll.
func (s *Store) ReapStaleJobs(ctx context.Context, jobType enrichment.JobType, now time.Time, limit int) ([]enrichment.Job, error) {
	return s.queryJobs(ctx, `
		SELECT `+jobCols+` FROM enrichment_jobs
		WHERE job_type = $1 AND status = 'running' AND lease_expires_at < $2
		ORDER BY ts_micros, timeline_record_id
		LIMIT $3`, string(jobType), now, limit)
}

func (s *Store) queryJobs(ctx context.Context, q string, args ...any) ([]enrichment.Job, error) {
	if limitOf(args) <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("enrichment postgres query jobs: %w", err)
	}
	defer rows.Close()
	var out []enrichment.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// ClaimsForAnchor implements enrichment.ClaimReader: the extracted_claims persisted
// for a record, by its Anchor. beliefd reads these to promote claims into assertions.
// replace-by-job (DELETE-by-source_job_id on re-run) keeps at most one live output set
// per job, so a record with a single extract job yields its current claims.
func (s *Store) ClaimsForAnchor(ctx context.Context, anchor memory.Anchor) ([]enrichment.Claim, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT subject, predicate, object, COALESCE(confidence, 0)
		FROM extracted_claims
		WHERE timeline_record_id = $1 AND ts_micros = $2
		ORDER BY claim_id`,
		anchor.RecordID.String(), anchor.TSMicros)
	if err != nil {
		return nil, fmt.Errorf("enrichment postgres claims-for-anchor: %w", err)
	}
	defer rows.Close()
	var out []enrichment.Claim
	for rows.Next() {
		var c enrichment.Claim
		if err := rows.Scan(&c.Subject, &c.Predicate, &c.Object, &c.Confidence); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// --- inspection (test-only; not part of the enrichment.Store port) ---

// Job returns the job by id (for tests).
func (s *Store) Job(ctx context.Context, jobID uuid.UUID) (enrichment.Job, bool, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+jobCols+` FROM enrichment_jobs WHERE job_id = $1::uuid`, jobID.String())
	j, err := scanJob(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return enrichment.Job{}, false, nil
	}
	if err != nil {
		return enrichment.Job{}, false, err
	}
	return j, true, nil
}

// OutputCounts returns the persisted row counts for a job (for tests).
func (s *Store) OutputCounts(ctx context.Context, jobID uuid.UUID) (entities, claims, relations, events int, err error) {
	q := `SELECT
		(SELECT count(*) FROM extracted_entities  WHERE source_job_id = $1::uuid),
		(SELECT count(*) FROM extracted_claims     WHERE source_job_id = $1::uuid),
		(SELECT count(*) FROM extracted_relations  WHERE source_job_id = $1::uuid),
		(SELECT count(*) FROM graph_sync_events    WHERE source_job_id = $1::uuid)`
	err = s.pool.QueryRow(ctx, q, jobID.String()).Scan(&entities, &claims, &relations, &events)
	return entities, claims, relations, events, err
}

// --- helpers ---

func (s *Store) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("enrichment postgres begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after commit
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// jobIdentity reads the participant_id + model_version for an existing job (the
// extracted_* rows inherit them).
func jobIdentity(ctx context.Context, tx pgx.Tx, jobID uuid.UUID) (participant, model string, ok bool, err error) {
	err = tx.QueryRow(ctx, `SELECT participant_id::text, model_version FROM enrichment_jobs WHERE job_id = $1::uuid`,
		jobID.String()).Scan(&participant, &model)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, fmt.Errorf("read job identity: %w", err)
	}
	return participant, model, true, nil
}

func clearOutputs(ctx context.Context, tx pgx.Tx, jobID uuid.UUID) error {
	for _, table := range []string{"extracted_entities", "extracted_claims", "extracted_relations", "graph_sync_events"} {
		if _, err := tx.Exec(ctx, `DELETE FROM `+table+` WHERE source_job_id = $1::uuid`, jobID.String()); err != nil {
			return fmt.Errorf("clear %s: %w", table, err)
		}
	}
	return nil
}

func setExtractionStatus(ctx context.Context, tx pgx.Tx, rid string, ts int64, status string, lastErr *string) error {
	_, err := tx.Exec(ctx, `
		UPDATE processing_state
		SET extraction_status = $3, last_error = COALESCE($4, last_error), updated_at = now()
		WHERE timeline_record_id = $1 AND ts_micros = $2`, rid, ts, status, lastErr)
	if err != nil {
		return fmt.Errorf("set extraction_status: %w", err)
	}
	return nil
}

func scanJob(row pgx.Row) (enrichment.Job, error) {
	var (
		idStr, ridStr, pidStr  string
		ts                     int64
		jobType, model, status string
		attempts, maxAttempts  int
		nextAttempt            time.Time
		leaseExpires           *time.Time
		lastErr                *string
		createdAt, updatedAt   time.Time
	)
	if err := row.Scan(&idStr, &ridStr, &ts, &pidStr, &jobType, &model, &status,
		&attempts, &maxAttempts, &nextAttempt, &leaseExpires, &lastErr, &createdAt, &updatedAt); err != nil {
		return enrichment.Job{}, err
	}
	id, err := uuid.Parse(idStr)
	if err != nil {
		return enrichment.Job{}, fmt.Errorf("job_id %q: %w", idStr, err)
	}
	rid, err := uuid.Parse(ridStr)
	if err != nil {
		return enrichment.Job{}, fmt.Errorf("timeline_record_id %q: %w", ridStr, err)
	}
	pid, err := uuid.Parse(pidStr)
	if err != nil {
		return enrichment.Job{}, fmt.Errorf("participant_id %q: %w", pidStr, err)
	}
	j := enrichment.Job{
		ID:            id,
		Key:           enrichment.JobKey{Anchor: memory.Anchor{RecordID: rid, TSMicros: ts}, Type: enrichment.JobType(jobType), ModelVersion: model},
		ParticipantID: pid,
		Status:        enrichment.JobStatus(status),
		Attempts:      attempts,
		MaxAttempts:   maxAttempts,
		NextAttemptAt: nextAttempt.UTC(),
		CreatedAt:     createdAt.UTC(),
		UpdatedAt:     updatedAt.UTC(),
	}
	if leaseExpires != nil {
		j.LeaseExpiresAt = leaseExpires.UTC()
	}
	if lastErr != nil {
		j.LastError = *lastErr
	}
	return j, nil
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// limitOf returns the trailing int arg (the LIMIT) from a queryJobs arg list.
func limitOf(args []any) int {
	if len(args) == 0 {
		return 0
	}
	if n, ok := args[len(args)-1].(int); ok {
		return n
	}
	return 1
}
