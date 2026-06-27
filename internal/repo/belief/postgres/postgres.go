// Package postgres is the Postgres belief.Store (AssertionStore) adapter (part of the
// MetadataStore). Its schema is provisioned by the shared golang-migrate set
// (004_assertions), not bootstrapped here. It never SQL-joins the swappable ledger.
//
// It is the adapter that PROVES the §4.1/§4.4 belief invariants under a real engine:
//   - PromoteClaim and Supersede write the assertion + revision rows + outbox events
//     (backed by a bookkeeping 'revision' job, §5.2a) in ONE pgx transaction; neither
//     flips belief_status (CompleteBelief owns it, once per record after all claims).
//   - Content is IMMUTABLE: an assertion's subject/predicate/object are never UPDATEd;
//     Supersede only sets the OLD row's status/superseded_by/valid_until. A revised
//     belief is always a NEW row, so as-of-valid-T reads off `assertions` directly.
//   - Ids are deterministic (claim_id, revision_id), so ON CONFLICT DO NOTHING makes a
//     re-drive a no-op.
package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/repo/pgoutbox"
)

// beliefModelVersion scopes the bookkeeping 'revision' job backing the outbox events.
const beliefModelVersion = "beliefd-v1"

// Store implements belief.Store over a pgx pool.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Postgres-backed AssertionStore.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// PromoteClaim implements belief.Store in one transaction: insert the active assertion
// + its 'created' revision (ON CONFLICT DO NOTHING) and the outbox events. It does NOT
// flip belief_status.
func (s *Store) PromoteClaim(ctx context.Context, a belief.Assertion, rev belief.Revision, events []enrichment.GraphSyncEvent) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		if err := insertAssertion(ctx, tx, a); err != nil {
			return err
		}
		if err := insertRevision(ctx, tx, rev); err != nil {
			return err
		}
		return s.emit(ctx, tx, a, events)
	})
}

// Supersede implements belief.Store in one transaction: insert the new active
// assertion, close the OLD one (status=superseded, superseded_by=new, valid_until=
// decisionTime — content untouched), append the 'superseded' revision, emit events.
// It does NOT flip belief_status.
func (s *Store) Supersede(ctx context.Context, oldClaimID uuid.UUID, decisionTime time.Time, a belief.Assertion, rev belief.Revision, events []enrichment.GraphSyncEvent) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		if err := insertAssertion(ctx, tx, a); err != nil {
			return err
		}
		// Close the old row IN PLACE on status/superseded_by/valid_until only — never
		// its content (§4.1). The WHERE status='active' guard makes a re-drive a no-op.
		if _, err := tx.Exec(ctx, `
			UPDATE assertions
			SET status = 'superseded', superseded_by_claim_id = $2::uuid, valid_until = $3
			WHERE claim_id = $1::uuid AND status = 'active'`,
			oldClaimID.String(), a.ClaimID.String(), decisionTime); err != nil {
			return fmt.Errorf("close superseded assertion: %w", err)
		}
		if err := insertRevision(ctx, tx, rev); err != nil {
			return err
		}
		return s.emit(ctx, tx, a, events)
	})
}

// emit writes the outbox events (if any), backed by a bookkeeping 'revision' job
// anchored at the new assertion's source record (§5.2a).
func (s *Store) emit(ctx context.Context, tx pgx.Tx, a belief.Assertion, events []enrichment.GraphSyncEvent) error {
	if len(events) == 0 {
		return nil
	}
	jobID, err := pgoutbox.EnsureJob(ctx, tx, a.Source, a.ParticipantID, enrichment.JobRevision, beliefModelVersion)
	if err != nil {
		return err
	}
	return pgoutbox.InsertEvents(ctx, tx, jobID, a.Source, a.ParticipantID, events)
}

// CompleteBelief implements belief.Store: flip belief_status=done for a record once
// all its claims are written. Idempotent; the single owner of the column. A missing
// processing_state row is an error (not a silent no-op) — it means InitProcessing was
// skipped or the anchor key is wrong, which would otherwise strand the record pending.
func (s *Store) CompleteBelief(ctx context.Context, sourceAnchor memory.Anchor) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE processing_state
		SET belief_status = 'done', updated_at = now()
		WHERE timeline_record_id = $1 AND ts_micros = $2`,
		sourceAnchor.RecordID.String(), sourceAnchor.TSMicros)
	if err != nil {
		return fmt.Errorf("belief postgres complete: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("belief postgres complete: no processing_state row for anchor %s/%d", sourceAnchor.RecordID, sourceAnchor.TSMicros)
	}
	return nil
}

// ActiveBySubjectPredicate implements belief.Store: active assertions matching
// (participant, normalized subject, predicate) — the supersession-detection lookup.
// Subject/predicate are normalized in Go to mirror the mem adapter's matching (the
// MVP entity-resolution stand-in lives in belief.NormalizeSubject).
func (s *Store) ActiveBySubjectPredicate(ctx context.Context, participantID uuid.UUID, subject, predicate string) ([]belief.Assertion, error) {
	return s.queryAssertions(ctx, `
		SELECT `+assertionCols+` FROM assertions
		WHERE participant_id = $1::uuid AND status = 'active'
		  AND lower(btrim(subject)) = $2 AND lower(btrim(predicate)) = $3
		ORDER BY valid_from`,
		participantID.String(), belief.NormalizeSubject(subject), belief.NormalizeSubject(predicate))
}

// Current implements belief.Store: active assertions for (participant, subject).
func (s *Store) Current(ctx context.Context, participantID uuid.UUID, subject string) ([]belief.Assertion, error) {
	return s.queryAssertions(ctx, `
		SELECT `+assertionCols+` FROM assertions
		WHERE participant_id = $1::uuid AND status = 'active' AND lower(btrim(subject)) = $2
		ORDER BY valid_from`,
		participantID.String(), belief.NormalizeSubject(subject))
}

// AsOfValidTime implements belief.Store: assertions whose [valid_from, valid_until)
// contains t — historical as-of valid-time, read off the immutable rows (§7.3).
func (s *Store) AsOfValidTime(ctx context.Context, participantID uuid.UUID, subject string, t time.Time) ([]belief.Assertion, error) {
	return s.queryAssertions(ctx, `
		SELECT `+assertionCols+` FROM assertions
		WHERE participant_id = $1::uuid AND lower(btrim(subject)) = $2
		  AND valid_from <= $3 AND valid_until > $3
		ORDER BY valid_from`,
		participantID.String(), belief.NormalizeSubject(subject), t)
}

// AsKnownAt implements belief.Store: revisions with decision_time <= k, ordered by
// decision_time then id — bi-temporal as-known-at, reconstructed from the snapshots.
func (s *Store) AsKnownAt(ctx context.Context, participantID uuid.UUID, subject string, k time.Time) ([]belief.Revision, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+revisionCols+` FROM assertion_revisions
		WHERE participant_id = $1::uuid AND lower(btrim(subject)) = $2 AND decision_time <= $3
		ORDER BY decision_time, revision_id`,
		participantID.String(), belief.NormalizeSubject(subject), k)
	if err != nil {
		return nil, fmt.Errorf("belief postgres as-known-at: %w", err)
	}
	defer rows.Close()
	var out []belief.Revision
	for rows.Next() {
		r, err := scanRevision(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// HasActiveBySource implements belief.Store: whether any active assertion was extracted
// from the given source record.
func (s *Store) HasActiveBySource(ctx context.Context, source memory.Anchor) (bool, error) {
	var exists bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM assertions
			WHERE timeline_record_id = $1 AND status = 'active'
		)`, source.RecordID.String()).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("belief postgres has-active-by-source: %w", err)
	}
	return exists, nil
}

// --- inspection (test-only; not part of belief.Store) ---

// AssertionCount returns the number of assertion rows (for the contract suite).
func (s *Store) AssertionCount(ctx context.Context) (int, error) { return s.count(ctx, "assertions") }

// RevisionCount returns the number of revision rows (for the contract suite).
func (s *Store) RevisionCount(ctx context.Context) (int, error) {
	return s.count(ctx, "assertion_revisions")
}

func (s *Store) count(ctx context.Context, table string) (int, error) {
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM `+table).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// --- helpers ---

const assertionCols = `claim_id::text, timeline_record_id, ts_micros, participant_id::text, subject, predicate, object,
	COALESCE(confidence, 0), valid_from, valid_until, status, superseded_by_claim_id::text, created_at`

const revisionCols = `revision_id::text, claim_id::text, participant_id::text, subject, predicate, object,
	change_type, COALESCE(prior_status, ''), new_status, valid_from, valid_until, decision_time,
	evidence_record_id, evidence_ts_micros, COALESCE(confidence, 0), created_at`

func (s *Store) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("belief postgres begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after commit
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func insertAssertion(ctx context.Context, tx pgx.Tx, a belief.Assertion) error {
	var superseded any
	if a.SupersededByClaimID != nil {
		superseded = a.SupersededByClaimID.String()
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO assertions
			(claim_id, timeline_record_id, ts_micros, participant_id, subject, predicate, object,
			 confidence, valid_from, valid_until, status, superseded_by_claim_id, created_at)
		VALUES ($1::uuid, $2, $3, $4::uuid, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (claim_id) DO NOTHING`,
		a.ClaimID.String(), a.Source.RecordID.String(), a.Source.TSMicros, a.ParticipantID.String(),
		a.Subject, a.Predicate, a.Object, a.Confidence, a.ValidFrom, a.ValidUntil,
		string(a.Status), superseded, a.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert assertion: %w", err)
	}
	return nil
}

func insertRevision(ctx context.Context, tx pgx.Tx, r belief.Revision) error {
	var prior any
	if r.PriorStatus != "" {
		prior = string(r.PriorStatus)
	}
	_, err := tx.Exec(ctx, `
		INSERT INTO assertion_revisions
			(revision_id, claim_id, participant_id, subject, predicate, object, change_type,
			 prior_status, new_status, valid_from, valid_until, decision_time,
			 evidence_record_id, evidence_ts_micros, confidence, created_at)
		VALUES ($1::uuid, $2::uuid, $3::uuid, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
		ON CONFLICT (revision_id) DO NOTHING`,
		r.RevisionID.String(), r.ClaimID.String(), r.ParticipantID.String(), r.Subject, r.Predicate, r.Object,
		string(r.ChangeType), prior, string(r.NewStatus), r.ValidFrom, r.ValidUntil, r.DecisionTime,
		r.EvidenceAnchor.RecordID.String(), r.EvidenceAnchor.TSMicros, r.Confidence, r.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert revision: %w", err)
	}
	return nil
}

func (s *Store) queryAssertions(ctx context.Context, q string, args ...any) ([]belief.Assertion, error) {
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("belief postgres query assertions: %w", err)
	}
	defer rows.Close()
	var out []belief.Assertion
	for rows.Next() {
		a, err := scanAssertion(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func scanAssertion(row pgx.Row) (belief.Assertion, error) {
	var (
		idStr, ridStr, pidStr        string
		ts                           int64
		subject, predicate, object   string
		conf                         float64
		validFrom, validUntil, creat time.Time
		status                       string
		supersededBy                 *string
	)
	if err := row.Scan(&idStr, &ridStr, &ts, &pidStr, &subject, &predicate, &object,
		&conf, &validFrom, &validUntil, &status, &supersededBy, &creat); err != nil {
		return belief.Assertion{}, err
	}
	id, err := uuid.Parse(idStr)
	if err != nil {
		return belief.Assertion{}, fmt.Errorf("claim_id %q: %w", idStr, err)
	}
	rid, err := uuid.Parse(ridStr)
	if err != nil {
		return belief.Assertion{}, fmt.Errorf("timeline_record_id %q: %w", ridStr, err)
	}
	pid, err := uuid.Parse(pidStr)
	if err != nil {
		return belief.Assertion{}, fmt.Errorf("participant_id %q: %w", pidStr, err)
	}
	a := belief.Assertion{
		ClaimID:       id,
		Source:        memory.Anchor{RecordID: rid, TSMicros: ts},
		ParticipantID: pid,
		Subject:       subject,
		Predicate:     predicate,
		Object:        object,
		Confidence:    conf,
		ValidFrom:     validFrom.UTC(),
		ValidUntil:    validUntil.UTC(),
		Status:        belief.Status(status),
		CreatedAt:     creat.UTC(),
	}
	if supersededBy != nil {
		sid, err := uuid.Parse(*supersededBy)
		if err != nil {
			return belief.Assertion{}, fmt.Errorf("superseded_by_claim_id %q: %w", *supersededBy, err)
		}
		a.SupersededByClaimID = &sid
	}
	return a, nil
}

func scanRevision(row pgx.Row) (belief.Revision, error) {
	var (
		idStr, claimStr, pidStr                  string
		subject, predicate, object               string
		changeType, priorStatus, newStatus       string
		validFrom, validUntil, decision, created time.Time
		evidenceID                               string
		evidenceTS                               int64
		conf                                     float64
	)
	if err := row.Scan(&idStr, &claimStr, &pidStr, &subject, &predicate, &object,
		&changeType, &priorStatus, &newStatus, &validFrom, &validUntil, &decision,
		&evidenceID, &evidenceTS, &conf, &created); err != nil {
		return belief.Revision{}, err
	}
	id, err := uuid.Parse(idStr)
	if err != nil {
		return belief.Revision{}, fmt.Errorf("revision_id %q: %w", idStr, err)
	}
	claim, err := uuid.Parse(claimStr)
	if err != nil {
		return belief.Revision{}, fmt.Errorf("claim_id %q: %w", claimStr, err)
	}
	pid, err := uuid.Parse(pidStr)
	if err != nil {
		return belief.Revision{}, fmt.Errorf("participant_id %q: %w", pidStr, err)
	}
	evID, err := uuid.Parse(evidenceID)
	if err != nil {
		return belief.Revision{}, fmt.Errorf("evidence_record_id %q: %w", evidenceID, err)
	}
	return belief.Revision{
		RevisionID:     id,
		ClaimID:        claim,
		ParticipantID:  pid,
		Subject:        subject,
		Predicate:      predicate,
		Object:         object,
		ChangeType:     belief.ChangeType(changeType),
		PriorStatus:    belief.Status(priorStatus),
		NewStatus:      belief.Status(newStatus),
		ValidFrom:      validFrom.UTC(),
		ValidUntil:     validUntil.UTC(),
		DecisionTime:   decision.UTC(),
		EvidenceAnchor: memory.Anchor{RecordID: evID, TSMicros: evidenceTS},
		Confidence:     conf,
		CreatedAt:      created.UTC(),
	}, nil
}
