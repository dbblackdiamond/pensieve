// Package postgres is the Postgres episode.Store adapter (part of the
// MetadataStore). Its schema is provisioned by the shared golang-migrate set
// (002_episodes_semantic), not bootstrapped here. It never SQL-joins the ledger.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/episode"
)

// Store implements episode.Store over a pgx pool.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Postgres-backed EpisodeStore.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

const selectCols = `episode_id::text, participant_id::text, conversation_id::text,
	start_time, end_time, last_activity, start_record_id::text, end_record_id::text,
	topic_summary, status, created_at, updated_at`

// Create implements episode.Store.
func (s *Store) Create(ctx context.Context, e *episode.Episode) error {
	if e.EpisodeID == uuid.Nil {
		return fmt.Errorf("episode postgres: episode_id required")
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO episodes
			(episode_id, participant_id, conversation_id, start_time, end_time, last_activity,
			 start_record_id, end_record_id, topic_summary, status, created_at, updated_at)
		VALUES ($1::uuid, $2::uuid, $3::uuid, $4, $5, $6, $7::uuid, $8::uuid, $9, $10, $11, $12)`,
		e.EpisodeID.String(), e.ParticipantID.String(), e.ConversationID.String(),
		e.StartTime, e.EndTime, e.LastActivity,
		uuidPtr(e.StartRecordID), uuidPtr(e.EndRecordID), e.TopicSummary, string(e.Status),
		e.CreatedAt, e.UpdatedAt)
	if err != nil {
		return fmt.Errorf("episode postgres create: %w", err)
	}
	return nil
}

// Update implements episode.Store.
func (s *Store) Update(ctx context.Context, e *episode.Episode) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE episodes SET
			end_time = $2, last_activity = $3, end_record_id = $4::uuid,
			topic_summary = $5, status = $6, updated_at = $7
		WHERE episode_id = $1::uuid`,
		e.EpisodeID.String(), e.EndTime, e.LastActivity, uuidPtr(e.EndRecordID),
		e.TopicSummary, string(e.Status), e.UpdatedAt)
	if err != nil {
		return fmt.Errorf("episode postgres update: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("episode postgres update: %s not found", e.EpisodeID)
	}
	return nil
}

// OpenEpisode implements episode.Store.
func (s *Store) OpenEpisode(ctx context.Context, participantID, conversationID uuid.UUID) (*episode.Episode, bool, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT `+selectCols+`
		FROM episodes
		WHERE participant_id = $1::uuid AND conversation_id = $2::uuid AND status = 'open'
		ORDER BY start_time DESC
		LIMIT 1`,
		participantID.String(), conversationID.String())
	return scanOne(row)
}

// Member implements episode.Store (the §6.1 predicate, conversation-scoped,
// half-open).
func (s *Store) Member(ctx context.Context, participantID, conversationID uuid.UUID, ts time.Time) (*episode.Episode, bool, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT `+selectCols+`
		FROM episodes
		WHERE participant_id = $1::uuid AND conversation_id = $2::uuid
		  AND start_time <= $3 AND $3 < end_time
		ORDER BY start_time DESC
		LIMIT 1`,
		participantID.String(), conversationID.String(), ts)
	return scanOne(row)
}

// Get implements episode.Store.
func (s *Store) Get(ctx context.Context, episodeID uuid.UUID) (*episode.Episode, bool, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+selectCols+` FROM episodes WHERE episode_id = $1::uuid`,
		episodeID.String())
	return scanOne(row)
}

// CloseIdle implements episode.Store: close open episodes idle before `before`,
// collapsing end_time to an exclusive bound just past last_activity.
func (s *Store) CloseIdle(ctx context.Context, before time.Time) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE episodes
		SET end_time = last_activity + interval '1 microsecond',
		    status = 'closed', updated_at = now()
		WHERE status = 'open' AND last_activity < $1`, before)
	if err != nil {
		return 0, fmt.Errorf("episode postgres close idle: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// MoveBoundary implements episode.Store: a pure episodes UPDATE of the span (start/end +
// record ids), plus the correction audit columns. No ledger mutation, no projection
// backfill — raw-turn membership is derived (contract §3.5).
func (s *Store) MoveBoundary(ctx context.Context, episodeID uuid.UUID, b episode.Boundary, at time.Time) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE episodes SET
			start_time = $2, end_time = $3, start_record_id = $4::uuid, end_record_id = $5::uuid,
			corrected_at = $6, correction_count = correction_count + 1, updated_at = $6
		WHERE episode_id = $1::uuid`,
		episodeID.String(), b.StartTime, b.EndTime, uuidPtr(b.StartRecordID), uuidPtr(b.EndRecordID), at.UTC())
	if err != nil {
		return fmt.Errorf("episode postgres move boundary: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("episode postgres move boundary: %s not found", episodeID)
	}
	return nil
}

// ListConsolidatable implements episode.Store: closed episodes plus open episodes idle
// before idleBefore, most-recently-updated first.
func (s *Store) ListConsolidatable(ctx context.Context, idleBefore time.Time, limit int) ([]episode.Episode, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+selectCols+`
		FROM episodes
		WHERE status = 'closed' OR (status = 'open' AND last_activity < $1)
		ORDER BY updated_at DESC, episode_id
		LIMIT $2`, idleBefore, limit)
	if err != nil {
		return nil, fmt.Errorf("episode postgres list consolidatable: %w", err)
	}
	defer rows.Close()
	var out []episode.Episode
	for rows.Next() {
		e, ok, err := scanOne(rows)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, *e)
		}
	}
	return out, rows.Err()
}

func scanOne(row pgx.Row) (*episode.Episode, bool, error) {
	var (
		e                 episode.Episode
		idStr, pStr, cStr string
		startRec, endRec  *string
		topic             *string
		status            string
	)
	err := row.Scan(&idStr, &pStr, &cStr, &e.StartTime, &e.EndTime, &e.LastActivity,
		&startRec, &endRec, &topic, &status, &e.CreatedAt, &e.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("episode postgres scan: %w", err)
	}
	if e.EpisodeID, err = uuid.Parse(idStr); err != nil {
		return nil, false, err
	}
	if e.ParticipantID, err = uuid.Parse(pStr); err != nil {
		return nil, false, err
	}
	if e.ConversationID, err = uuid.Parse(cStr); err != nil {
		return nil, false, err
	}
	if e.StartRecordID, err = parseUUIDPtr(startRec); err != nil {
		return nil, false, err
	}
	if e.EndRecordID, err = parseUUIDPtr(endRec); err != nil {
		return nil, false, err
	}
	if topic != nil {
		e.TopicSummary = *topic
	}
	e.Status = episode.Status(status)
	e.StartTime = e.StartTime.UTC()
	e.EndTime = e.EndTime.UTC()
	e.LastActivity = e.LastActivity.UTC()
	e.CreatedAt = e.CreatedAt.UTC()
	e.UpdatedAt = e.UpdatedAt.UTC()
	return &e, true, nil
}

// uuidPtr renders an optional UUID as a nullable text param (cast to uuid in SQL).
func uuidPtr(id *uuid.UUID) *string {
	if id == nil {
		return nil
	}
	s := id.String()
	return &s
}

func parseUUIDPtr(s *string) (*uuid.UUID, error) {
	if s == nil {
		return nil, nil
	}
	id, err := uuid.Parse(*s)
	if err != nil {
		return nil, err
	}
	return &id, nil
}
