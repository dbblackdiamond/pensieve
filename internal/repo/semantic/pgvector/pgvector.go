// Package pgvector is the pgvector semantic.Store adapter — the MVP default
// semantic backend, co-located in the Postgres companion DB (contract §8). It
// stores the Anchor natively and ranks by cosine distance. The embedding column is
// dimensionless, so search is exact KNN (correct, not ANN-accelerated); an ANN
// index is the scale-out follow-on. Schema comes from migration 002, not bootstrapped here.
package pgvector

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/semantic"
)

// Store implements semantic.Store over a pgvector-enabled Postgres pool.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a pgvector-backed SemanticStore.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Upsert implements semantic.Store: insert or replace keyed by the Anchor.
func (s *Store) Upsert(ctx context.Context, v semantic.MemoryVector) error {
	if len(v.Embedding) == 0 {
		return fmt.Errorf("pgvector: empty embedding")
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO semantic_vectors
			(timeline_record_id, ts_micros, participant_id, conversation_id, record_type,
			 embedding, embedding_model_version, content, summary, topics)
		VALUES ($1::uuid, $2, $3::uuid, $4::uuid, $5, $6::vector, $7, $8, $9, $10)
		ON CONFLICT (timeline_record_id, ts_micros) DO UPDATE SET
			participant_id = EXCLUDED.participant_id,
			conversation_id = EXCLUDED.conversation_id,
			record_type = EXCLUDED.record_type,
			embedding = EXCLUDED.embedding,
			embedding_model_version = EXCLUDED.embedding_model_version,
			content = EXCLUDED.content,
			summary = EXCLUDED.summary,
			topics = EXCLUDED.topics`,
		v.Anchor.RecordID.String(), v.Anchor.TSMicros, v.ParticipantID.String(),
		v.ConversationID.String(), string(v.RecordType), vectorLiteral(v.Embedding),
		v.ModelVersion, v.Content, v.Summary, v.Topics)
	if err != nil {
		return fmt.Errorf("pgvector upsert: %w", err)
	}
	return nil
}

// Search implements semantic.Store: participant-scoped exact KNN by cosine
// distance. Similarity is reported as 1 - distance (so higher is more similar).
func (s *Store) Search(ctx context.Context, participantID uuid.UUID, query []float32, k int, opts semantic.SearchOpts) ([]semantic.SemanticHit, error) {
	if k <= 0 || len(query) == 0 {
		return nil, nil
	}
	q := query // captured for the cosine expression and the ORDER BY
	lit := vectorLiteral(q)

	var b strings.Builder
	args := []any{participantID.String(), lit, k}
	b.WriteString(`
		SELECT timeline_record_id::text, ts_micros, conversation_id::text, record_type,
		       embedding_model_version, 1 - (embedding <=> $2::vector) AS score
		FROM semantic_vectors
		WHERE participant_id = $1::uuid`)
	if opts.ConversationID != nil {
		args = append(args, opts.ConversationID.String())
		fmt.Fprintf(&b, " AND conversation_id = $%d::uuid", len(args))
	}
	if len(opts.RecordTypes) > 0 {
		args = append(args, recordTypeStrings(opts.RecordTypes))
		fmt.Fprintf(&b, " AND record_type = ANY($%d)", len(args))
	}
	// ORDER BY the same distance expression (ascending distance = descending sim).
	b.WriteString(" ORDER BY embedding <=> $2::vector LIMIT $3")

	rows, err := s.pool.Query(ctx, b.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("pgvector search: %w", err)
	}
	defer rows.Close()

	var hits []semantic.SemanticHit
	for rows.Next() {
		var (
			idStr, convStr, rt, model string
			micros                    int64
			score                     float64
		)
		if err := rows.Scan(&idStr, &micros, &convStr, &rt, &model, &score); err != nil {
			return nil, fmt.Errorf("pgvector scan: %w", err)
		}
		id, err := uuid.Parse(idStr)
		if err != nil {
			return nil, err
		}
		conv, err := uuid.Parse(convStr)
		if err != nil {
			return nil, err
		}
		hits = append(hits, semantic.SemanticHit{
			Anchor:         memory.Anchor{RecordID: id, TSMicros: micros},
			ParticipantID:  participantID,
			ConversationID: conv,
			RecordType:     memory.RecordType(rt),
			ModelVersion:   model,
			Score:          float32(score),
		})
	}
	return hits, rows.Err()
}

// vectorLiteral renders a float slice as a pgvector text literal: "[v1,v2,...]".
func vectorLiteral(v []float32) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, x := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(x), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}

func recordTypeStrings(ts []memory.RecordType) []string {
	out := make([]string, len(ts))
	for i, t := range ts {
		out[i] = string(t)
	}
	return out
}
