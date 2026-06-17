package sqlledger

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// InsertPlaceholders is the $1..$14 placeholder list matching Columns / InsertArgs.
const InsertPlaceholders = "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14"

// InsertArgs returns the bind arguments for an INSERT, in Columns order.
// Identifiers are stored as text so the schema is uniform across engines (QuestDB
// lacks a native UUID story in older versions); nullable fields become NULL.
func InsertArgs(r *memory.TimelineRecord) []any {
	return []any{
		r.RecordID.String(),
		r.TimestampStart.UTC(),
		nullTime(r.TimestampEnd),
		r.ParticipantID.String(),
		r.ConversationID.String(),
		nullUUID(r.TurnID),
		nullUUIDPtr(r.EpisodeID),
		string(r.RecordType),
		nullStr(r.Role),
		nullStr(r.Content),
		nullStr(r.Summary),
		nullBytes(r.Metadata),
		nullStr(r.IdempotencyKey),
		r.CreatedAt.UTC(),
	}
}

// AnchorFromText builds an Anchor from a text record id and a timestamp.
func AnchorFromText(idStr string, ts time.Time) (memory.Anchor, error) {
	id, err := uuid.Parse(idStr)
	if err != nil {
		return memory.Anchor{}, fmt.Errorf("anchor record_id %q: %w", idStr, err)
	}
	return memory.NewAnchor(id, ts), nil
}

// ScanRecord scans one row selected with Columns into a TimelineRecord.
func ScanRecord(row pgx.Row) (*memory.TimelineRecord, error) {
	var (
		idStr, partStr, convStr, recType string
		turnStr, epiStr                  *string
		role, content, summary, meta     *string
		idemKey                          *string
		ts, createdAt                    time.Time
		tsEnd                            *time.Time
	)
	if err := row.Scan(
		&idStr, &ts, &tsEnd, &partStr, &convStr, &turnStr, &epiStr,
		&recType, &role, &content, &summary, &meta, &idemKey, &createdAt,
	); err != nil {
		return nil, err
	}

	id, err := uuid.Parse(idStr)
	if err != nil {
		return nil, fmt.Errorf("scan record_id %q: %w", idStr, err)
	}
	part, err := uuid.Parse(partStr)
	if err != nil {
		return nil, fmt.Errorf("scan participant_id %q: %w", partStr, err)
	}
	conv, err := uuid.Parse(convStr)
	if err != nil {
		return nil, fmt.Errorf("scan conversation_id %q: %w", convStr, err)
	}

	rec := &memory.TimelineRecord{
		RecordID:       id,
		TimestampStart: ts.UTC().Truncate(time.Microsecond),
		ParticipantID:  part,
		ConversationID: conv,
		RecordType:     memory.RecordType(recType),
		Role:           deref(role),
		Content:        deref(content),
		Summary:        deref(summary),
		IdempotencyKey: deref(idemKey),
		CreatedAt:      createdAt.UTC(),
	}
	if tsEnd != nil {
		te := tsEnd.UTC()
		rec.TimestampEnd = &te
	}
	if turnStr != nil && *turnStr != "" {
		tid, err := uuid.Parse(*turnStr)
		if err != nil {
			return nil, fmt.Errorf("scan turn_id %q: %w", *turnStr, err)
		}
		rec.TurnID = tid
	}
	if epiStr != nil && *epiStr != "" {
		eid, err := uuid.Parse(*epiStr)
		if err != nil {
			return nil, fmt.Errorf("scan episode_id %q: %w", *epiStr, err)
		}
		rec.EpisodeID = &eid
	}
	if meta != nil && *meta != "" {
		rec.Metadata = []byte(*meta)
	}
	return rec, nil
}

func nullTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UTC()
}

func nullUUID(u uuid.UUID) any {
	if u == uuid.Nil {
		return nil
	}
	return u.String()
}

func nullUUIDPtr(u *uuid.UUID) any {
	if u == nil {
		return nil
	}
	return u.String()
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return string(b)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
