package consolidated

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// reassignPayload is the episode_reassigned audit record's metadata (spec §5.5).
type reassignPayload struct {
	RecordID    string `json:"record_id"`
	OldEpisode  string `json:"old_episode_id"`
	NewEpisode  string `json:"new_episode_id"` // empty if the record now belongs to no episode
	CorrectedAt int64  `json:"corrected_at_micros"`
}

// MoveBoundary applies a retrospective boundary MOVE (spec §5.5, §13/B3) WITHOUT ever
// mutating the ledger:
//  1. a pure episodes UPDATE of the span (membership for raw turns is then derived — no
//     projection backfill);
//  2. for each SYNTHETIC record that physically carries this episode's write-once
//     episode_id but, after the move, falls OUTSIDE the new span, an append-only
//     episode_reassigned audit record (read-time derivation consults these, §5.5);
//  3. re-consolidation (a fresh generation supersedes the prior — driven by the changed
//     content signature).
//
// It is a MOVE (same episode_id), never a merge/split (which mints new ids — out of scope,
// §5.5). Synthetic record types: causal_link_created, episode_summary,
// consolidated_memory_created (raw_turn membership is derived, never stamped, so it needs
// no audit).
func (d *Daemon) MoveBoundary(ctx context.Context, episodeID uuid.UUID, b episode.Boundary) error {
	ep, ok, err := d.episodes.Get(ctx, episodeID)
	if err != nil {
		return fmt.Errorf("get episode: %w", err)
	}
	if !ok {
		return fmt.Errorf("move boundary: episode %s not found", episodeID)
	}
	oldStart, oldEnd := ep.StartTime, ep.EndTime
	at := d.clock().UTC()

	// 1. Pure episodes update — no ledger mutation.
	if err := d.episodes.MoveBoundary(ctx, episodeID, b, at); err != nil {
		return fmt.Errorf("move boundary update: %w", err)
	}

	// 2. Audit synthetic records that left the span. Scan the union of old and new spans.
	from, to := minTime(oldStart, b.StartTime), maxTime(oldEnd, b.EndTime)
	recs, err := d.timeline.Replay(ctx, ep.ParticipantID, ep.ConversationID, from, to)
	if err != nil {
		return fmt.Errorf("replay for reassignment: %w", err)
	}
	for _, rec := range recs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !isSynthetic(rec.RecordType) || rec.EpisodeID == nil || *rec.EpisodeID != episodeID {
			continue
		}
		// Still inside the new span? No reassignment needed.
		if !rec.TimestampStart.Before(b.StartTime) && rec.TimestampStart.Before(b.EndTime) {
			continue
		}
		if err := d.appendReassignment(ctx, rec, episodeID, at); err != nil {
			return err
		}
	}

	// 3. Re-consolidate (the changed signature yields a fresh generation).
	return d.ConsolidateEpisode(ctx, episodeID)
}

// appendReassignment appends the append-only episode_reassigned audit record for a
// synthetic record that left its stamped episode. The new episode is derived at write time
// (best-effort), but read-time derivation re-derives, so a later move stays correct.
func (d *Daemon) appendReassignment(ctx context.Context, rec *memory.TimelineRecord, oldEpisode uuid.UUID, at time.Time) error {
	newEpisode := ""
	if ep, ok, err := d.episodes.Member(ctx, rec.ParticipantID, rec.ConversationID, rec.TimestampStart); err != nil {
		return fmt.Errorf("derive new episode: %w", err)
	} else if ok && ep.EpisodeID != oldEpisode {
		newEpisode = ep.EpisodeID.String()
	}
	meta, err := json.Marshal(reassignPayload{
		RecordID:    rec.RecordID.String(),
		OldEpisode:  oldEpisode.String(),
		NewEpisode:  newEpisode,
		CorrectedAt: at.UnixMicro(),
	})
	if err != nil {
		return fmt.Errorf("marshal reassign payload: %w", err)
	}
	audit := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: at,
		ParticipantID:  rec.ParticipantID,
		ConversationID: rec.ConversationID,
		RecordType:     memory.RecordTypeEpisodeReassigned,
		Content:        "episode_reassigned " + rec.RecordID.String(),
		Metadata:       meta,
		IdempotencyKey: reassignKey(rec.RecordID, oldEpisode, newEpisode),
		CreatedAt:      at,
	}
	if _, err := d.timeline.Append(ctx, audit); err != nil {
		return fmt.Errorf("append episode_reassigned: %w", err)
	}
	return nil
}

// isSynthetic reports whether a record type carries a write-once episode_id (so a boundary
// move must audit it) rather than deriving membership.
func isSynthetic(rt memory.RecordType) bool {
	switch rt {
	case memory.RecordTypeCausalLink, memory.RecordTypeEpisodeSummary, memory.RecordTypeConsolidatedMemory:
		return true
	default:
		return false
	}
}

func reassignKey(recordID, oldEpisode uuid.UUID, newEpisode string) string {
	return "episode-reassigned:" + recordID.String() + ":" + oldEpisode.String() + ":" + newEpisode
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
