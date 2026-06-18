// Package episoded is the async episode-boundary-detection daemon (design §8). It
// consumes enrichment tasks as consumer group "episoded" and runs a rules-first
// STREAMING detector: conversation start, temporal gap, and explicit topic-switch
// markers are boundaries; everything within the idle window extends the current
// episode. Boundaries are PROVISIONAL — retrospective correction is Phase 5.
//
// All conversation state lives in the EpisodeStore (the current open episode), so
// the daemon holds no in-memory session state and a re-consumed task is idempotent
// against processing_state.episode_status. Membership for raw turns is DERIVED
// (contract §6.1); the episode_start/episode_end markers this daemon writes carry
// an explicit, write-once episode_id (contract §6.2).
package episoded

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
)

// ConsumerGroup is the consumer-group name episoded reads under.
const ConsumerGroup = "episoded"

// DefaultIdleTimeout is the inactivity threshold that both opens a new episode on
// a temporal gap and makes an open episode soft-closable (plan §6 decision #1).
const DefaultIdleTimeout = 30 * time.Minute

// Consumer pulls enrichment tasks (fan-out group).
type Consumer interface {
	Consume(ctx context.Context, group string, max int) ([]queue.EnrichmentTask, error)
}

// Resolver resolves anchors to records (subset of timeline.Store).
type Resolver interface {
	Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error)
}

// Ledger appends episode boundary markers (subset of timeline.Store).
type Ledger interface {
	Append(ctx context.Context, rec *memory.TimelineRecord) (memory.Anchor, error)
}

// EpisodeStore is the episode index (subset of episode.Store).
type EpisodeStore interface {
	Create(ctx context.Context, e *episode.Episode) error
	Update(ctx context.Context, e *episode.Episode) error
	OpenEpisode(ctx context.Context, participantID, conversationID uuid.UUID) (*episode.Episode, bool, error)
	CloseIdle(ctx context.Context, before time.Time) (int, error)
}

// Processing reads/writes the episode stage status (subset of meta.Store).
type Processing interface {
	GetProcessingState(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]meta.ProcessingState, error)
	SetStageStatus(ctx context.Context, anchor memory.Anchor, stage meta.Stage, status meta.StageStatus, errMsg string) error
}

// BoundaryDetector decides whether a turn's text explicitly signals a topic
// switch (rules impl for local; LLM optional for dev).
type BoundaryDetector interface {
	IsExplicitBoundary(content string) bool
}

// Config wires the daemon's collaborators.
type Config struct {
	Consumer    Consumer
	Resolver    Resolver
	Ledger      Ledger
	Episodes    EpisodeStore
	Proc        Processing
	Detector    BoundaryDetector
	IdleTimeout time.Duration // defaults to DefaultIdleTimeout
	BatchSize   int           // defaults to 32
	Clock       func() time.Time
}

// Daemon is the episode-detection daemon.
type Daemon struct {
	consumer    Consumer
	resolver    Resolver
	ledger      Ledger
	episodes    EpisodeStore
	proc        Processing
	detector    BoundaryDetector
	idleTimeout time.Duration
	batch       int
	clock       func() time.Time
}

// New builds the episode daemon.
func New(cfg Config) *Daemon {
	idle := cfg.IdleTimeout
	if idle <= 0 {
		idle = DefaultIdleTimeout
	}
	batch := cfg.BatchSize
	if batch <= 0 {
		batch = 32
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &Daemon{
		consumer:    cfg.Consumer,
		resolver:    cfg.Resolver,
		ledger:      cfg.Ledger,
		episodes:    cfg.Episodes,
		proc:        cfg.Proc,
		detector:    cfg.Detector,
		idleTimeout: idle,
		batch:       batch,
		clock:       clock,
	}
}

// Run consumes and processes batches until ctx is cancelled, sweeping idle open
// episodes on a ticker. A cancelled context is a clean stop (returns nil).
func (d *Daemon) Run(ctx context.Context) error {
	go d.runSweeper(ctx)
	for {
		batch, err := d.consumer.Consume(ctx, ConsumerGroup, d.batch)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			return fmt.Errorf("episoded consume: %w", err)
		}
		if err := d.ProcessBatch(ctx, batch); err != nil {
			return err
		}
	}
}

func (d *Daemon) runSweeper(ctx context.Context) {
	ticker := time.NewTicker(d.idleTimeout)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = d.SweepIdle(ctx)
		}
	}
}

// SweepIdle soft-closes open episodes idle beyond the timeout, returning the
// count. Exported so the soft-close watermark is testable without the ticker.
func (d *Daemon) SweepIdle(ctx context.Context) (int, error) {
	return d.episodes.CloseIdle(ctx, d.clock().UTC().Add(-d.idleTimeout))
}

// ProcessBatch runs the boundary policy over a batch. A per-task failure is
// recorded in processing_state.last_error and does not abort the batch; only a
// context error propagates. Exported so tests can drive a single batch.
func (d *Daemon) ProcessBatch(ctx context.Context, tasks []queue.EnrichmentTask) error {
	if len(tasks) == 0 {
		return nil
	}
	anchors := make([]memory.Anchor, len(tasks))
	for i, t := range tasks {
		anchors[i] = t.Anchor
	}
	states, err := d.proc.GetProcessingState(ctx, anchors)
	if err != nil {
		return fmt.Errorf("episoded get processing state: %w", err)
	}
	for _, t := range tasks {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if states[t.Anchor].EpisodeStatus == meta.StatusDone {
			continue // idempotent
		}
		if err := d.assign(ctx, t.Anchor); err != nil {
			_ = d.proc.SetStageStatus(ctx, t.Anchor, meta.StageEpisode, meta.StatusFailed, err.Error())
		}
	}
	return nil
}

func (d *Daemon) assign(ctx context.Context, anchor memory.Anchor) error {
	res, err := d.resolver.Resolve(ctx, []memory.Anchor{anchor})
	if err != nil {
		return fmt.Errorf("resolve: %w", err)
	}
	if len(res) == 0 {
		return fmt.Errorf("resolve returned no result for %s", anchor.RecordID)
	}
	if res[0].Kind != memory.ResolveFound {
		return fmt.Errorf("record %s not resolvable: %s", anchor.RecordID, res[0].Kind)
	}
	rec := res[0].Record
	// Only raw turns drive boundary detection; synthetic markers are skipped.
	if rec.RecordType != memory.RecordTypeRawTurn {
		return d.proc.SetStageStatus(ctx, anchor, meta.StageEpisode, meta.StatusDone, "")
	}

	open, ok, err := d.episodes.OpenEpisode(ctx, rec.ParticipantID, rec.ConversationID)
	if err != nil {
		return fmt.Errorf("open episode lookup: %w", err)
	}

	switch {
	case !ok:
		// Conversation start (or resume after a closed episode): open a new one.
		if err := d.openEpisode(ctx, rec); err != nil {
			return err
		}
	case d.isBoundary(open, rec):
		if err := d.closeEpisode(ctx, open); err != nil {
			return err
		}
		if err := d.openEpisode(ctx, rec); err != nil {
			return err
		}
	default:
		if err := d.extendEpisode(ctx, open, rec); err != nil {
			return err
		}
	}
	return d.proc.SetStageStatus(ctx, anchor, meta.StageEpisode, meta.StatusDone, "")
}

// isBoundary applies the rules-first policy: a temporal gap beyond the idle
// timeout, or an explicit topic-switch marker, starts a new episode.
func (d *Daemon) isBoundary(open *episode.Episode, rec *memory.TimelineRecord) bool {
	if rec.TimestampStart.Sub(open.LastActivity) > d.idleTimeout {
		return true
	}
	if d.detector != nil && d.detector.IsExplicitBoundary(rec.Content) {
		return true
	}
	return false
}

func (d *Daemon) openEpisode(ctx context.Context, rec *memory.TimelineRecord) error {
	id := uuid.New()
	rid := rec.RecordID
	now := d.clock().UTC()
	e := &episode.Episode{
		EpisodeID:      id,
		ParticipantID:  rec.ParticipantID,
		ConversationID: rec.ConversationID,
		StartTime:      rec.TimestampStart,
		EndTime:        memory.MaxTime, // +∞ while open
		LastActivity:   rec.TimestampStart,
		StartRecordID:  &rid,
		EndRecordID:    &rid,
		Status:         episode.StatusOpen,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	// Episode row is the source of truth; create it before the advisory marker so
	// a marker-append failure leaves a valid open episode (retried as an extend).
	if err := d.episodes.Create(ctx, e); err != nil {
		return fmt.Errorf("create episode: %w", err)
	}
	// episode_start marker: stamped at the start record's time, carrying the
	// write-once episode_id (contract §6.2).
	return d.appendMarker(ctx, rec, id, memory.RecordTypeEpisodeStart, rec.TimestampStart)
}

func (d *Daemon) extendEpisode(ctx context.Context, open *episode.Episode, rec *memory.TimelineRecord) error {
	rid := rec.RecordID
	open.LastActivity = rec.TimestampStart
	open.EndRecordID = &rid
	open.UpdatedAt = d.clock().UTC()
	if err := d.episodes.Update(ctx, open); err != nil {
		return fmt.Errorf("extend episode: %w", err)
	}
	return nil
}

func (d *Daemon) closeEpisode(ctx context.Context, open *episode.Episode) error {
	// Collapse +∞ to an EXCLUSIVE upper bound just past the last activity, so the
	// half-open membership predicate (start <= ts < end) still includes the last
	// turn (whose ts == last_activity).
	open.EndTime = open.LastActivity.Add(time.Microsecond)
	open.Status = episode.StatusClosed
	open.UpdatedAt = d.clock().UTC()
	if err := d.episodes.Update(ctx, open); err != nil {
		return fmt.Errorf("close episode: %w", err)
	}
	// Partial-failure note: if the marker append below fails, the episode row is
	// already correctly closed; the task is retried, OpenEpisode then returns none,
	// and the triggering record correctly opens its (genuinely-needed) next episode.
	// No duplicate episode results — only this advisory episode_end marker is
	// dropped, which is acceptable (the episodes table is the source of truth).
	// episode_end marker, stamped at the closing activity, carrying the episode_id.
	endRec := &memory.TimelineRecord{
		ParticipantID:  open.ParticipantID,
		ConversationID: open.ConversationID,
		TimestampStart: open.LastActivity,
	}
	return d.appendMarker(ctx, endRec, open.EpisodeID, memory.RecordTypeEpisodeEnd, open.LastActivity)
}

// appendMarker writes a synthetic episode_start/episode_end timeline record with a
// write-once episode_id and a server-minted record id.
func (d *Daemon) appendMarker(ctx context.Context, ref *memory.TimelineRecord, episodeID uuid.UUID, rt memory.RecordType, ts time.Time) error {
	eid := episodeID
	now := d.clock().UTC()
	marker := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: ts,
		ParticipantID:  ref.ParticipantID,
		ConversationID: ref.ConversationID,
		EpisodeID:      &eid, // write-once, never backfilled (contract §6.2)
		RecordType:     rt,
		CreatedAt:      now,
	}
	if _, err := d.ledger.Append(ctx, marker); err != nil {
		return fmt.Errorf("append %s marker: %w", rt, err)
	}
	return nil
}
