// Package causald is the first-class causal-linking daemon (design §11). Unlike the
// forward per-item daemons (episoded/embedd/enrichd), it relates a LATER record to
// an EARLIER one, so processing a record means looking BACKWARD over a bounded
// window (the §3 "not a forward per-item daemon" tension).
//
// Two drivers share one idempotent path:
//   - Fast path (event-driven): consume group "causald", look back a bounded COUNT
//     window for explicit back-references / continuations, write links ledger-first.
//   - Cold path (time-driven Revisit): re-examine recent records over a bounded TIME
//     horizon so an out-of-order target (B referenced A before A was visible) is
//     linked once A lands. Re-drive is harmless: causal_link_id is deterministic, so
//     WriteLinks is ON CONFLICT idempotent.
//
// Idempotency/skip is via processing_state.causal_link_status (mirroring episoded's
// episode_status); the CausalStore writer owns that column. causal_link_created
// timeline records are appended LEDGER-FIRST (contract N1) with a deterministic
// IdempotencyKey. See docs/specs/2026-06-23-phase-4-causality-graph-belief.md §6.
package causald

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// ConsumerGroup is the consumer-group name causald reads under (fan-out).
const ConsumerGroup = "causald"

// Default tuning.
const (
	defaultWindow       = 20                 // fast-path backward COUNT window (records)
	defaultHorizon      = 7 * 24 * time.Hour // cold-path backward TIME horizon
	defaultColdInterval = 5 * time.Minute
	defaultBatch        = 32
)

// Consumer pulls enrichment tasks (fan-out group).
type Consumer interface {
	Consume(ctx context.Context, group string, max int) ([]queue.EnrichmentTask, error)
}

// Timeline is the subset of timeline.Store causald needs: resolve a record, scan a
// backward COUNT window, scan a participant TIME window (cold path), and append the
// causal_link_created marker.
type Timeline interface {
	Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error)
	RangeAround(ctx context.Context, anchor memory.Anchor, before, after int) ([]*memory.TimelineRecord, error)
	Window(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)
	Append(ctx context.Context, rec *memory.TimelineRecord) (memory.Anchor, error)
}

// EpisodeMember resolves a record's episode for the write-once episode_id stamped
// on the synthetic causal_link_created record (subset of episode.Store).
type EpisodeMember interface {
	Member(ctx context.Context, participantID, conversationID uuid.UUID, ts time.Time) (*episode.Episode, bool, error)
}

// Processing reads causal_link_status for the idempotent skip (subset of meta.Store).
type Processing interface {
	GetProcessingState(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]meta.ProcessingState, error)
	SetStageStatus(ctx context.Context, anchor memory.Anchor, stage meta.Stage, status meta.StageStatus, errMsg string) error
}

// Detector proposes causal links for a later record against a backward window.
type Detector interface {
	Version() string
	Detect(rec *memory.TimelineRecord, window []*memory.TimelineRecord) []causal.Detection
}

// Config wires the daemon's collaborators and tuning knobs.
type Config struct {
	Consumer Consumer
	Timeline Timeline
	Episodes EpisodeMember
	Store    causal.Store
	Proc     Processing
	Detector Detector

	Window       int           // fast-path backward count window; default 20
	Horizon      time.Duration // cold-path backward time horizon; default 7d
	ColdInterval time.Duration // cold-path sweep cadence; default 5m
	BatchSize    int           // tasks per Consume; default 32
	Clock        func() time.Time
}

// Daemon is the causal-linking daemon.
type Daemon struct {
	consumer Consumer
	timeline Timeline
	episodes EpisodeMember
	store    causal.Store
	proc     Processing
	detector Detector

	window    int
	horizon   time.Duration
	coldEvery time.Duration
	batch     int
	clock     func() time.Time

	mu   sync.Mutex
	seen map[uuid.UUID]struct{} // participants observed (drives the cold-path sweep)

	// writeMu serializes detectAndWrite so the Has-check and the WriteLinks are
	// atomic within the process: the fast-path consume loop and the cold-path sweep
	// can both target the same record, and without this their interleaved
	// read-then-write would emit a duplicate outbox event. (In Postgres, the store's
	// transaction provides this atomicity; this guards the in-memory adapters.)
	writeMu sync.Mutex
}

// New builds the causal daemon, applying defaults.
func New(cfg Config) *Daemon {
	d := &Daemon{
		consumer:  cfg.Consumer,
		timeline:  cfg.Timeline,
		episodes:  cfg.Episodes,
		store:     cfg.Store,
		proc:      cfg.Proc,
		detector:  cfg.Detector,
		window:    cfg.Window,
		horizon:   cfg.Horizon,
		coldEvery: cfg.ColdInterval,
		batch:     cfg.BatchSize,
		clock:     cfg.Clock,
		seen:      make(map[uuid.UUID]struct{}),
	}
	if d.window <= 0 {
		d.window = defaultWindow
	}
	if d.horizon <= 0 {
		d.horizon = defaultHorizon
	}
	if d.coldEvery <= 0 {
		d.coldEvery = defaultColdInterval
	}
	if d.batch <= 0 {
		d.batch = defaultBatch
	}
	if d.clock == nil {
		d.clock = time.Now
	}
	return d
}

// Run drives the fast-path consume loop plus the cold-path revisit sweep until ctx
// is cancelled (a clean stop returns nil).
func (d *Daemon) Run(ctx context.Context) error {
	go d.coldLoop(ctx)
	for {
		batch, err := d.consumer.Consume(ctx, ConsumerGroup, d.batch)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}
			return fmt.Errorf("causald consume: %w", err)
		}
		if err := d.ProcessBatch(ctx, batch); err != nil {
			return err
		}
	}
}

// coldLoop periodically revisits each observed participant's recent window so
// out-of-order targets get linked once visible.
func (d *Daemon) coldLoop(ctx context.Context) {
	ticker := time.NewTicker(d.coldEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := d.clock().UTC()
			for _, pid := range d.observed() {
				if err := d.Revisit(ctx, pid, now.Add(-d.horizon), now); err != nil && ctx.Err() == nil {
					logging.Logger().Warn("causald cold revisit failed", "participant", pid, "error", err)
				}
			}
		}
	}
}

// ProcessBatch processes a batch of consumed tasks (fast path). Exported so tests
// can drive a single batch deterministically.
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
		return fmt.Errorf("causald get processing state: %w", err)
	}
	for _, t := range tasks {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if states[t.Anchor].CausalLinkStatus == meta.StatusDone {
			continue // idempotent skip
		}
		if err := d.process(ctx, t.Anchor); err != nil {
			_ = d.proc.SetStageStatus(ctx, t.Anchor, meta.StageCausal, meta.StatusFailed, err.Error())
		}
	}
	return nil
}

// process is the fast-path per-record path: resolve, look back a COUNT window,
// detect, and write links ledger-first.
func (d *Daemon) process(ctx context.Context, anchor memory.Anchor) error {
	res, err := d.timeline.Resolve(ctx, []memory.Anchor{anchor})
	if err != nil {
		return fmt.Errorf("resolve: %w", err)
	}
	if len(res) == 0 || res[0].Kind != memory.ResolveFound {
		return nil // not yet visible / tombstoned — leave pending for a later sweep
	}
	rec := res[0].Record
	if rec.RecordType != memory.RecordTypeRawTurn {
		// Synthetic records are not causal sources; mark done so they don't linger pending.
		return d.proc.SetStageStatus(ctx, anchor, meta.StageCausal, meta.StatusDone, "")
	}
	d.observe(rec.ParticipantID) // cold-path roster

	window, err := d.timeline.RangeAround(ctx, anchor, d.window, 0)
	if err != nil {
		return fmt.Errorf("range around: %w", err)
	}
	return d.detectAndWrite(ctx, rec, excludeSelf(window, anchor))
}

// detectAndWrite runs the detector and persists any links (ledger-first), then marks
// the source record's causal stage done.
func (d *Daemon) detectAndWrite(ctx context.Context, rec *memory.TimelineRecord, window []*memory.TimelineRecord) error {
	// Serialize the Has-check + WriteLinks against a concurrent fast/cold pass for the
	// same record (see writeMu). Cheap: writes are quick and causald is low-throughput.
	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	detections := d.detector.Detect(rec, window)
	src := rec.Anchor()

	// Resolve the source record's episode once (§6.5); it stamps both the synthetic
	// record and the source endpoint of every event payload.
	srcEp, err := d.episodeOf(ctx, rec.ParticipantID, rec.ConversationID, rec.TimestampStart)
	if err != nil {
		return err
	}

	links := make([]causal.Link, 0, len(detections))
	events := make([]enrichment.GraphSyncEvent, 0, len(detections))
	now := d.clock().UTC()
	for _, det := range detections {
		tgt := det.Target.Anchor()
		if src.TSMicros < tgt.TSMicros {
			continue // direction invariant: source must be the LATER record (§6.2)
		}
		id := causal.DeterministicID(src, tgt, det.LinkType, d.detector.Version())
		// Skip links already written. Without this, a cold-path Revisit re-appends the
		// causal_link_created record (once the ledger dedup window slides) and re-emits
		// the outbox event every sweep, churning the graph and growing the outbox.
		exists, err := d.store.Has(ctx, id)
		if err != nil {
			return fmt.Errorf("link exists check: %w", err)
		}
		if exists {
			continue
		}
		// Ledger-first (§6.1): append the causal_link_created record before the
		// projection write, with a deterministic IdempotencyKey so a re-drive dedups.
		if err := d.appendMarker(ctx, rec, det, id, srcEp); err != nil {
			return err
		}
		links = append(links, causal.Link{
			CausalLinkID:  id,
			Source:        src,
			Target:        tgt,
			ParticipantID: rec.ParticipantID,
			LinkType:      det.LinkType,
			Confidence:    det.Confidence,
			Evidence:      det.Evidence,
			CreatedAt:     now,
		})
		// Resolve the target's episode too, so graphd anchors both endpoint nodes
		// without resolving anything itself (§5.2a).
		tgtEp, err := d.episodeOf(ctx, det.Target.ParticipantID, det.Target.ConversationID, det.Target.TimestampStart)
		if err != nil {
			return err
		}
		ev, err := causalEvent(rec, det, id, srcEp, tgtEp)
		if err != nil {
			return err
		}
		events = append(events, ev)
	}

	// WriteLinks is idempotent (ON CONFLICT) and flips causal_link_status=done in one
	// tx (postgres) — even for the zero-link case, which marks the record processed.
	return d.store.WriteLinks(ctx, src, links, events)
}

// appendMarker writes the synthetic causal_link_created record, stamped at the
// source record's time and carrying the source record's episode as its write-once
// episode_id (§6.5: a cross-episode link belongs to the source/triggering episode).
func (d *Daemon) appendMarker(ctx context.Context, rec *memory.TimelineRecord, det causal.Detection, linkID uuid.UUID, srcEp *uuid.UUID) error {
	mdata, err := markerMetadata(det, linkID)
	if err != nil {
		return err
	}
	marker := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: rec.TimestampStart,
		ParticipantID:  rec.ParticipantID,
		ConversationID: rec.ConversationID,
		EpisodeID:      srcEp, // write-once (contract §6.2, §6.5)
		RecordType:     memory.RecordTypeCausalLink,
		Content:        det.Evidence,
		Metadata:       mdata,
		IdempotencyKey: "causal:" + linkID.String(),
		CreatedAt:      d.clock().UTC(),
	}
	if _, err := d.timeline.Append(ctx, marker); err != nil {
		return fmt.Errorf("append causal_link_created: %w", err)
	}
	return nil
}

// episodeOf resolves a record's episode (best-effort; nil if none yet or no episode
// store wired). Used for the §5.2a payload and the write-once synthetic episode_id.
func (d *Daemon) episodeOf(ctx context.Context, participant, conversation uuid.UUID, ts time.Time) (*uuid.UUID, error) {
	if d.episodes == nil {
		return nil, nil
	}
	ep, ok, err := d.episodes.Member(ctx, participant, conversation, ts)
	if err != nil {
		return nil, fmt.Errorf("episode member: %w", err)
	}
	if !ok {
		return nil, nil
	}
	id := ep.EpisodeID
	return &id, nil
}

// Revisit re-examines a participant's records over [from, to) (the cold path), so an
// out-of-order target now visible gets linked. Idempotent: deterministic ids dedup.
// Exported so the cold path is testable without the ticker.
func (d *Daemon) Revisit(ctx context.Context, participantID uuid.UUID, from, to time.Time) error {
	recs, err := d.timeline.Window(ctx, participantID, from, to)
	if err != nil {
		return fmt.Errorf("cold window: %w", err)
	}
	for _, rec := range recs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if rec.RecordType != memory.RecordTypeRawTurn {
			continue
		}
		window, err := d.timeline.RangeAround(ctx, rec.Anchor(), d.window, 0)
		if err != nil {
			return fmt.Errorf("cold range around: %w", err)
		}
		if err := d.detectAndWrite(ctx, rec, excludeSelf(window, rec.Anchor())); err != nil {
			return err
		}
	}
	return nil
}

// Chain exposes the bounded, cycle-safe causal_chain_replay read path.
func (d *Daemon) Chain(ctx context.Context, seed memory.Anchor, opts causal.ChainOptions) ([]causal.Link, error) {
	return d.store.Chain(ctx, seed, opts)
}

func (d *Daemon) observe(pid uuid.UUID) {
	d.mu.Lock()
	d.seen[pid] = struct{}{}
	d.mu.Unlock()
}

func (d *Daemon) observed() []uuid.UUID {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]uuid.UUID, 0, len(d.seen))
	for p := range d.seen {
		out = append(out, p)
	}
	return out
}

// excludeSelf drops the anchored record from a RangeAround window (which includes
// it). It allocates a fresh slice rather than aliasing the input's backing array.
func excludeSelf(window []*memory.TimelineRecord, self memory.Anchor) []*memory.TimelineRecord {
	out := make([]*memory.TimelineRecord, 0, len(window))
	for _, r := range window {
		if r.RecordID == self.RecordID {
			continue
		}
		out = append(out, r)
	}
	return out
}

type causalMeta struct {
	LinkID       string `json:"causal_link_id"`
	LinkType     string `json:"link_type"`
	TargetID     string `json:"target_record_id"`
	TargetMicros int64  `json:"target_ts_micros"`
}

func markerMetadata(det causal.Detection, linkID uuid.UUID) ([]byte, error) {
	tgt := det.Target.Anchor()
	return json.Marshal(causalMeta{
		LinkID:       linkID.String(),
		LinkType:     string(det.LinkType),
		TargetID:     tgt.RecordID.String(),
		TargetMicros: tgt.TSMicros,
	})
}

// causalEvent builds the self-sufficient graph_sync outbox event for graphd (§5.2a):
// both endpoints' anchor-invariant fields (incl. episode_id), so graphd writes the
// edge without resolving anything.
func causalEvent(rec *memory.TimelineRecord, det causal.Detection, linkID uuid.UUID, srcEp, tgtEp *uuid.UUID) (enrichment.GraphSyncEvent, error) {
	tgt := det.Target
	payload := map[string]any{
		"causal_link_id": linkID.String(),
		"link_type":      string(det.LinkType),
		"confidence":     det.Confidence,
		"source":         endpointPayload(rec.RecordID, rec.Anchor().TSMicros, rec.ConversationID, rec.TurnID, srcEp),
		"target":         endpointPayload(tgt.RecordID, tgt.Anchor().TSMicros, tgt.ConversationID, tgt.TurnID, tgtEp),
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return enrichment.GraphSyncEvent{}, fmt.Errorf("marshal causal event: %w", err)
	}
	return enrichment.GraphSyncEvent{Type: enrichment.EventCausalLinkCreated, Payload: b}, nil
}

func endpointPayload(recordID uuid.UUID, tsMicros int64, conv, turn uuid.UUID, episode *uuid.UUID) map[string]any {
	p := map[string]any{
		"record_id":       recordID.String(),
		"ts_micros":       tsMicros,
		"conversation_id": conv.String(),
		"turn_id":         turn.String(),
	}
	if episode != nil {
		p["episode_id"] = episode.String()
	}
	return p
}
