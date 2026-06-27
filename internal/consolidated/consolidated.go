// Package consolidated's daemon is the episode-lease summarizer (design §15–§16). It
// polls for consolidatable episodes (closed or open-past the soft-close watermark),
// takes a per-episode lease, and — generation-monotonically, LLM-split-brain-free —
// writes an episode_summary ledger record + a consolidated_memories projection row.
//
// The four invariants that make consolidation safe over a MUTABLE, RECURRING,
// non-deterministically-summarized unit (spec §13 B1–B4):
//   - monotonic per-episode GENERATION ids (never a content hash) → a reverted content
//     state advances to a fresh id, never resurrecting a superseded row (B2);
//   - UPDATE-old-before-INSERT-new under the lease → the partial-unique index never sees
//     two active rows (B1);
//   - the ledger episode_summary record is the SOLE home of the narrative; the projection
//     points to it and reads it back, so a crash-retry can't split-brain (B4);
//   - status is EXCLUDED from the content signature → an open→closed flip with identical
//     content does not re-run the model (M8).
package consolidated

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/pkg/logging"
)

// Defaults.
const (
	defaultPoll      = 30 * time.Second
	defaultBatch     = 32
	defaultWatermark = 30 * time.Minute // soft-close idle watermark (reused from Phase 2 intent)
)

// EpisodeStore is the subset of episode.Store the daemon needs.
type EpisodeStore interface {
	ListConsolidatable(ctx context.Context, idleBefore time.Time, limit int) ([]episode.Episode, error)
	Get(ctx context.Context, episodeID uuid.UUID) (*episode.Episode, bool, error)
	Member(ctx context.Context, participantID, conversationID uuid.UUID, ts time.Time) (*episode.Episode, bool, error)
	MoveBoundary(ctx context.Context, episodeID uuid.UUID, b episode.Boundary, at time.Time) error
}

// Timeline is the subset of timeline.Store the daemon needs: replay members, append the
// summary/marker records (ledger-first), and resolve the appended summary back (B4).
type Timeline interface {
	Replay(ctx context.Context, participantID, conversationID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)
	Append(ctx context.Context, rec *memory.TimelineRecord) (memory.Anchor, error)
	Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error)
}

// Config wires the daemon's collaborators and tuning knobs.
type Config struct {
	Episodes   EpisodeStore
	Timeline   Timeline
	Store      Store
	Summarizer Summarizer
	Lease      Lease

	Watermark   time.Duration // soft-close idle watermark; default 30m
	Poll        time.Duration // poll cadence; default 30s
	BatchSize   int           // episodes per poll; default 32
	MediumAfter time.Duration // age past which retention_tier is 'medium'; default 7d
	OldAfter    time.Duration // age past which retention_tier is 'old'; default 30d
	Clock       func() time.Time
}

// Daemon is the consolidation daemon.
type Daemon struct {
	episodes   EpisodeStore
	timeline   Timeline
	store      Store
	summarizer Summarizer
	lease      Lease

	watermark   time.Duration
	poll        time.Duration
	batch       int
	mediumAfter time.Duration
	oldAfter    time.Duration
	clock       func() time.Time
}

// New builds the consolidation daemon, applying defaults.
func New(cfg Config) *Daemon {
	d := &Daemon{
		episodes:   cfg.Episodes,
		timeline:   cfg.Timeline,
		store:      cfg.Store,
		summarizer: cfg.Summarizer,
		lease:      cfg.Lease,
		watermark:   cfg.Watermark,
		poll:        cfg.Poll,
		batch:       cfg.BatchSize,
		mediumAfter: cfg.MediumAfter,
		oldAfter:    cfg.OldAfter,
		clock:       cfg.Clock,
	}
	if d.watermark <= 0 {
		d.watermark = defaultWatermark
	}
	if d.poll <= 0 {
		d.poll = defaultPoll
	}
	if d.batch <= 0 {
		d.batch = defaultBatch
	}
	if d.mediumAfter <= 0 {
		d.mediumAfter = defaultMediumAfter
	}
	if d.oldAfter <= 0 {
		d.oldAfter = defaultOldAfter
	}
	if d.clock == nil {
		d.clock = time.Now
	}
	if d.lease == nil {
		d.lease = NewMemLease()
	}
	return d
}

// Run polls for consolidatable episodes on a ticker until ctx is cancelled.
func (d *Daemon) Run(ctx context.Context) error {
	ticker := time.NewTicker(d.poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := d.ConsolidateDue(ctx); err != nil && ctx.Err() == nil {
				logging.Logger().Warn("consolidated poll failed", "error", err)
			}
		}
	}
}

// ConsolidateDue processes one batch of consolidatable episodes. Exported so tests can
// drive a single cycle deterministically.
func (d *Daemon) ConsolidateDue(ctx context.Context) error {
	idleBefore := d.clock().UTC().Add(-d.watermark)
	eps, err := d.episodes.ListConsolidatable(ctx, idleBefore, d.batch)
	if err != nil {
		return fmt.Errorf("list consolidatable: %w", err)
	}
	for _, ep := range eps {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := d.ConsolidateEpisode(ctx, ep.EpisodeID); err != nil && ctx.Err() == nil {
			logging.Logger().Warn("consolidate episode failed", "episode", ep.EpisodeID, "error", err)
		}
	}
	return nil
}

// ConsolidateEpisode consolidates one episode under its lease. It is idempotent and
// generation-monotonic: an unchanged episode is a cheap signature-match no-op; a changed
// one advances the generation and supersedes the prior consolidation. Exported so tests
// can drive a single episode deterministically.
func (d *Daemon) ConsolidateEpisode(ctx context.Context, episodeID uuid.UUID) error {
	release, ok, err := d.lease.Acquire(ctx, episodeID)
	if err != nil {
		return fmt.Errorf("lease: %w", err)
	}
	if !ok {
		return nil // another poller holds the episode; retry next cycle
	}
	defer release()

	// Re-read under the lease — the episode may have changed (re-opened, boundary moved).
	ep, ok, err := d.episodes.Get(ctx, episodeID)
	if err != nil {
		return fmt.Errorf("get episode: %w", err)
	}
	if !ok {
		return nil
	}
	// Soft-close gate (§5.1): consolidate only closed episodes or open episodes idle past
	// the watermark. An actively-accumulating open episode is not consolidated yet. Enforced
	// here (not just in ListConsolidatable) so every entry point honors it.
	if ep.Status == episode.StatusOpen && !ep.LastActivity.Before(d.clock().UTC().Add(-d.watermark)) {
		return nil
	}

	// Bounded upper edge: an open-past-watermark episode consolidates against the SAME
	// soft-close edge it will collapse to when formally closed (last_activity + 1µs, matching
	// CloseIdle), so the later open→closed flip leaves the signature unchanged — no re-run
	// for a pure status change (§13/M8).
	spanStart, spanEnd := consolidationSpan(ep)
	members, err := d.timeline.Replay(ctx, ep.ParticipantID, ep.ConversationID, spanStart, spanEnd)
	if err != nil {
		return fmt.Errorf("replay members: %w", err)
	}
	raw := rawTurns(members)
	sig := contentSignature(raw, spanStart, spanEnd)

	active, hasActive, err := d.store.ActiveForEpisode(ctx, episodeID)
	if err != nil {
		return fmt.Errorf("active for episode: %w", err)
	}
	if hasActive && active.ContentSignature == sig {
		return nil // unchanged content (status excluded, §13/M8) — cheap skip
	}

	gen := 1
	if hasActive {
		gen = active.Generation + 1
	}
	cmID := DeterministicID(episodeID, gen)

	// Summarize. On a re-drive we still run the model, but the canonical narrative + derived
	// fields are read back from the ledger record below, so a non-deterministic model can't
	// split-brain the projection (§3.2/B4).
	var prior *ConsolidatedMemory
	if hasActive {
		p := active
		prior = &p
	}
	sum, err := d.summarizer.Summarize(ctx, SummarizerInput{Episode: *ep, Records: raw, Prior: prior})
	if err != nil {
		return fmt.Errorf("summarize: %w", err)
	}

	// Append the episode_summary record LEDGER-FIRST and read it back. The record is the
	// SOLE home of the narrative + derived fields; the projection only points to it.
	canonical, summaryAnchor, err := d.appendSummary(ctx, ep, gen, sum)
	if err != nil {
		return err
	}
	if err := d.appendMarker(ctx, ep, gen, cmID, summaryAnchor); err != nil {
		return err
	}

	cm := ConsolidatedMemory{
		ConsolidatedMemoryID: cmID,
		EpisodeID:            episodeID,
		Generation:           gen,
		ParticipantID:        ep.ParticipantID,
		ConversationID:       ep.ConversationID,
		ContentSignature:     sig,
		SummaryAnchor:        summaryAnchor,
		Topics:               canonical.Topics,
		PivotalAnchors:       canonical.Pivotal,
		// retention_tier is an age-based RECOMMENDATION recomputed each consolidation (it is
		// a function of time, not of the model output, so it is not read back from the ledger;
		// the summarizer's tier in the ledger payload is intentionally unused here).
		RetentionTier: RetentionTierForAge(d.clock().UTC().Sub(spanEnd), d.mediumAfter, d.oldAfter),
		Status:        StatusActive, // self-documenting; the adapters also hardcode 'active' on write
		CreatedAt:     d.clock().UTC(),
	}
	ev, err := consolidationEvent(cm)
	if err != nil {
		return err
	}
	if err := d.store.WriteConsolidation(ctx, cm, []enrichment.GraphSyncEvent{ev}); err != nil {
		return fmt.Errorf("write consolidation: %w", err)
	}
	return nil
}

// summaryPayload is the consolidation output carried in the episode_summary ledger
// record's Content (text) + Metadata (the derived fields), so the record alone single-
// sources the whole consolidation output and a re-drive reads it back identically.
type summaryPayload struct {
	EpisodeID     string       `json:"episode_id"`
	Generation    int          `json:"generation"`
	Topics        []string     `json:"topics"`
	Pivotal       []anchorJSON `json:"pivotal"`
	RetentionTier string       `json:"retention_tier"`
}

type anchorJSON struct {
	RecordID string `json:"record_id"`
	TSMicros int64  `json:"ts_micros"`
}

// appendSummary appends the episode_summary record ledger-first (idempotent on a
// deterministic key) and resolves it back to the canonical record, so a dedup'd re-drive
// reuses the original narrative + derived fields rather than this pass's fresh model output.
func (d *Daemon) appendSummary(ctx context.Context, ep *episode.Episode, gen int, sum Summary) (Summary, memory.Anchor, error) {
	pivots := make([]anchorJSON, len(sum.Pivotal))
	for i, a := range sum.Pivotal {
		pivots[i] = anchorJSON{RecordID: a.RecordID.String(), TSMicros: a.TSMicros}
	}
	meta, err := json.Marshal(summaryPayload{
		EpisodeID:     ep.EpisodeID.String(),
		Generation:    gen,
		Topics:        sum.Topics,
		Pivotal:       pivots,
		RetentionTier: string(sum.RetentionTier),
	})
	if err != nil {
		return Summary{}, memory.Anchor{}, fmt.Errorf("marshal summary payload: %w", err)
	}
	epID := ep.EpisodeID
	rec := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: summaryTime(ep),
		ParticipantID:  ep.ParticipantID,
		ConversationID: ep.ConversationID,
		EpisodeID:      &epID, // write-once synthetic (contract §6.2)
		RecordType:     memory.RecordTypeEpisodeSummary,
		Content:        sum.Text,
		Summary:        sum.Text,
		Metadata:       meta,
		IdempotencyKey: summaryKey(ep.EpisodeID, gen),
		CreatedAt:      d.clock().UTC(),
	}
	anchor, err := d.timeline.Append(ctx, rec)
	if err != nil {
		return Summary{}, memory.Anchor{}, fmt.Errorf("append episode_summary: %w", err)
	}
	canonical, err := d.resolveCanonical(ctx, anchor)
	if err != nil {
		return Summary{}, memory.Anchor{}, err
	}
	return canonical, anchor, nil
}

// resolveCanonical resolves the appended summary anchor and reconstructs the Summary from
// the canonical ledger record — the single source after a dedup'd re-drive (§3.2/B4).
func (d *Daemon) resolveCanonical(ctx context.Context, anchor memory.Anchor) (Summary, error) {
	res, err := d.timeline.Resolve(ctx, []memory.Anchor{anchor})
	if err != nil {
		return Summary{}, fmt.Errorf("resolve summary: %w", err)
	}
	if len(res) == 0 || res[0].Kind != memory.ResolveFound || res[0].Record == nil {
		return Summary{}, fmt.Errorf("summary record not resolvable after append: %s", anchor.RecordID)
	}
	rec := res[0].Record
	var p summaryPayload
	if len(rec.Metadata) > 0 {
		if err := json.Unmarshal(rec.Metadata, &p); err != nil {
			return Summary{}, fmt.Errorf("unmarshal summary payload: %w", err)
		}
	}
	pivots := make([]memory.Anchor, 0, len(p.Pivotal))
	for _, pa := range p.Pivotal {
		rid, err := uuid.Parse(pa.RecordID)
		if err != nil {
			return Summary{}, fmt.Errorf("pivotal record_id %q: %w", pa.RecordID, err)
		}
		pivots = append(pivots, memory.Anchor{RecordID: rid, TSMicros: pa.TSMicros})
	}
	tier := RetentionTier(p.RetentionTier)
	if tier == "" {
		tier = TierRecent
	}
	return Summary{Text: rec.Content, Topics: p.Topics, Pivotal: pivots, RetentionTier: tier}, nil
}

// markerPayload is the consolidated_memory_created ledger record's metadata (a trail
// pointer to the projection row).
type markerPayload struct {
	ConsolidatedMemoryID string `json:"consolidated_memory_id"`
	EpisodeID            string `json:"episode_id"`
	Generation           int    `json:"generation"`
	SummaryRecordID      string `json:"summary_record_id"`
}

// appendMarker appends the consolidated_memory_created trail record (design §5.1 step 3),
// idempotent on a deterministic key.
func (d *Daemon) appendMarker(ctx context.Context, ep *episode.Episode, gen int, cmID uuid.UUID, summaryAnchor memory.Anchor) error {
	meta, err := json.Marshal(markerPayload{
		ConsolidatedMemoryID: cmID.String(),
		EpisodeID:            ep.EpisodeID.String(),
		Generation:           gen,
		SummaryRecordID:      summaryAnchor.RecordID.String(),
	})
	if err != nil {
		return fmt.Errorf("marshal marker payload: %w", err)
	}
	epID := ep.EpisodeID
	rec := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: summaryTime(ep),
		ParticipantID:  ep.ParticipantID,
		ConversationID: ep.ConversationID,
		EpisodeID:      &epID,
		RecordType:     memory.RecordTypeConsolidatedMemory,
		Content:        "consolidated_memory generation " + strconv.Itoa(gen),
		Metadata:       meta,
		IdempotencyKey: markerKey(ep.EpisodeID, gen),
		CreatedAt:      d.clock().UTC(),
	}
	if _, err := d.timeline.Append(ctx, rec); err != nil {
		return fmt.Errorf("append consolidated_memory_created: %w", err)
	}
	return nil
}

// Reconcile is the ledger→projection audit (§5.1a): for one episode it flags any
// episode_summary ledger record whose record_id is named by NO consolidated_memories
// generation — an abandoned-generation orphan left by a crash. It is read-only (logs),
// symmetric to the projection→ledger orphan auditor. Returns the orphan anchors.
func (d *Daemon) Reconcile(ctx context.Context, episodeID uuid.UUID) ([]memory.Anchor, error) {
	ep, ok, err := d.episodes.Get(ctx, episodeID)
	if err != nil {
		return nil, fmt.Errorf("get episode: %w", err)
	}
	if !ok {
		return nil, nil
	}
	referenced, err := d.store.ReferencedSummaries(ctx, episodeID)
	if err != nil {
		return nil, fmt.Errorf("referenced summaries: %w", err)
	}
	// Use the bounded consolidation span (an open episode's EndTime is the +∞ sentinel — a
	// raw ep.EndTime scan would read the whole conversation's future).
	spanStart, spanEnd := consolidationSpan(ep)
	members, err := d.timeline.Replay(ctx, ep.ParticipantID, ep.ConversationID, spanStart, spanEnd)
	if err != nil {
		return nil, fmt.Errorf("replay members: %w", err)
	}
	var orphans []memory.Anchor
	for _, rec := range members {
		if rec.RecordType != memory.RecordTypeEpisodeSummary {
			continue
		}
		// Only THIS episode's summaries: a neighbouring episode's summary that happens to fall
		// in the scan window is referenced by ITS consolidations, not these, so it must not be
		// flagged as this episode's orphan.
		if rec.EpisodeID == nil || *rec.EpisodeID != episodeID {
			continue
		}
		if !referenced[rec.RecordID] {
			orphans = append(orphans, rec.Anchor())
			logging.Logger().Warn("consolidated reconcile: abandoned episode_summary orphan",
				"episode", episodeID, "record", rec.RecordID, "ts_micros", rec.Anchor().TSMicros)
		}
	}
	return orphans, nil
}

// --- helpers ---

// rawTurns keeps only the raw_turn members — the conversational content the signature and
// the summarizer consume. Synthetic records (episode_start/end, prior episode_summary,
// consolidated_memory_created, causal markers) are EXCLUDED so the signature is stable
// across consolidations (otherwise each appended summary would change the signature and
// trigger an endless re-consolidation loop).
func rawTurns(recs []*memory.TimelineRecord) []*memory.TimelineRecord {
	out := make([]*memory.TimelineRecord, 0, len(recs))
	for _, r := range recs {
		if r.RecordType == memory.RecordTypeRawTurn {
			out = append(out, r)
		}
	}
	return out
}

// contentSignature is a wide collision-resistant SHA-256 over the ordered raw members
// (id + content) and the bounds. STATUS IS EXCLUDED (§13/M8): an open→closed flip with
// identical content yields the same signature, so the model does not re-run.
func contentSignature(raw []*memory.TimelineRecord, start, end time.Time) string {
	h := sha256.New()
	for _, r := range raw {
		h.Write([]byte(r.RecordID.String()))
		h.Write([]byte{0})
		h.Write([]byte(r.Content))
		h.Write([]byte{0})
	}
	fmt.Fprintf(h, "|%d|%d", start.UTC().UnixMicro(), end.UTC().UnixMicro())
	return hex.EncodeToString(h.Sum(nil))
}

// consolidationSpan returns the [start, end) the consolidation reads + signs. For a closed
// episode it is the persisted span; for an open-past-watermark episode it is bounded at the
// soft-close edge (last_activity + 1µs) — identical to the end_time CloseIdle will set — so
// a later open→closed flip with the same members yields the same signature (§13/M8).
func consolidationSpan(ep *episode.Episode) (time.Time, time.Time) {
	if ep.Status == episode.StatusOpen {
		return ep.StartTime, ep.LastActivity.Add(time.Microsecond)
	}
	return ep.StartTime, ep.EndTime
}

// summaryTime places the synthetic summary/marker records within the episode span at its
// last-activity edge, so they are temporally coherent with the episode they describe.
func summaryTime(ep *episode.Episode) time.Time {
	if !ep.LastActivity.IsZero() {
		return ep.LastActivity
	}
	return ep.StartTime
}

func summaryKey(episodeID uuid.UUID, gen int) string {
	return "consolidate-summary:" + episodeID.String() + ":" + strconv.Itoa(gen)
}

func markerKey(episodeID uuid.UUID, gen int) string {
	return "consolidate-marker:" + episodeID.String() + ":" + strconv.Itoa(gen)
}

// consolidationEvent builds the self-sufficient consolidated_memory_created outbox event
// (§5.6): graphd writes the ConsolidatedMemory node + belongs_to_episode / expands_on
// edges straight from the payload, resolving nothing.
func consolidationEvent(cm ConsolidatedMemory) (enrichment.GraphSyncEvent, error) {
	pivots := make([]anchorJSON, len(cm.PivotalAnchors))
	for i, a := range cm.PivotalAnchors {
		pivots[i] = anchorJSON{RecordID: a.RecordID.String(), TSMicros: a.TSMicros}
	}
	payload := consolidationEventPayload{
		ConsolidatedMemoryID: cm.ConsolidatedMemoryID.String(),
		EpisodeID:            cm.EpisodeID.String(),
		ParticipantID:        cm.ParticipantID.String(),
		ConversationID:       cm.ConversationID.String(),
		Summary:              anchorJSON{RecordID: cm.SummaryAnchor.RecordID.String(), TSMicros: cm.SummaryAnchor.TSMicros},
		Pivotal:              pivots,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return enrichment.GraphSyncEvent{}, fmt.Errorf("marshal consolidation event: %w", err)
	}
	return enrichment.GraphSyncEvent{Type: enrichment.EventConsolidatedMemoryCreated, Payload: b}, nil
}

// consolidationEventPayload is the consolidated_memory_created outbox payload (graphd reads it).
type consolidationEventPayload struct {
	ConsolidatedMemoryID string       `json:"consolidated_memory_id"`
	EpisodeID            string       `json:"episode_id"`
	ParticipantID        string       `json:"participant_id"`
	ConversationID       string       `json:"conversation_id"`
	Summary              anchorJSON   `json:"summary"` // the ConsolidatedMemory node anchor
	Pivotal              []anchorJSON `json:"pivotal"` // expands_on targets
}
