package retrieval

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/semantic"
)

// Embedder embeds the query text into the same space as the corpus.
type Embedder interface {
	Embed(ctx context.Context, text string) ([]float32, error)
}

// SemanticSearcher is the SemanticStore read surface.
type SemanticSearcher interface {
	Search(ctx context.Context, participantID uuid.UUID, query []float32, k int, opts semantic.SearchOpts) ([]semantic.SemanticHit, error)
}

// TimelineReader is the ledger read surface retrieval needs.
type TimelineReader interface {
	Resolve(ctx context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error)
	// Replay is conversation-scoped (participant AND conversation): episode replay
	// must use it, since an episode is one conversation's discourse (contract §6.1).
	Replay(ctx context.Context, participantID, conversationID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)
	Latest(ctx context.Context, participantID uuid.UUID, n int) ([]*memory.TimelineRecord, error)
	// Window is the participant-scoped time window (timeline_window).
	Window(ctx context.Context, participantID uuid.UUID, from, to time.Time) ([]*memory.TimelineRecord, error)
	// RangeAround backs timeline_window's "records around this moment".
	RangeAround(ctx context.Context, anchor memory.Anchor, before, after int) ([]*memory.TimelineRecord, error)
}

// CausalReader is the causal_chain_replay read surface (causal.Store.Chain).
type CausalReader interface {
	Chain(ctx context.Context, seed memory.Anchor, opts causal.ChainOptions) ([]causal.Link, error)
}

// BeliefReader is the belief_state_resolution read surface (the three bi-temporal modes).
type BeliefReader interface {
	Current(ctx context.Context, participantID uuid.UUID, subject string) ([]belief.Assertion, error)
	AsOfValidTime(ctx context.Context, participantID uuid.UUID, subject string, t time.Time) ([]belief.Assertion, error)
	AsKnownAt(ctx context.Context, participantID uuid.UUID, subject string, k time.Time) ([]belief.Revision, error)
}

// GraphReader is the graph_to_timeline read surface (graph.Store.GraphToTimeline).
type GraphReader interface {
	GraphToTimeline(ctx context.Context, q graph.Query) ([]memory.Anchor, error)
}

// EpisodeLookup resolves an episode by id (episode_replay).
type EpisodeLookup interface {
	Get(ctx context.Context, episodeID uuid.UUID) (*episode.Episode, bool, error)
}

// ConsolidatedReader resolves an episode's active consolidation (episode_replay active-
// summary filter §5.1a; episode-level consolidation freshness §6.1).
type ConsolidatedReader interface {
	ActiveForEpisode(ctx context.Context, episodeID uuid.UUID) (consolidated.ConsolidatedMemory, bool, error)
}

// EpisodeMember resolves episode membership (the §6.1 predicate).
type EpisodeMember interface {
	Member(ctx context.Context, participantID, conversationID uuid.UUID, ts time.Time) (*episode.Episode, bool, error)
}

// Processing batch-reads projection freshness.
type Processing interface {
	GetProcessingState(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]meta.ProcessingState, error)
}

// Config wires the retriever's collaborators. Phase-2 fields (Embedder/Semantic/Timeline/
// Episodes/Proc) are required; the Phase-5 readers (Causal/Belief/Graph/EpisodeLookup/
// Consolidated) are optional — a strategy whose reader is nil returns ErrStrategyUnavailable.
type Config struct {
	Embedder     Embedder
	Semantic     SemanticSearcher
	Timeline     TimelineReader
	Episodes     EpisodeMember
	Proc         Processing
	Causal       CausalReader
	Belief       BeliefReader
	Graph        GraphReader
	EpisodeByID  EpisodeLookup
	Consolidated ConsolidatedReader
	Clock        func() time.Time
}

// Retriever implements Pensieve's timeline-anchored read paths (Phase 2 + Phase 5).
type Retriever struct {
	embedder Embedder
	sem      SemanticSearcher
	tl       TimelineReader
	eps      EpisodeMember
	proc     Processing
	causal   CausalReader
	belief   BeliefReader
	graph    GraphReader
	epByID   EpisodeLookup
	cons     ConsolidatedReader
	clock    func() time.Time
}

// New builds a Retriever.
func New(cfg Config) *Retriever {
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &Retriever{
		embedder: cfg.Embedder,
		sem:      cfg.Semantic,
		tl:       cfg.Timeline,
		eps:      cfg.Episodes,
		proc:     cfg.Proc,
		causal:   cfg.Causal,
		belief:   cfg.Belief,
		graph:    cfg.Graph,
		epByID:   cfg.EpisodeByID,
		cons:     cfg.Consolidated,
		clock:    clock,
	}
}

// SemanticToTimeline embeds the query, finds the k nearest vectors (participant-
// scoped), and resolves them to ordered, freshness-annotated timeline evidence
// (design §9 / §17.7). EpisodeID is AbsentNotApplicable: episode resolution is a
// different strategy (SemanticToEpisode).
func (r *Retriever) SemanticToTimeline(ctx context.Context, participantID uuid.UUID, queryText string, k int) ([]Evidence, error) {
	if r.embedder == nil || r.sem == nil {
		return nil, ErrStrategyUnavailable
	}
	hits, err := r.search(ctx, participantID, queryText, k, semantic.SearchOpts{})
	if err != nil {
		return nil, err
	}
	if len(hits) == 0 {
		return nil, nil
	}
	anchors := anchorsOf(hits)
	resolved, err := r.tl.Resolve(ctx, anchors)
	if err != nil {
		return nil, fmt.Errorf("resolve: %w", err)
	}
	byAnchor := indexResolved(resolved)
	states, err := r.proc.GetProcessingState(ctx, anchors)
	if err != nil {
		return nil, fmt.Errorf("freshness: %w", err)
	}
	now := r.nowMicros()

	out := make([]Evidence, 0, len(hits))
	for _, h := range hits {
		rr, ok := byAnchor[h.Anchor]
		if !ok || rr.Kind == memory.ResolveMissing {
			continue // missing (above-horizon orphan handled by the auditor): dropped
		}
		ps, psOK := states[h.Anchor]
		causalRole, beliefStatus, graphRel := projectedAbsent()
		ev := Evidence{
			Anchor:         h.Anchor,
			Source:         "semantic_to_timeline",
			SemanticScore:  memory.Present(h.Score),
			EpisodeID:      memory.AbsentNotApplicable[uuid.UUID](),
			CausalRole:     causalRole,
			BeliefStatus:   beliefStatus,
			GraphRelations: graphRel,
			ResolveKind:    rr.Kind,
			Freshness:      freshnessFor(ps, psOK, h.Anchor, now),
		}
		if rr.Kind == memory.ResolveFound {
			ev.RecordType = rr.Record.RecordType
			ev.Snippet = snippet(rr.Record)
		}
		// Tombstoned: the semantic hit still points at a real (tiered-out) record — surfaced
		// with an empty snippet + ResolveKind=Tombstoned, never silently dropped (§13/M4).
		out = append(out, ev)
	}
	return out, nil
}

// SemanticToEpisode embeds the query, finds the k nearest vectors, resolves each
// hit's episode by the conversation-scoped membership predicate (resolved at read
// time, never denormalized), and replays each distinct episode in time order
// (design §9 / §17.7). A hit whose record is not yet assigned to an episode (the
// async tail) is skipped — its freshness is surfaced by SemanticToTimeline.
func (r *Retriever) SemanticToEpisode(ctx context.Context, participantID uuid.UUID, queryText string, k int) ([]EpisodeMatch, error) {
	if r.embedder == nil || r.sem == nil {
		return nil, ErrStrategyUnavailable
	}
	hits, err := r.search(ctx, participantID, queryText, k, semantic.SearchOpts{})
	if err != nil {
		return nil, err
	}
	seen := make(map[uuid.UUID]struct{})
	var out []EpisodeMatch
	for _, h := range hits {
		ep, ok, err := r.eps.Member(ctx, participantID, h.ConversationID, h.Anchor.Time())
		if err != nil {
			return nil, fmt.Errorf("episode membership: %w", err)
		}
		if !ok {
			continue
		}
		if _, dup := seen[ep.EpisodeID]; dup {
			continue
		}
		seen[ep.EpisodeID] = struct{}{}

		// Conversation-scoped replay: an episode belongs to one conversation, so
		// replaying participant-wide would leak concurrent conversations into it.
		recs, err := r.tl.Replay(ctx, participantID, ep.ConversationID, ep.StartTime, ep.EndTime)
		if err != nil {
			return nil, fmt.Errorf("episode replay: %w", err)
		}
		out = append(out, EpisodeMatch{
			EpisodeID: ep.EpisodeID,
			Start:     ep.StartTime,
			End:       ep.EndTime,
			Score:     h.Score,
			Records:   recs,
		})
	}
	return out, nil
}

// RecentWithFreshness reads the participant's latest n records DIRECTLY from the
// timeline (always synchronous + complete) and annotates each with typed-absence
// projection freshness. This is the read-your-writes path (contract §5.3): a
// just-ingested tail record is returned in full, with its not-yet-computed
// projections marked AbsentPending — never a false empty.
func (r *Retriever) RecentWithFreshness(ctx context.Context, participantID uuid.UUID, n int) ([]Evidence, error) {
	recs, err := r.tl.Latest(ctx, participantID, n)
	if err != nil {
		return nil, fmt.Errorf("latest: %w", err)
	}
	recs = contentRecords(recs)
	if len(recs) == 0 {
		return nil, nil
	}
	anchors := make([]memory.Anchor, len(recs))
	for i, rec := range recs {
		anchors[i] = rec.Anchor()
	}
	states, err := r.proc.GetProcessingState(ctx, anchors)
	if err != nil {
		return nil, fmt.Errorf("freshness: %w", err)
	}
	now := r.nowMicros()

	out := make([]Evidence, 0, len(recs))
	for _, rec := range recs {
		anchor := rec.Anchor()
		ps, psOK := states[anchor]
		fresh := freshnessFor(ps, psOK, anchor, now)

		// Semantic score is N/A for a direct timeline read (not a semantic strategy).
		score := memory.AbsentNotApplicable[float32]()

		// Episode membership: known only once the episode stage is done; otherwise
		// AbsentPending (the live tail), never a false "no episode".
		var epID memory.FieldState[uuid.UUID]
		if fresh.Episode == meta.StatusDone {
			if ep, ok, err := r.eps.Member(ctx, participantID, rec.ConversationID, rec.TimestampStart); err != nil {
				return nil, fmt.Errorf("episode membership: %w", err)
			} else if ok {
				epID = memory.Present(ep.EpisodeID)
			} else {
				epID = memory.AbsentNotApplicable[uuid.UUID]() // done, but no episode covers it
			}
		} else {
			epID = memory.AbsentPending[uuid.UUID]()
		}

		causalRole, beliefStatus, graphRel := projectedAbsent()
		out = append(out, Evidence{
			Anchor:         anchor,
			Source:         "timeline_latest",
			RecordType:     rec.RecordType,
			Snippet:        snippet(rec),
			SemanticScore:  score,
			EpisodeID:      epID,
			CausalRole:     causalRole,
			BeliefStatus:   beliefStatus,
			GraphRelations: graphRel,
			ResolveKind:    memory.ResolveFound,
			Freshness:      fresh,
		})
	}
	return out, nil
}

func (r *Retriever) search(ctx context.Context, participantID uuid.UUID, queryText string, k int, opts semantic.SearchOpts) ([]semantic.SemanticHit, error) {
	emb, err := r.embedder.Embed(ctx, queryText)
	if err != nil {
		return nil, fmt.Errorf("embed query: %w", err)
	}
	hits, err := r.sem.Search(ctx, participantID, emb, k, opts)
	if err != nil {
		return nil, fmt.Errorf("semantic search: %w", err)
	}
	return hits, nil
}

func (r *Retriever) nowMicros() int64 { return r.clock().UTC().UnixMicro() }

func anchorsOf(hits []semantic.SemanticHit) []memory.Anchor {
	a := make([]memory.Anchor, len(hits))
	for i, h := range hits {
		a[i] = h.Anchor
	}
	return a
}

func indexResolved(rr []memory.ResolveResult) map[memory.Anchor]memory.ResolveResult {
	m := make(map[memory.Anchor]memory.ResolveResult, len(rr))
	for _, r := range rr {
		m[r.Anchor] = r
	}
	return m
}

// contentRecords drops synthetic structural markers (episode_start/episode_end),
// which delimit episodes rather than carry conversational content and have no
// processing_state of their own.
func contentRecords(recs []*memory.TimelineRecord) []*memory.TimelineRecord {
	out := recs[:0:0]
	for _, rec := range recs {
		if rec.RecordType == memory.RecordTypeEpisodeStart || rec.RecordType == memory.RecordTypeEpisodeEnd {
			continue
		}
		out = append(out, rec)
	}
	return out
}

func snippet(rec *memory.TimelineRecord) string {
	if rec.Summary != "" {
		return rec.Summary
	}
	return rec.Content
}
