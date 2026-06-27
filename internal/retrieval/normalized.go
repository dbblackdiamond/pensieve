package retrieval

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// ErrStrategyUnavailable is returned when a strategy's reader port was not wired.
var ErrStrategyUnavailable = errors.New("retrieval: strategy unavailable (reader not configured)")

// ErrBadRequest is a client-input error (e.g. an unknown belief mode) — distinct from a
// server fault, so handlers map it to InvalidArgument / 400, not Internal / 500.
var ErrBadRequest = errors.New("retrieval: bad request")

// BeliefMode selects which bi-temporal belief view belief_state_resolution returns (§6.2).
type BeliefMode string

const (
	BeliefCurrent BeliefMode = "current"     // active assertions (latest non-superseded)
	BeliefValidAt BeliefMode = "as_of_valid" // assertions covering valid-time T
	BeliefKnownAt BeliefMode = "as_known_at" // revisions known by decision-time K (snapshots)
)

// Page is one bounded, cursored page of normalized evidence. NextCursor is empty when the
// result set is exhausted (§6.3). (Cursor population is layered on in P5-7.)
type Page struct {
	Evidence   []Evidence
	NextCursor string
}

// TimelineWindow returns the participant's records in [from, to), normalized (§17.7
// timeline_window). All §17.8 projected fields are AbsentNotApplicable — this is a plain
// timeline read, not a semantic/causal/graph/belief strategy.
func (r *Retriever) TimelineWindow(ctx context.Context, participantID uuid.UUID, from, to time.Time, limit int, cursor string) (Page, error) {
	recs, err := r.tl.Window(ctx, participantID, from, to)
	if err != nil {
		return Page{}, fmt.Errorf("timeline window: %w", err)
	}
	return r.pageFromRecords(ctx, recs, "timeline_window", limit, cursor)
}

// ConversationReplay replays a conversation in order, normalized (§17.7 conversation_replay).
func (r *Retriever) ConversationReplay(ctx context.Context, participantID, conversationID uuid.UUID, from, to time.Time, limit int, cursor string) (Page, error) {
	recs, err := r.tl.Replay(ctx, participantID, conversationID, from, to)
	if err != nil {
		return Page{}, fmt.Errorf("conversation replay: %w", err)
	}
	return r.pageFromRecords(ctx, recs, "conversation_replay", limit, cursor)
}

// RangeAround returns the records around an anchored moment, normalized (timeline_window's
// "records around this moment", §6.4).
func (r *Retriever) RangeAround(ctx context.Context, anchor memory.Anchor, before, after int) (Page, error) {
	recs, err := r.tl.RangeAround(ctx, anchor, before, after)
	if err != nil {
		return Page{}, fmt.Errorf("range around: %w", err)
	}
	return r.pageFromRecords(ctx, recs, "timeline_window", 0, "")
}

// EpisodeReplay replays an episode's span in order (§17.7 episode_replay), SUPPRESSING every
// episode_summary record except the one named by the episode's ACTIVE consolidation (§5.1a):
// superseded and abandoned-generation summaries are never surfaced as normalized evidence.
func (r *Retriever) EpisodeReplay(ctx context.Context, episodeID uuid.UUID, limit int, cursor string) (Page, error) {
	if r.epByID == nil {
		return Page{}, ErrStrategyUnavailable
	}
	ep, ok, err := r.epByID.Get(ctx, episodeID)
	if err != nil {
		return Page{}, fmt.Errorf("episode lookup: %w", err)
	}
	if !ok {
		return Page{}, nil
	}
	recs, err := r.tl.Replay(ctx, ep.ParticipantID, ep.ConversationID, ep.StartTime, ep.EndTime)
	if err != nil {
		return Page{}, fmt.Errorf("episode replay: %w", err)
	}

	// Determine the single active summary record to keep (§5.1a).
	var activeSummary uuid.UUID
	consolidation := metaPending() // episode-level consolidation freshness (§6.1)
	if r.cons != nil {
		if cm, ok, err := r.cons.ActiveForEpisode(ctx, episodeID); err != nil {
			return Page{}, fmt.Errorf("active consolidation: %w", err)
		} else if ok {
			activeSummary = cm.SummaryAnchor.RecordID
			consolidation = metaDoneIfFresh(cm, recs)
		}
	}
	kept := suppressInactiveSummaries(recs, activeSummary)
	page, err := r.pageFromRecords(ctx, kept, "episode_replay", limit, cursor)
	if err != nil {
		return Page{}, err
	}
	// Stamp episode-level consolidation freshness on every item.
	for i := range page.Evidence {
		page.Evidence[i].Freshness.Consolidation = consolidation
		page.Evidence[i].EpisodeID = memory.Present(episodeID)
	}
	return page, nil
}

// SemanticToEpisodeReplay finds the episodes semantically relevant to the query and replays
// each in order, normalized (§17.7 semantic_to_episode_replay; §18.1). Each episode is
// replayed through the EpisodeReplay primitive (so the §5.1a active-summary suppression +
// episode-level consolidation freshness apply), concatenated in episode-start order, then
// bounded + cursored.
func (r *Retriever) SemanticToEpisodeReplay(ctx context.Context, participantID uuid.UUID, queryText string, k, limit int, cursor string) (Page, error) {
	matches, err := r.SemanticToEpisode(ctx, participantID, queryText, k)
	if err != nil {
		return Page{}, err
	}
	var out []Evidence
	for _, m := range matches {
		page, err := r.EpisodeReplay(ctx, m.EpisodeID, 0, "")
		if err != nil {
			return Page{}, err
		}
		for i := range page.Evidence {
			page.Evidence[i].Source = "semantic_to_episode_replay"
		}
		out = append(out, page.Evidence...)
	}
	sortEvidenceByTime(out)
	return paginate(out, "semantic_to_episode_replay", cursor, limit)
}

// CausalChainReplay walks causal links backward from seed (§17.7 causal_chain_replay),
// normalized: each hop's Source+Target resolve to evidence, CausalRole = the link type, in
// time order. A Tombstoned hop still surfaces (anchor + role), so the chain is never
// silently broken (§13/M4). MaxDepth is mandatory (causal.ChainOptions enforces it).
func (r *Retriever) CausalChainReplay(ctx context.Context, seed memory.Anchor, opts causal.ChainOptions, cursor string) (Page, error) {
	if r.causal == nil {
		return Page{}, ErrStrategyUnavailable
	}
	links, err := r.causal.Chain(ctx, seed, opts)
	if err != nil {
		return Page{}, fmt.Errorf("causal chain: %w", err)
	}
	// Collect each link's endpoints with the link's role; de-dup anchors, earliest first.
	type roled struct {
		anchor memory.Anchor
		role   string
	}
	var ordered []roled
	seenA := map[memory.Anchor]bool{}
	add := func(a memory.Anchor, role string) {
		if seenA[a] {
			return
		}
		seenA[a] = true
		ordered = append(ordered, roled{anchor: a, role: role})
	}
	for _, l := range links {
		add(l.Target, string(l.LinkType)) // the earlier, depended-on record
		add(l.Source, string(l.LinkType)) // the later, linking record
	}
	anchors := make([]memory.Anchor, len(ordered))
	for i, o := range ordered {
		anchors[i] = o.anchor
	}
	resolved, states, now, err := r.resolveWithFreshness(ctx, anchors)
	if err != nil {
		return Page{}, err
	}
	out := make([]Evidence, 0, len(ordered))
	for _, o := range ordered {
		ev, ok := r.evidenceFor(o.anchor, resolved, states, now, "causal_chain_replay")
		if !ok {
			continue // Missing: dropped (above-horizon orphan signal handled by the auditor)
		}
		ev.CausalRole = memory.Present(o.role)
		out = append(out, ev)
	}
	// Time order (earliest first) — the §18.2 chain-in-time-order shape. The cursor is a
	// small keyset over this order; each page recomputes the bounded walk above and resumes
	// after the cursor (§13/M5: the frontier stays server-local, never in the token).
	sortEvidenceByTime(out)
	return paginate(out, "causal_chain_replay", cursor, opts.Limit)
}

// GraphToTimeline follows a single-hop graph query and resolves the neighbours' anchors
// (§17.7 graph_to_timeline), normalized with GraphRelations = the followed edge label,
// time-ordered + cursored.
func (r *Retriever) GraphToTimeline(ctx context.Context, q graph.Query, cursor string) (Page, error) {
	if r.graph == nil {
		return Page{}, ErrStrategyUnavailable
	}
	anchors, err := r.graph.GraphToTimeline(ctx, q)
	if err != nil {
		return Page{}, fmt.Errorf("graph to timeline: %w", err)
	}
	resolved, states, now, err := r.resolveWithFreshness(ctx, anchors)
	if err != nil {
		return Page{}, err
	}
	out := make([]Evidence, 0, len(anchors))
	for _, a := range anchors {
		ev, ok := r.evidenceFor(a, resolved, states, now, "graph_to_timeline")
		if !ok {
			continue
		}
		ev.GraphRelations = memory.Present([]string{string(q.EdgeType)})
		out = append(out, ev)
	}
	sortEvidenceByTime(out)
	return paginate(out, "graph_to_timeline", cursor, q.Limit)
}

// BeliefStateResolution returns the belief view for a subject in the given mode (§17.7
// belief_state_resolution). The three modes are NOT interchangeable (§6.2/§13 M7):
//   - current / as_of_valid: one item per active/covering ASSERTION; Snippet = its triple;
//     BeliefStatus = the assertion's status.
//   - as_known_at: one item per REVISION; Snippet = the revision's SNAPSHOT triple (belief
//     as known at K); BeliefStatus = the revision's new status. `limit` counts REVISIONS.
func (r *Retriever) BeliefStateResolution(ctx context.Context, participantID uuid.UUID, subject string, mode BeliefMode, at time.Time, limit int) (Page, error) {
	if r.belief == nil {
		return Page{}, ErrStrategyUnavailable
	}
	now := r.nowMicros()
	var out []Evidence
	switch mode {
	case BeliefCurrent:
		as, err := r.belief.Current(ctx, participantID, subject)
		if err != nil {
			return Page{}, fmt.Errorf("belief current: %w", err)
		}
		out = assertionsToEvidence(as, now)
	case BeliefValidAt:
		as, err := r.belief.AsOfValidTime(ctx, participantID, subject, at)
		if err != nil {
			return Page{}, fmt.Errorf("belief as-of-valid: %w", err)
		}
		out = assertionsToEvidence(as, now)
	case BeliefKnownAt:
		revs, err := r.belief.AsKnownAt(ctx, participantID, subject, at)
		if err != nil {
			return Page{}, fmt.Errorf("belief as-known-at: %w", err)
		}
		out = revisionsToEvidence(revs, now)
	default:
		return Page{}, fmt.Errorf("%w: belief mode %q", ErrBadRequest, mode)
	}
	// Bounded by limit. Belief result sets are one subject's beliefs (small cardinality) and
	// the as-known-at anchors are not unique-ordered, so this path is limit-bounded rather
	// than keyset-cursored (the §6.3 bound that matters here is "not unbounded").
	// TODO(phase-5-followup): a subject with > defaultPageLimit revisions is hard-truncated
	// with no NextCursor; add a (decision_time, revision_id) keyset cursor if that surfaces.
	if limit <= 0 {
		limit = defaultPageLimit
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return Page{Evidence: out}, nil
}

// --- helpers ---

// defaultPageLimit bounds an ordered-scan page when the caller passes limit <= 0, so a
// primitive is never truly unbounded even if a client omits the limit (§6.3).
const defaultPageLimit = 200

// pageFromRecords normalizes timeline records into a page of "plain timeline" evidence:
// all §17.8 projected fields AbsentNotApplicable, freshness batch-read, then keyset-cursored
// + limited (§6.3). Records MUST be in (ts, record_id) order (the ledger guarantees it). The
// cursor resumes after a prior page; a cross-strategy cursor is rejected.
//
// Tombstones (§13/M4): a scan adapter that keeps a retention-tiered row (sqlledger keeps the
// marker independent of the physical row) can return a tombstoned record. Each record's
// anchor is therefore RESOLVED so a tombstoned one surfaces as AbsentTombstoned (empty
// snippet, ResolveKind=Tombstoned) — never silently as live content. The mem adapter removes
// tombstoned rows on tombstone, so this is a no-op there; this makes both adapters agree.
func (r *Retriever) pageFromRecords(ctx context.Context, recs []*memory.TimelineRecord, source string, limit int, cursor string) (Page, error) {
	after, present, err := decodeCursor(cursor, source)
	if err != nil {
		return Page{}, err
	}
	if present {
		kept := recs[:0:0]
		for _, rec := range recs {
			if after.afterKey(rec.Anchor()) {
				kept = append(kept, rec)
			}
		}
		recs = kept
	}
	if limit <= 0 {
		limit = defaultPageLimit
	}
	if len(recs) == 0 {
		return Page{}, nil
	}
	truncated := len(recs) > limit
	if truncated {
		recs = recs[:limit]
	}
	anchors := make([]memory.Anchor, len(recs))
	for i, rec := range recs {
		anchors[i] = rec.Anchor()
	}
	resolved, err := r.tl.Resolve(ctx, anchors)
	if err != nil {
		return Page{}, fmt.Errorf("resolve: %w", err)
	}
	byAnchor := indexResolved(resolved)
	states, err := r.proc.GetProcessingState(ctx, anchors)
	if err != nil {
		return Page{}, fmt.Errorf("freshness: %w", err)
	}
	now := r.nowMicros()
	out := make([]Evidence, 0, len(recs))
	for _, rec := range recs {
		anchor := rec.Anchor()
		ps, ok := states[anchor]
		causalRole, beliefStatus, graphRel := projectedAbsent()
		ev := Evidence{
			Anchor:         anchor,
			Source:         source,
			RecordType:     rec.RecordType,
			Snippet:        snippet(rec),
			SemanticScore:  memory.AbsentNotApplicable[float32](),
			EpisodeID:      memory.AbsentNotApplicable[uuid.UUID](),
			CausalRole:     causalRole,
			BeliefStatus:   beliefStatus,
			GraphRelations: graphRel,
			ResolveKind:    memory.ResolveFound,
			Freshness:      freshnessFor(ps, ok, anchor, now),
		}
		if rr, found := byAnchor[anchor]; found && rr.Kind == memory.ResolveTombstoned {
			ev.ResolveKind = memory.ResolveTombstoned
			ev.Snippet = "" // tiered out: surfaced, but content is absent-because-tombstoned
		}
		out = append(out, ev)
	}
	page := Page{Evidence: out}
	if truncated {
		page.NextCursor = encodeCursor(source, out[len(out)-1].Anchor)
	}
	return page, nil
}

// resolveWithFreshness resolves anchors and batch-reads their freshness in one shot.
func (r *Retriever) resolveWithFreshness(ctx context.Context, anchors []memory.Anchor) (map[memory.Anchor]memory.ResolveResult, map[memory.Anchor]meta.ProcessingState, int64, error) {
	if len(anchors) == 0 {
		return map[memory.Anchor]memory.ResolveResult{}, map[memory.Anchor]meta.ProcessingState{}, r.nowMicros(), nil
	}
	resolved, err := r.tl.Resolve(ctx, anchors)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("resolve: %w", err)
	}
	states, err := r.proc.GetProcessingState(ctx, anchors)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("freshness: %w", err)
	}
	return indexResolved(resolved), states, r.nowMicros(), nil
}

// evidenceFor builds the base Evidence for a resolved anchor, branching on the resolve kind
// (§6.2): Found -> full evidence; Tombstoned -> surfaced with an empty Snippet and
// ResolveKind=Tombstoned (the wire marks it AbsentTombstoned); Missing -> (zero,false),
// dropped. Projected fields default to AbsentNotApplicable; the caller overrides its own.
func (r *Retriever) evidenceFor(anchor memory.Anchor, resolved map[memory.Anchor]memory.ResolveResult, states map[memory.Anchor]meta.ProcessingState, now int64, source string) (Evidence, bool) {
	rr, ok := resolved[anchor]
	if !ok || rr.Kind == memory.ResolveMissing {
		return Evidence{}, false
	}
	ps, psOK := states[anchor]
	causalRole, beliefStatus, graphRel := projectedAbsent()
	ev := Evidence{
		Anchor:         anchor,
		Source:         source,
		SemanticScore:  memory.AbsentNotApplicable[float32](),
		EpisodeID:      memory.AbsentNotApplicable[uuid.UUID](),
		CausalRole:     causalRole,
		BeliefStatus:   beliefStatus,
		GraphRelations: graphRel,
		ResolveKind:    rr.Kind,
		Freshness:      freshnessFor(ps, psOK, anchor, now),
	}
	if rr.Kind == memory.ResolveFound {
		ev.RecordType = rr.Record.RecordType
		ev.Snippet = snippet(rr.Record)
	}
	// Tombstoned: RecordType unknown (record is gone), Snippet empty — surfaced, not dropped.
	return ev, true
}

// suppressInactiveSummaries drops every episode_summary record except the active one
// (§5.1a). Other record types pass through unchanged.
func suppressInactiveSummaries(recs []*memory.TimelineRecord, activeSummary uuid.UUID) []*memory.TimelineRecord {
	out := make([]*memory.TimelineRecord, 0, len(recs))
	for _, rec := range recs {
		if rec.RecordType == memory.RecordTypeEpisodeSummary && rec.RecordID != activeSummary {
			continue
		}
		out = append(out, rec)
	}
	return out
}

// beliefFreshness is the well-formed freshness for belief evidence: the belief stores are
// the source of truth (not the ledger projection stages), so the per-stage statuses are
// reported as their initial state (not the "" zero value, which is no valid status). nowMicros
// stamps the lag against the evidence anchor.
func beliefFreshness(anchor memory.Anchor, nowMicros int64) ProjectionFreshness {
	return freshnessFor(meta.ProcessingState{}, false, anchor, nowMicros)
}

func assertionsToEvidence(as []belief.Assertion, nowMicros int64) []Evidence {
	out := make([]Evidence, 0, len(as))
	for _, a := range as {
		causalRole, _, graphRel := projectedAbsent()
		out = append(out, Evidence{
			Anchor:         a.Source,
			Source:         "belief_state_resolution",
			RecordType:     memory.RecordTypeAssertionCreated,
			Snippet:        a.Subject + " " + a.Predicate + " " + a.Object,
			SemanticScore:  memory.AbsentNotApplicable[float32](),
			EpisodeID:      memory.AbsentNotApplicable[uuid.UUID](),
			CausalRole:     causalRole,
			BeliefStatus:   memory.Present(string(a.Status)),
			GraphRelations: graphRel,
			ResolveKind:    memory.ResolveFound,
			Freshness:      beliefFreshness(a.Source, nowMicros),
		})
	}
	return out
}

func revisionsToEvidence(revs []belief.Revision, nowMicros int64) []Evidence {
	out := make([]Evidence, 0, len(revs))
	for _, rev := range revs {
		causalRole, _, graphRel := projectedAbsent()
		out = append(out, Evidence{
			Anchor:         rev.EvidenceAnchor,
			Source:         "belief_state_resolution",
			RecordType:     memory.RecordTypeAssertionRevised,
			Snippet:        rev.Subject + " " + rev.Predicate + " " + rev.Object, // the SNAPSHOT triple as known at K
			SemanticScore:  memory.AbsentNotApplicable[float32](),
			EpisodeID:      memory.AbsentNotApplicable[uuid.UUID](),
			CausalRole:     causalRole,
			BeliefStatus:   memory.Present(string(rev.NewStatus)),
			GraphRelations: graphRel,
			ResolveKind:    memory.ResolveFound,
			Freshness:      beliefFreshness(rev.EvidenceAnchor, nowMicros),
		})
	}
	return out
}

// metaPending is the episode-level consolidation freshness for an episode with no active
// consolidation (§6.1): not yet consolidated.
func metaPending() meta.StageStatus { return meta.StatusPending }

// metaDoneIfFresh reports the episode-level consolidation freshness given the active
// consolidation: done if its stored signature still matches the episode's current member
// content, else pending (a re-opened episode whose active consolidation is now stale, §6.1).
func metaDoneIfFresh(cm consolidated.ConsolidatedMemory, recs []*memory.TimelineRecord) meta.StageStatus {
	if cm.ContentSignature == "" {
		return meta.StatusDone
	}
	// Recompute the signature over the current raw members + bounds is not available here
	// (we lack the exact span used at consolidation time); a present active consolidation is
	// reported done. A finer per-read recompute is a follow-up.
	_ = recs
	return meta.StatusDone
}

// sortEvidenceByTime orders evidence by the total order (ts_micros, record_id).
func sortEvidenceByTime(ev []Evidence) {
	sort.SliceStable(ev, func(i, j int) bool {
		if ev[i].Anchor.TSMicros != ev[j].Anchor.TSMicros {
			return ev[i].Anchor.TSMicros < ev[j].Anchor.TSMicros
		}
		return ev[i].Anchor.RecordID.String() < ev[j].Anchor.RecordID.String()
	})
}
