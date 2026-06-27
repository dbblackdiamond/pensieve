package retrieval_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/graph"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	beliefmem "github.com/dbblackdiamond/pensieve/internal/repo/belief/mem"
	causalmem "github.com/dbblackdiamond/pensieve/internal/repo/causal/mem"
	conmem "github.com/dbblackdiamond/pensieve/internal/repo/consolidated/mem"
	epmem "github.com/dbblackdiamond/pensieve/internal/repo/episode/mem"
	graphmem "github.com/dbblackdiamond/pensieve/internal/repo/graph/mem"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	tlmem "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
)

var tbase = time.Date(2026, 6, 26, 9, 0, 0, 0, time.UTC)

type nrig struct {
	ledger *tlmem.Store
	procs  *metamem.Store
	causal *causalmem.Store
	belief *beliefmem.Store
	graph  *graphmem.Store
	eps    *epmem.Store
	cons   *conmem.Store
	ret    *retrieval.Retriever
	pid    uuid.UUID
	conv   uuid.UUID
}

func newNRig(t *testing.T) *nrig {
	t.Helper()
	procs := metamem.New()
	r := &nrig{
		ledger: tlmem.New(),
		procs:  procs,
		causal: causalmem.New(procs),
		belief: beliefmem.New(procs),
		graph:  graphmem.New(),
		eps:    epmem.New(),
		cons:   conmem.New(),
		pid:    uuid.New(),
		conv:   uuid.New(),
	}
	r.ret = retrieval.New(retrieval.Config{
		Timeline:     r.ledger,
		Proc:         procs,
		Causal:       r.causal,
		Belief:       r.belief,
		Graph:        r.graph,
		EpisodeByID:  r.eps,
		Consolidated: r.cons,
		Episodes:     r.eps,
		Clock:        func() time.Time { return tbase.Add(time.Hour) },
	})
	return r
}

func (r *nrig) put(min int, rt memory.RecordType, content string) memory.Anchor {
	a, err := r.ledger.Append(context.Background(), &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: tbase.Add(time.Duration(min) * time.Minute),
		ParticipantID:  r.pid,
		ConversationID: r.conv,
		RecordType:     rt,
		Content:        content,
		IdempotencyKey: content,
	})
	if err != nil {
		panic(err)
	}
	_ = r.procs.InitProcessing(context.Background(), a, meta.PriorityNormal)
	return a
}

func TestTimelineWindowNormalizesAbsentFields(t *testing.T) {
	r := newNRig(t)
	r.put(0, memory.RecordTypeRawTurn, "alpha")
	r.put(1, memory.RecordTypeRawTurn, "beta")

	page, err := r.ret.TimelineWindow(context.Background(), r.pid, time.Time{}, time.Time{}, 10, "")
	if err != nil {
		t.Fatalf("timeline window: %v", err)
	}
	if len(page.Evidence) != 2 {
		t.Fatalf("evidence = %d, want 2", len(page.Evidence))
	}
	ev := page.Evidence[0]
	// A plain timeline read: every §17.8 projected field is AbsentNotApplicable, not a
	// zero-value "Present" (the footgun this guards).
	for name, kind := range map[string]memory.FieldKind{
		"causal_role":     ev.CausalRole.Kind,
		"belief_status":   ev.BeliefStatus.Kind,
		"graph_relations": ev.GraphRelations.Kind,
		"semantic_score":  ev.SemanticScore.Kind,
		"episode_id":      ev.EpisodeID.Kind,
	} {
		if kind != memory.FieldAbsentNotApplicable {
			t.Fatalf("%s kind = %v, want AbsentNotApplicable", name, kind)
		}
	}
}

// TestCausalChainTombstonedHopSurfaces is the §13/M4 regression: a tombstoned hop in
// causal_chain_replay is surfaced (anchor + role) with ResolveKind=Tombstoned and an empty
// snippet — NOT silently dropped.
func TestCausalChainTombstonedHopSurfaces(t *testing.T) {
	r := newNRig(t)
	tgt := r.put(0, memory.RecordTypeRawTurn, "earlier")
	src := r.put(1, memory.RecordTypeRawTurn, "later refers back")
	link := causal.Link{
		CausalLinkID:  causal.DeterministicID(src, tgt, causal.LinkBackReference, "v1"),
		Source:        src, Target: tgt, ParticipantID: r.pid,
		LinkType: causal.LinkBackReference, Confidence: 0.9,
	}
	if err := r.causal.WriteLinks(context.Background(), src, []causal.Link{link}, nil); err != nil {
		t.Fatalf("write link: %v", err)
	}
	// Tombstone the target (retention-tiered out).
	if err := r.ledger.Tombstone(context.Background(), tgt, "old"); err != nil {
		t.Fatalf("tombstone: %v", err)
	}

	page, err := r.ret.CausalChainReplay(context.Background(), src, causal.ChainOptions{MaxDepth: 5, Limit: 50}, "")
	if err != nil {
		t.Fatalf("causal chain: %v", err)
	}
	var tomb *retrieval.Evidence
	for i := range page.Evidence {
		if page.Evidence[i].Anchor.RecordID == tgt.RecordID {
			tomb = &page.Evidence[i]
		}
	}
	if tomb == nil {
		t.Fatal("tombstoned target hop was DROPPED — chain silently broken (§13/M4)")
	}
	if tomb.ResolveKind != memory.ResolveTombstoned {
		t.Fatalf("tombstoned hop ResolveKind = %v, want Tombstoned", tomb.ResolveKind)
	}
	if tomb.Snippet != "" {
		t.Fatalf("tombstoned hop snippet = %q, want empty (tiered out)", tomb.Snippet)
	}
	if tomb.CausalRole.Kind != memory.FieldPresent {
		t.Fatal("tombstoned hop lost its causal role — the chain shape must remain")
	}
}

// TestBeliefModeSemantics is the §13/M7 regression: current returns active-row content +
// status; as_known_at returns revision snapshots and counts REVISIONS.
func TestBeliefModeSemantics(t *testing.T) {
	r := newNRig(t)
	ctx := context.Background()
	src := r.put(0, memory.RecordTypeRawTurn, "I live in Paris")
	a := belief.Assertion{
		ClaimID: uuid.New(), Source: src, ParticipantID: r.pid,
		Subject: "user", Predicate: "lives_in", Object: "Paris",
		ValidFrom: tbase, ValidUntil: memory.MaxTime, Status: belief.StatusActive,
	}
	rev := belief.Revision{
		RevisionID: uuid.New(), ClaimID: a.ClaimID, ParticipantID: r.pid,
		Subject: "user", Predicate: "lives_in", Object: "Paris",
		ChangeType: belief.ChangeCreated, NewStatus: belief.StatusActive,
		DecisionTime: tbase, EvidenceAnchor: src,
	}
	if err := r.belief.PromoteClaim(ctx, a, rev, []enrichment.GraphSyncEvent{}); err != nil {
		t.Fatalf("promote: %v", err)
	}

	cur, err := r.ret.BeliefStateResolution(ctx, r.pid, "user", retrieval.BeliefCurrent, time.Time{}, 10)
	if err != nil {
		t.Fatalf("current: %v", err)
	}
	if len(cur.Evidence) != 1 {
		t.Fatalf("current evidence = %d, want 1 (one per active assertion)", len(cur.Evidence))
	}
	if cur.Evidence[0].Snippet != "user lives_in Paris" {
		t.Fatalf("current snippet = %q, want the active triple", cur.Evidence[0].Snippet)
	}
	if cur.Evidence[0].BeliefStatus.Kind != memory.FieldPresent || cur.Evidence[0].BeliefStatus.Value != "active" {
		t.Fatalf("current belief_status = %+v, want Present(active)", cur.Evidence[0].BeliefStatus)
	}
	// Belief evidence freshness must be well-formed (not the "" zero StageStatus) on the wire.
	if cur.Evidence[0].Freshness.Vector == "" {
		t.Fatal("belief evidence freshness has empty stage status (M4 wire footgun)")
	}

	known, err := r.ret.BeliefStateResolution(ctx, r.pid, "user", retrieval.BeliefKnownAt, tbase.Add(time.Hour), 10)
	if err != nil {
		t.Fatalf("as-known-at: %v", err)
	}
	if len(known.Evidence) != 1 {
		t.Fatalf("as-known-at evidence = %d, want 1 (one per revision)", len(known.Evidence))
	}
	if known.Evidence[0].RecordType != memory.RecordTypeAssertionRevised {
		t.Fatalf("as-known-at record type = %q, want assertion_revised (snapshot)", known.Evidence[0].RecordType)
	}

	// An unknown mode is a client error (ErrBadRequest → 400), not a server fault.
	if _, err := r.ret.BeliefStateResolution(ctx, r.pid, "user", retrieval.BeliefMode("bogus"), time.Time{}, 10); !errors.Is(err, retrieval.ErrBadRequest) {
		t.Fatalf("unknown belief mode error = %v, want ErrBadRequest", err)
	}
}

// TestEpisodeReplaySuppressesInactiveSummaries is the §5.1a / §13 M2 regression: episode_replay
// surfaces only the active generation's summary; superseded/abandoned summaries are hidden.
func TestEpisodeReplaySuppressesInactiveSummaries(t *testing.T) {
	r := newNRig(t)
	ctx := context.Background()
	r.put(0, memory.RecordTypeRawTurn, "discussion turn")

	epID := uuid.New()
	if err := r.eps.Create(ctx, &episode.Episode{
		EpisodeID: epID, ParticipantID: r.pid, ConversationID: r.conv,
		StartTime: tbase, EndTime: tbase.Add(10 * time.Minute), LastActivity: tbase.Add(time.Minute),
		Status: episode.StatusClosed, CreatedAt: tbase, UpdatedAt: tbase,
	}); err != nil {
		t.Fatalf("create episode: %v", err)
	}
	// Two episode_summary records in the span: one active (referenced), one abandoned.
	active := r.put(2, memory.RecordTypeEpisodeSummary, "ACTIVE summary")
	abandoned := r.put(3, memory.RecordTypeEpisodeSummary, "ABANDONED summary")
	if err := r.cons.WriteConsolidation(ctx, consolidated.ConsolidatedMemory{
		ConsolidatedMemoryID: consolidated.DeterministicID(epID, 1),
		EpisodeID:            epID, Generation: 1, ParticipantID: r.pid, ConversationID: r.conv,
		ContentSignature: "sig", SummaryAnchor: active, RetentionTier: consolidated.TierRecent,
	}, nil); err != nil {
		t.Fatalf("write consolidation: %v", err)
	}

	page, err := r.ret.EpisodeReplay(ctx, epID, 50, "")
	if err != nil {
		t.Fatalf("episode replay: %v", err)
	}
	var sawActive, sawAbandoned bool
	for _, ev := range page.Evidence {
		if ev.Anchor.RecordID == active.RecordID {
			sawActive = true
		}
		if ev.Anchor.RecordID == abandoned.RecordID {
			sawAbandoned = true
		}
	}
	if !sawActive {
		t.Fatal("active summary not surfaced in episode_replay")
	}
	if sawAbandoned {
		t.Fatal("abandoned summary leaked into episode_replay (§5.1a suppression failed)")
	}
	// Consolidation freshness is reported at the episode level.
	if len(page.Evidence) > 0 && page.Evidence[0].Freshness.Consolidation != meta.StatusDone {
		t.Fatalf("consolidation freshness = %v, want done", page.Evidence[0].Freshness.Consolidation)
	}
}

// TestGraphToTimelineRelations checks graph_to_timeline stamps GraphRelations and resolves
// the neighbour anchors.
func TestGraphToTimelineRelations(t *testing.T) {
	r := newNRig(t)
	ctx := context.Background()
	a := r.put(0, memory.RecordTypeRawTurn, "node A")
	b := r.put(1, memory.RecordTypeRawTurn, "node B")
	mkNode := func(key string, anc memory.Anchor) graph.Node {
		return graph.Node{Key: key, Label: graph.LabelTimelineRecord, Anchored: graph.Anchored{Anchor: anc, ParticipantID: r.pid, Confidence: 1}}
	}
	if err := r.graph.Upsert(ctx,
		[]graph.Node{mkNode("rec:A", a), mkNode("rec:B", b)},
		[]graph.Edge{{Type: graph.EdgeCauses, From: "rec:A", To: "rec:B", Anchored: graph.Anchored{Anchor: a, ParticipantID: r.pid, Confidence: 1}}},
	); err != nil {
		t.Fatalf("upsert: %v", err)
	}

	page, err := r.ret.GraphToTimeline(ctx, graph.Query{SeedKey: "rec:A", EdgeType: graph.EdgeCauses, Limit: 10}, "")
	if err != nil {
		t.Fatalf("graph to timeline: %v", err)
	}
	if len(page.Evidence) != 1 || page.Evidence[0].Anchor.RecordID != b.RecordID {
		t.Fatalf("graph neighbour = %+v, want B", page.Evidence)
	}
	if page.Evidence[0].GraphRelations.Kind != memory.FieldPresent {
		t.Fatal("graph relations not present")
	}
}
