package retrieval_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	consum "github.com/dbblackdiamond/pensieve/internal/consolidated/summarizer/stub"
	"github.com/dbblackdiamond/pensieve/internal/embedd"
	embstub "github.com/dbblackdiamond/pensieve/internal/embedd/embedder/stub"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/episoded"
	epdrules "github.com/dbblackdiamond/pensieve/internal/episoded/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	beliefmem "github.com/dbblackdiamond/pensieve/internal/repo/belief/mem"
	causalmem "github.com/dbblackdiamond/pensieve/internal/repo/causal/mem"
	conmem "github.com/dbblackdiamond/pensieve/internal/repo/consolidated/mem"
	epmem "github.com/dbblackdiamond/pensieve/internal/repo/episode/mem"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	semmem "github.com/dbblackdiamond/pensieve/internal/repo/semantic/mem"
	tlmem "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
)

// fenv is the in-repo "orchestrator stand-in" (§9): the full local stack an external Query
// Orchestrator would compose, used to prove the four §18 example flows are satisfiable by
// composing Pensieve's primitives.
type fenv struct {
	ledger *tlmem.Store
	procs  *metamem.Store
	eps    *epmem.Store
	sem    *semmem.Store
	causal *causalmem.Store
	belief *beliefmem.Store
	cons   *conmem.Store
	q      *memq.Queue
	epd    *episoded.Daemon
	emd    *embedd.Daemon
	cond   *consolidated.Daemon
	ret    *retrieval.Retriever
	pid    uuid.UUID
	conv   uuid.UUID
	clock  func() time.Time
}

func newFenv(t *testing.T) *fenv {
	t.Helper()
	now := time.Date(2026, 6, 26, 18, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	ledger := tlmem.New()
	procs := metamem.New()
	eps := epmem.New()
	sem := semmem.New()
	emb := embstub.New(64)
	causalS := causalmem.New(procs)
	beliefS := beliefmem.New(procs)
	consS := conmem.New()

	epd := episoded.New(episoded.Config{
		Resolver: ledger, Ledger: ledger, Episodes: eps, Proc: procs,
		Detector: epdrules.New(), IdleTimeout: time.Minute, Clock: clock,
	})
	emd := embedd.New(embedd.Config{Resolver: ledger, Embedder: emb, Store: sem, Proc: procs})
	cond := consolidated.New(consolidated.Config{
		Episodes: eps, Timeline: ledger, Store: consS, Summarizer: consum.New(),
		Lease: consolidated.NewMemLease(), Watermark: time.Minute, Clock: clock,
	})
	ret := retrieval.New(retrieval.Config{
		Embedder: emb, Semantic: sem, Timeline: ledger, Episodes: eps, Proc: procs,
		Causal: causalS, Belief: beliefS, EpisodeByID: eps, Consolidated: consS, Clock: clock,
	})
	return &fenv{
		ledger: ledger, procs: procs, eps: eps, sem: sem, causal: causalS, belief: beliefS,
		cons: consS, q: memq.New(), epd: epd, emd: emd, cond: cond, ret: ret,
		pid: uuid.New(), conv: uuid.New(), clock: clock,
	}
}

func (e *fenv) ingest(t *testing.T, min int, content string) memory.Anchor {
	t.Helper()
	ctx := context.Background()
	rec := &memory.TimelineRecord{
		RecordID: uuid.New(), TimestampStart: e.clock().Add(time.Duration(min) * time.Minute),
		ParticipantID: e.pid, ConversationID: e.conv,
		RecordType: memory.RecordTypeRawTurn, Role: "user", Content: content,
	}
	a, err := e.ledger.Append(ctx, rec)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := e.procs.InitProcessing(ctx, a, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	if err := e.q.Enqueue(ctx, queue.EnrichmentTask{Anchor: a}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return a
}

// enrich drains episoded + embedd so episodes and vectors exist.
func (e *fenv) enrich(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	epTasks, _ := e.q.Consume(ctx, episoded.ConsumerGroup, 1000)
	if err := e.epd.ProcessBatch(ctx, epTasks); err != nil {
		t.Fatalf("episoded: %v", err)
	}
	emTasks, _ := e.q.Consume(ctx, embedd.ConsumerGroup, 1000)
	if err := e.emd.ProcessBatch(ctx, emTasks); err != nil {
		t.Fatalf("embedd: %v", err)
	}
}

// Test_18_1_TemporalReplay: semantic → episode_replay (§18.1). A semantic query yields an
// episode pointer that replays in order.
func Test_18_1_TemporalReplay(t *testing.T) {
	e := newFenv(t)
	e.ingest(t, 0, "let's discuss the Pensieve timeseries backbone")
	e.ingest(t, 1, "the timeline is the source of truth for episodic memory")
	e.enrich(t)

	matches, err := e.ret.SemanticToEpisode(context.Background(), e.pid, "timeseries backbone timeline", 5)
	if err != nil {
		t.Fatalf("semantic to episode: %v", err)
	}
	if len(matches) == 0 {
		t.Fatal("no episode matches for the topic")
	}
	// Compose: replay the matched episode through the normalized primitive, in order.
	page, err := e.ret.EpisodeReplay(context.Background(), matches[0].EpisodeID, 50, "")
	if err != nil {
		t.Fatalf("episode replay: %v", err)
	}
	if len(page.Evidence) < 2 {
		t.Fatalf("episode replay returned %d records, want >= 2", len(page.Evidence))
	}
	for i := 1; i < len(page.Evidence); i++ {
		if page.Evidence[i].Anchor.TSMicros < page.Evidence[i-1].Anchor.TSMicros {
			t.Fatal("episode replay not in chronological order")
		}
	}
}

// TestSemanticToEpisodeReplayEndpoint covers the normalized semantic_to_episode_replay
// primitive (§17.7) the API exposes: a semantic query replays the matched episode in order.
func TestSemanticToEpisodeReplayEndpoint(t *testing.T) {
	e := newFenv(t)
	e.ingest(t, 0, "let's discuss the Pensieve timeseries backbone")
	e.ingest(t, 1, "the timeline is the source of truth")
	e.enrich(t)

	page, err := e.ret.SemanticToEpisodeReplay(context.Background(), e.pid, "timeseries backbone timeline", 5, 50, "")
	if err != nil {
		t.Fatalf("semantic_to_episode_replay: %v", err)
	}
	if len(page.Evidence) < 2 {
		t.Fatalf("evidence = %d, want >= 2 episode records", len(page.Evidence))
	}
	for _, ev := range page.Evidence {
		if ev.Source != "semantic_to_episode_replay" {
			t.Fatalf("source = %q, want semantic_to_episode_replay", ev.Source)
		}
	}
	for i := 1; i < len(page.Evidence); i++ {
		if page.Evidence[i].Anchor.TSMicros < page.Evidence[i-1].Anchor.TSMicros {
			t.Fatal("not chronological")
		}
	}
}

// TestSemanticToTimelineSurfacesTombstoned is the §13/M4 / B1 regression: a semantic hit on a
// retention-tiered record surfaces as AbsentTombstoned, not silently dropped.
func TestSemanticToTimelineSurfacesTombstoned(t *testing.T) {
	e := newFenv(t)
	a := e.ingest(t, 0, "ephemeral chatter to be tiered out")
	e.enrich(t)
	if err := e.ledger.Tombstone(context.Background(), a, "old"); err != nil {
		t.Fatalf("tombstone: %v", err)
	}
	ev, err := e.ret.SemanticToTimeline(context.Background(), e.pid, "ephemeral chatter tiered", 5)
	if err != nil {
		t.Fatalf("semantic_to_timeline: %v", err)
	}
	var found bool
	for _, x := range ev {
		if x.Anchor.RecordID == a.RecordID {
			found = true
			if x.ResolveKind != memory.ResolveTombstoned {
				t.Fatalf("tombstoned hit ResolveKind = %v, want Tombstoned", x.ResolveKind)
			}
			if x.Snippet != "" {
				t.Fatalf("tombstoned hit leaked content %q", x.Snippet)
			}
		}
	}
	if !found {
		t.Fatal("tombstoned semantic hit was DROPPED — §13/M4 violation")
	}
}

// Test_18_2_CausalQuestion: semantic → causal_chain (§18.2). Resolve a decision, follow
// causal links backward, replay the chain in time order.
func Test_18_2_CausalQuestion(t *testing.T) {
	e := newFenv(t)
	earlier := e.ingest(t, 0, "we evaluated several storage backbones")
	decision := e.ingest(t, 1, "we decided the timeseries DB should be the backbone")
	e.enrich(t)

	// Seed the causal link the causal linker would produce (decision back-references the
	// earlier discussion).
	link := causal.Link{
		CausalLinkID: causal.DeterministicID(decision, earlier, causal.LinkBackReference, "v1"),
		Source:       decision, Target: earlier, ParticipantID: e.pid,
		LinkType: causal.LinkBackReference, Confidence: 0.9,
	}
	if err := e.causal.WriteLinks(context.Background(), decision, []causal.Link{link}, nil); err != nil {
		t.Fatalf("write link: %v", err)
	}

	// Compose: find the decision semantically, follow the chain backward.
	hits, err := e.ret.SemanticToTimeline(context.Background(), e.pid, "decided timeseries backbone", 3)
	if err != nil || len(hits) == 0 {
		t.Fatalf("semantic seed: hits=%d err=%v", len(hits), err)
	}
	page, err := e.ret.CausalChainReplay(context.Background(), decision, causal.ChainOptions{MaxDepth: 5, Limit: 50}, "")
	if err != nil {
		t.Fatalf("causal chain: %v", err)
	}
	var sawEarlier bool
	for _, ev := range page.Evidence {
		if ev.Anchor.RecordID == earlier.RecordID {
			sawEarlier = true
			if ev.CausalRole.Kind != memory.FieldPresent {
				t.Fatal("chain hop missing causal role")
			}
		}
	}
	if !sawEarlier {
		t.Fatal("causal chain did not reach the earlier discussion")
	}
}

// Test_18_3_CurrentBelief: current belief (§18.3). Active vs superseded resolves to the
// current value.
func Test_18_3_CurrentBelief(t *testing.T) {
	e := newFenv(t)
	ctx := context.Background()
	src := e.ingest(t, 0, "importance scoring should happen at write time")
	e.enrich(t)

	old := belief.Assertion{
		ClaimID: uuid.New(), Source: src, ParticipantID: e.pid,
		Subject: "importance_scoring", Predicate: "current_status", Object: "write_time",
		ValidFrom: e.clock(), ValidUntil: memory.MaxTime, Status: belief.StatusActive,
	}
	oldRev := belief.Revision{
		RevisionID: uuid.New(), ClaimID: old.ClaimID, ParticipantID: e.pid,
		Subject: old.Subject, Predicate: old.Predicate, Object: old.Object,
		ChangeType: belief.ChangeCreated, NewStatus: belief.StatusActive,
		DecisionTime: e.clock(), EvidenceAnchor: src,
	}
	if err := e.belief.PromoteClaim(ctx, old, oldRev, []enrichment.GraphSyncEvent{}); err != nil {
		t.Fatalf("promote old: %v", err)
	}
	// Supersede: the position changes to store-first.
	src2 := e.ingest(t, 5, "actually, store first and decide salience later")
	newA := belief.Assertion{
		ClaimID: uuid.New(), Source: src2, ParticipantID: e.pid,
		Subject: "importance_scoring", Predicate: "current_status", Object: "store_first",
		ValidFrom: e.clock().Add(5 * time.Minute), ValidUntil: memory.MaxTime, Status: belief.StatusActive,
	}
	newRev := belief.Revision{
		RevisionID: uuid.New(), ClaimID: newA.ClaimID, ParticipantID: e.pid,
		Subject: newA.Subject, Predicate: newA.Predicate, Object: newA.Object,
		ChangeType: belief.ChangeSuperseded, NewStatus: belief.StatusActive,
		DecisionTime: e.clock().Add(5 * time.Minute), EvidenceAnchor: src2,
	}
	if err := e.belief.Supersede(ctx, old.ClaimID, e.clock().Add(5*time.Minute), newA, newRev, []enrichment.GraphSyncEvent{}); err != nil {
		t.Fatalf("supersede: %v", err)
	}

	page, err := e.ret.BeliefStateResolution(ctx, e.pid, "importance_scoring", retrieval.BeliefCurrent, time.Time{}, 10)
	if err != nil {
		t.Fatalf("current belief: %v", err)
	}
	if len(page.Evidence) != 1 {
		t.Fatalf("current belief = %d items, want 1 (the non-superseded)", len(page.Evidence))
	}
	if page.Evidence[0].Snippet != "importance_scoring current_status store_first" {
		t.Fatalf("current belief = %q, want the store_first value", page.Evidence[0].Snippet)
	}
}

// Test_18_4_Evolution: evolution over time (§18.4) via the EvolutionRetrieval composition.
func Test_18_4_Evolution(t *testing.T) {
	e := newFenv(t)
	ctx := context.Background()
	e.ingest(t, 0, "first design: importance scored at write time")
	e.ingest(t, 60, "later we moved to store-first salience")
	e.enrich(t)

	// A belief revision history for the subject, both decisions in the PAST relative to the
	// fixed clock so the as-known-at-now view (which excludes future decisions) sees both.
	t1 := e.clock().Add(-2 * time.Hour)
	t2 := e.clock().Add(-1 * time.Hour)
	rev1 := belief.Revision{
		RevisionID: uuid.New(), ClaimID: uuid.New(), ParticipantID: e.pid,
		Subject: "architecture", Predicate: "current_status", Object: "write_time_scoring",
		ChangeType: belief.ChangeCreated, NewStatus: belief.StatusActive,
		DecisionTime: t1, EvidenceAnchor: memory.NewAnchor(uuid.New(), t1),
	}
	rev2 := belief.Revision{
		RevisionID: uuid.New(), ClaimID: uuid.New(), ParticipantID: e.pid,
		Subject: "architecture", Predicate: "current_status", Object: "store_first",
		ChangeType: belief.ChangeSuperseded, NewStatus: belief.StatusActive,
		DecisionTime: t2, EvidenceAnchor: memory.NewAnchor(uuid.New(), t2),
	}
	a1 := belief.Assertion{ClaimID: rev1.ClaimID, Source: rev1.EvidenceAnchor, ParticipantID: e.pid, Subject: "architecture", Predicate: "current_status", Object: "write_time_scoring", ValidFrom: t1, ValidUntil: t2, Status: belief.StatusSuperseded}
	a2 := belief.Assertion{ClaimID: rev2.ClaimID, Source: rev2.EvidenceAnchor, ParticipantID: e.pid, Subject: "architecture", Predicate: "current_status", Object: "store_first", ValidFrom: t2, ValidUntil: memory.MaxTime, Status: belief.StatusActive}
	if err := e.belief.PromoteClaim(ctx, a1, rev1, nil); err != nil {
		t.Fatalf("promote 1: %v", err)
	}
	if err := e.belief.PromoteClaim(ctx, a2, rev2, nil); err != nil {
		t.Fatalf("promote 2: %v", err)
	}

	page, err := e.ret.EvolutionRetrieval(ctx, e.pid, "architecture importance scoring design", "architecture", 10)
	if err != nil {
		t.Fatalf("evolution: %v", err)
	}
	if len(page.Evidence) < 2 {
		t.Fatalf("evolution returned %d items, want >= 2 temporally-separated", len(page.Evidence))
	}
	// Temporally ordered.
	for i := 1; i < len(page.Evidence); i++ {
		if page.Evidence[i].Anchor.TSMicros < page.Evidence[i-1].Anchor.TSMicros {
			t.Fatal("evolution evidence not chronological")
		}
	}
	// Both belief snapshots are present (the evolution).
	var sawOld, sawNew bool
	for _, ev := range page.Evidence {
		if ev.Snippet == "architecture current_status write_time_scoring" {
			sawOld = true
		}
		if ev.Snippet == "architecture current_status store_first" {
			sawNew = true
		}
	}
	if !sawOld || !sawNew {
		t.Fatalf("evolution missing a belief snapshot: old=%v new=%v", sawOld, sawNew)
	}
}

// TestTimelineDiff checks the timeline_diff composition surfaces records appended in a window.
func TestTimelineDiff(t *testing.T) {
	e := newFenv(t)
	e.ingest(t, 0, "before the window")
	mid := e.ingest(t, 10, "inside the window")
	e.ingest(t, 100, "after the window")
	e.enrich(t)

	from := e.clock().Add(5 * time.Minute)
	to := e.clock().Add(50 * time.Minute)
	page, err := e.ret.TimelineDiff(context.Background(), e.pid, "", from, to, 50, "")
	if err != nil {
		t.Fatalf("timeline diff: %v", err)
	}
	var sawMid, sawOther bool
	for _, ev := range page.Evidence {
		if ev.Anchor.RecordID == mid.RecordID {
			sawMid = true
		}
		if ev.RecordType == memory.RecordTypeRawTurn && ev.Anchor.RecordID != mid.RecordID {
			sawOther = true
		}
	}
	if !sawMid {
		t.Fatal("timeline_diff missed the in-window record")
	}
	if sawOther {
		t.Fatal("timeline_diff surfaced an out-of-window record")
	}
	_ = episode.StatusOpen // keep the episode import (membership wiring)
	_ = consolidated.TierRecent
}
