package retrieval_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/embedd"
	"github.com/dbblackdiamond/pensieve/internal/embedd/embedder/stub"
	"github.com/dbblackdiamond/pensieve/internal/episoded"
	"github.com/dbblackdiamond/pensieve/internal/episoded/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	"github.com/dbblackdiamond/pensieve/internal/queue/memq"
	epmem "github.com/dbblackdiamond/pensieve/internal/repo/episode/mem"
	memmeta "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memsem "github.com/dbblackdiamond/pensieve/internal/repo/semantic/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
)

type rig struct {
	ledger *memledger.Store
	eps    *epmem.Store
	sem    *memsem.Store
	proc   *memmeta.Store
	q      *memq.Queue
	epd    *episoded.Daemon
	emd    *embedd.Daemon
	ret    *retrieval.Retriever
	p, c   uuid.UUID
}

func newRig(t *testing.T) *rig {
	t.Helper()
	ledger := memledger.New()
	eps := epmem.New()
	sem := memsem.New()
	proc := memmeta.New()
	q := memq.New()
	emb := stub.New(64)
	clock := func() time.Time { return time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC) }

	epd := episoded.New(episoded.Config{
		Resolver: ledger, Ledger: ledger, Episodes: eps, Proc: proc,
		Detector: rules.New(), IdleTimeout: 30 * time.Minute, Clock: clock,
	})
	emd := embedd.New(embedd.Config{Resolver: ledger, Embedder: emb, Store: sem, Proc: proc})
	ret := retrieval.New(retrieval.Config{
		Embedder: emb, Semantic: sem, Timeline: ledger, Episodes: eps, Proc: proc, Clock: clock,
	})
	return &rig{ledger: ledger, eps: eps, sem: sem, proc: proc, q: q, epd: epd, emd: emd, ret: ret, p: uuid.New(), c: uuid.New()}
}

// ingest appends a turn to the rig's default conversation and enqueues it.
func (r *rig) ingest(t *testing.T, ts time.Time, content string) {
	r.ingestConv(t, r.c, ts, content)
}

// ingestConv appends a turn to a specific conversation (mirrors ingestd, without
// the full client).
func (r *rig) ingestConv(t *testing.T, conv uuid.UUID, ts time.Time, content string) {
	t.Helper()
	ctx := context.Background()
	rec := &memory.TimelineRecord{
		RecordID: uuid.New(), TimestampStart: ts,
		ParticipantID: r.p, ConversationID: conv,
		RecordType: memory.RecordTypeRawTurn, Role: "user", Content: content,
	}
	a, err := r.ledger.Append(ctx, rec)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := r.proc.InitProcessing(ctx, a, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	if err := r.q.Enqueue(ctx, queue.EnrichmentTask{Anchor: a}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
}

// enrich drains the queue through both daemons (each as its own consumer group).
func (r *rig) enrich(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	epTasks, _ := r.q.Consume(ctx, episoded.ConsumerGroup, 100)
	if err := r.epd.ProcessBatch(ctx, epTasks); err != nil {
		t.Fatalf("episoded: %v", err)
	}
	emTasks, _ := r.q.Consume(ctx, embedd.ConsumerGroup, 100)
	if err := r.emd.ProcessBatch(ctx, emTasks); err != nil {
		t.Fatalf("embedd: %v", err)
	}
}

func rawTurns(recs []*memory.TimelineRecord) []string {
	var out []string
	for _, rec := range recs {
		if rec.RecordType == memory.RecordTypeRawTurn {
			out = append(out, rec.Content)
		}
	}
	return out
}

func TestSemanticToTimelineAndEpisode(t *testing.T) {
	r := newRig(t)
	base := time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC)
	// Topic A: timeseries databases.
	r.ingest(t, base, "discussing timeseries databases and hypertables")
	r.ingest(t, base.Add(5*time.Minute), "timeseries partitioning and hypertables chunks")
	// Explicit boundary → Topic B: italy vacation.
	r.ingest(t, base.Add(10*time.Minute), "lets switch topics to italy vacation planning")
	r.ingest(t, base.Add(12*time.Minute), "italy vacation rome beaches sightseeing")
	r.enrich(t)

	ctx := context.Background()

	// semantic_to_timeline: a timeseries query resolves to a topic-A record.
	ev, err := r.ret.SemanticToTimeline(ctx, r.p, "timeseries hypertables partitioning", 2)
	if err != nil {
		t.Fatalf("semantic_to_timeline: %v", err)
	}
	if len(ev) == 0 {
		t.Fatal("no timeline evidence")
	}
	if ev[0].SemanticScore.Kind != memory.FieldPresent {
		t.Fatalf("top hit has no semantic score: %v", ev[0].SemanticScore.Kind)
	}
	if ev[0].EpisodeID.Kind != memory.FieldAbsentNotApplicable {
		t.Fatalf("semantic_to_timeline must mark episode N/A, got %v", ev[0].EpisodeID.Kind)
	}
	if ev[0].Freshness.Vector != meta.StatusDone {
		t.Fatalf("enriched record should be vector-fresh, got %v", ev[0].Freshness.Vector)
	}
	if !containsAll(ev[0].Snippet, "timeseries") {
		t.Fatalf("top timeline hit is not topic-A: %q", ev[0].Snippet)
	}

	// semantic_to_episode: timeseries query replays the topic-A episode in order.
	matchA, err := r.ret.SemanticToEpisode(ctx, r.p, "timeseries hypertables", 4)
	if err != nil {
		t.Fatalf("semantic_to_episode A: %v", err)
	}
	if len(matchA) == 0 {
		t.Fatal("no episode match for topic A")
	}
	gotA := rawTurns(matchA[0].Records)
	if len(gotA) != 2 || !containsAll(gotA[0], "timeseries") || !containsAll(gotA[1], "partitioning") {
		t.Fatalf("topic-A episode replay wrong/unordered: %v", gotA)
	}

	// A vacation query replays a DIFFERENT, disjoint episode.
	matchB, err := r.ret.SemanticToEpisode(ctx, r.p, "italy vacation rome", 4)
	if err != nil {
		t.Fatalf("semantic_to_episode B: %v", err)
	}
	if len(matchB) == 0 {
		t.Fatal("no episode match for topic B")
	}
	if matchB[0].EpisodeID == matchA[0].EpisodeID {
		t.Fatal("topic A and B resolved to the same episode")
	}
	gotB := rawTurns(matchB[0].Records)
	if len(gotB) != 2 || !containsAll(gotB[0], "italy") {
		t.Fatalf("topic-B episode replay wrong: %v", gotB)
	}
}

// Episode replay must be conversation-scoped: a participant with two concurrent
// conversations whose turns interleave in time must not leak the other
// conversation's turns into an episode replay (contract §6.1).
func TestSemanticToEpisodeIsConversationScoped(t *testing.T) {
	r := newRig(t)
	base := time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC)
	convA := uuid.New()
	convB := uuid.New()
	// Interleaved timestamps across two conversations of the SAME participant.
	r.ingestConv(t, convA, base.Add(0*time.Minute), "convA timeseries hypertables databases")
	r.ingestConv(t, convB, base.Add(1*time.Minute), "convB italy vacation rome unrelated")
	r.ingestConv(t, convA, base.Add(2*time.Minute), "convA partitioning chunks timeseries")
	r.ingestConv(t, convB, base.Add(3*time.Minute), "convB beaches sightseeing florence")
	r.enrich(t)

	matches, err := r.ret.SemanticToEpisode(context.Background(), r.p, "timeseries hypertables", 4)
	if err != nil {
		t.Fatalf("semantic_to_episode: %v", err)
	}
	if len(matches) == 0 {
		t.Fatal("no episode match")
	}
	// The top match is convA's episode; its replay must contain ONLY convA turns.
	got := rawTurns(matches[0].Records)
	if len(got) != 2 {
		t.Fatalf("episode replay has %d turns, want 2 (conversation-scoped): %v", len(got), got)
	}
	for _, c := range got {
		if !containsAll(c, "convA") {
			t.Fatalf("episode replay leaked a non-convA turn: %q", c)
		}
	}
}

func TestReadYourWritesTail(t *testing.T) {
	r := newRig(t)
	base := time.Date(2026, 5, 11, 11, 59, 0, 0, time.UTC)
	// Ingest but DO NOT enrich: no vector, no episode yet.
	r.ingest(t, base, "what did I just say about pensieve")

	ctx := context.Background()

	// Semantic search misses the un-embedded tail.
	ev, err := r.ret.SemanticToTimeline(ctx, r.p, "pensieve", 5)
	if err != nil {
		t.Fatalf("semantic_to_timeline: %v", err)
	}
	if len(ev) != 0 {
		t.Fatalf("semantic search returned the un-embedded tail: %d hits", len(ev))
	}

	// Direct timeline read is complete, with projections marked AbsentPending.
	recent, err := r.ret.RecentWithFreshness(ctx, r.p, 10)
	if err != nil {
		t.Fatalf("recent: %v", err)
	}
	if len(recent) != 1 {
		t.Fatalf("direct read returned %d, want 1 (the tail is complete)", len(recent))
	}
	e := recent[0]
	if !containsAll(e.Snippet, "pensieve") {
		t.Fatalf("tail content missing: %q", e.Snippet)
	}
	if e.EpisodeID.Kind != memory.FieldAbsentPending {
		t.Fatalf("tail episode must be AbsentPending (not a false empty), got %v", e.EpisodeID.Kind)
	}
	if e.SemanticScore.Kind != memory.FieldAbsentNotApplicable {
		t.Fatalf("direct read semantic score must be N/A, got %v", e.SemanticScore.Kind)
	}
	if e.Freshness.Vector != meta.StatusPending || e.Freshness.Episode != meta.StatusPending {
		t.Fatalf("tail freshness should be pending/pending, got vec=%v epi=%v", e.Freshness.Vector, e.Freshness.Episode)
	}

	// After enrichment, the same direct read now resolves the episode.
	r.enrich(t)
	recent, _ = r.ret.RecentWithFreshness(ctx, r.p, 10)
	if recent[0].EpisodeID.Kind != memory.FieldPresent {
		t.Fatalf("after enrichment, episode should be Present, got %v", recent[0].EpisodeID.Kind)
	}
	if recent[0].Freshness.Episode != meta.StatusDone {
		t.Fatalf("after enrichment, episode freshness should be done, got %v", recent[0].Freshness.Episode)
	}
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		found := false
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
