// Package metatest provides the shared meta.Store contract suite, run against
// every MetadataStore adapter (mem, postgres).
package metatest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// RunSuite executes the meta.Store contract against a store factory. Each call to
// newStore must return a fresh, empty store.
func RunSuite(t *testing.T, newStore func(t *testing.T) meta.Store) {
	t.Run("InitIsIdempotent", func(t *testing.T) { testInitIdempotent(t, newStore(t)) })
	t.Run("GetBatch", func(t *testing.T) { testGetBatch(t, newStore(t)) })
	t.Run("SetStageStatus", func(t *testing.T) { testSetStageStatus(t, newStore(t)) })
	t.Run("OldestPending", func(t *testing.T) { testOldestPending(t, newStore(t)) })
	t.Run("ListPending", func(t *testing.T) { testListPending(t, newStore(t)) })
	t.Run("ListPendingReadyExcludesBlockedAndStarvation", func(t *testing.T) { testListPendingReady(t, newStore(t)) })
	t.Run("EpisodeStageIsIndependent", func(t *testing.T) { testEpisodeStage(t, newStore(t)) })
	t.Run("EnrichmentStagesDefaultPendingAndIndependent", func(t *testing.T) { testEnrichmentStages(t, newStore(t)) })
	t.Run("ReinforcementDedupWindow", func(t *testing.T) { testReinforcement(t, newStore(t)) })
	t.Run("PromotionBudgetAndPriority", func(t *testing.T) { testPromotion(t, newStore(t)) })
}

// testReinforcement is the §13/M6 regression: a (anchor, signal) bumped within the dedup
// window is NOT re-counted, so a retried evidence batch cannot inflate the count.
func testReinforcement(t *testing.T, s meta.Store) {
	ctx := context.Background()
	a := anchorAt(0)
	mustInit(t, s, a)
	const window = int64(3_600_000_000) // 1h in micros

	at := base.UnixMicro()
	// First bump counts.
	if err := s.BumpReinforcement(ctx, []memory.Anchor{a}, "cited_in_answer", at, window); err != nil {
		t.Fatalf("bump 1: %v", err)
	}
	// A retry of the SAME (anchor, signal) within the window does NOT re-count.
	if err := s.BumpReinforcement(ctx, []memory.Anchor{a}, "cited_in_answer", at+1000, window); err != nil {
		t.Fatalf("bump 2: %v", err)
	}
	if c := mustGet(t, s, []memory.Anchor{a})[a].ReinforcementCount; c != 1 {
		t.Fatalf("count = %d after a retry within window, want 1 (dedup)", c)
	}
	// A DIFFERENT signal counts independently.
	if err := s.BumpReinforcement(ctx, []memory.Anchor{a}, "used_for_causal_chain", at+2000, window); err != nil {
		t.Fatalf("bump diff signal: %v", err)
	}
	// The SAME signal OUTSIDE the window counts again.
	if err := s.BumpReinforcement(ctx, []memory.Anchor{a}, "cited_in_answer", at+window+1, window); err != nil {
		t.Fatalf("bump outside window: %v", err)
	}
	if c := mustGet(t, s, []memory.Anchor{a})[a].ReinforcementCount; c != 3 {
		t.Fatalf("count = %d, want 3 (1 + diff signal + outside-window)", c)
	}

	// An anchor with NO processing_state row must NOT consume the dedup window: a bump before
	// InitProcessing is a no-op, and a real bump after init still counts (mem/postgres parity).
	ghost := anchorAt(99)
	if err := s.BumpReinforcement(ctx, []memory.Anchor{ghost}, "retrieved", at, window); err != nil {
		t.Fatalf("bump ghost: %v", err)
	}
	mustInit(t, s, ghost)
	if err := s.BumpReinforcement(ctx, []memory.Anchor{ghost}, "retrieved", at+10, window); err != nil {
		t.Fatalf("bump ghost after init: %v", err)
	}
	if c := mustGet(t, s, []memory.Anchor{ghost})[ghost].ReinforcementCount; c != 1 {
		t.Fatalf("ghost count = %d, want 1 (pre-init bump must not consume the window)", c)
	}
}

// testPromotion checks ListReinforced honors the threshold + limit (the per-cycle budget)
// and SetPriority flips a record out of the normal-priority candidate set.
func testPromotion(t *testing.T, s meta.Store) {
	ctx := context.Background()
	const window = int64(3_600_000_000)
	anchors := make([]memory.Anchor, 4)
	for i := range anchors {
		anchors[i] = anchorAt(i)
		mustInit(t, s, anchors[i])
		// Bump each i+1 times, each a distinct signal so all count (no dedup collisions).
		for j := 0; j <= i; j++ {
			at := base.UnixMicro() + int64(j)*(window+1)
			if err := s.BumpReinforcement(ctx, []memory.Anchor{anchors[i]}, "retrieved", at, window); err != nil {
				t.Fatalf("bump: %v", err)
			}
		}
	}
	// Threshold 2 → anchors[1..3] qualify (counts 2,3,4); budget 2 caps to the top 2.
	got, err := s.ListReinforced(ctx, 2, 2)
	if err != nil {
		t.Fatalf("list reinforced: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("list reinforced = %d, want 2 (budget cap)", len(got))
	}
	if got[0] != anchors[3] || got[1] != anchors[2] {
		t.Fatalf("not most-reinforced first: %v", got)
	}
	// Promote the top one; it leaves the normal-priority candidate set.
	if err := s.SetPriority(ctx, anchors[3], meta.PriorityUrgent); err != nil {
		t.Fatalf("set priority: %v", err)
	}
	got, _ = s.ListReinforced(ctx, 2, 10)
	for _, a := range got {
		if a == anchors[3] {
			t.Fatal("promoted record still in the normal-priority candidate set")
		}
	}
}

// testEnrichmentStages verifies the Phase-3 extraction + graph_sync stages init to
// pending, are tracked independently, and answer per-stage pending queries.
func testEnrichmentStages(t *testing.T, s meta.Store) {
	ctx := context.Background()
	a := anchorAt(0)
	mustInit(t, s, a)

	got := mustGet(t, s, []memory.Anchor{a})
	if got[a].ExtractionStatus != meta.StatusPending || got[a].GraphSyncStatus != meta.StatusPending {
		t.Fatalf("enrichment stages should init pending: %+v", got[a])
	}

	// Advance extraction; graph_sync (and vector) stay pending.
	if err := s.SetStageStatus(ctx, a, meta.StageExtraction, meta.StatusDone, ""); err != nil {
		t.Fatalf("set extraction done: %v", err)
	}
	got = mustGet(t, s, []memory.Anchor{a})
	if got[a].ExtractionStatus != meta.StatusDone || got[a].GraphSyncStatus != meta.StatusPending ||
		got[a].VectorStatus != meta.StatusPending {
		t.Fatalf("stages not independent: %+v", got[a])
	}
	if _, any, _ := s.OldestPending(ctx, meta.StageExtraction); any {
		t.Fatal("extraction reports pending after done")
	}
	if _, any, _ := s.OldestPending(ctx, meta.StageGraphSync); !any {
		t.Fatal("graph_sync should still be pending")
	}
	pending, _ := s.ListPending(ctx, meta.StageGraphSync, 10)
	if len(pending) != 1 || pending[0] != a {
		t.Fatalf("graph_sync ListPending = %v, want [%v]", pending, a)
	}
}

// testEpisodeStage verifies the episode stage is tracked independently of vector:
// advancing one does not move the other, and per-stage pending queries are scoped.
func testEpisodeStage(t *testing.T, s meta.Store) {
	ctx := context.Background()
	a := anchorAt(0)
	mustInit(t, s, a)

	// Complete the episode stage; vector stays pending.
	if err := s.SetStageStatus(ctx, a, meta.StageEpisode, meta.StatusDone, ""); err != nil {
		t.Fatalf("set episode done: %v", err)
	}
	got := mustGet(t, s, []memory.Anchor{a})
	if got[a].EpisodeStatus != meta.StatusDone || got[a].VectorStatus != meta.StatusPending {
		t.Fatalf("stages not independent: %+v", got[a])
	}
	// Episode stage has nothing pending; vector still does.
	if _, any, _ := s.OldestPending(ctx, meta.StageEpisode); any {
		t.Fatal("episode stage reports pending after done")
	}
	if _, any, _ := s.OldestPending(ctx, meta.StageVector); !any {
		t.Fatal("vector stage should still be pending")
	}
	pending, _ := s.ListPending(ctx, meta.StageEpisode, 10)
	if len(pending) != 0 {
		t.Fatalf("episode ListPending = %d, want 0", len(pending))
	}
}

func testInitIdempotent(t *testing.T, s meta.Store) {
	ctx := context.Background()
	a := anchorAt(0)
	mustInit(t, s, a)
	// Advance a stage, then re-init: the existing progress must not be clobbered.
	if err := s.SetStageStatus(ctx, a, meta.StageVector, meta.StatusDone, ""); err != nil {
		t.Fatalf("set status: %v", err)
	}
	mustInit(t, s, a)

	got := mustGet(t, s, []memory.Anchor{a})
	if got[a].VectorStatus != meta.StatusDone {
		t.Fatalf("re-init clobbered vector status: %v", got[a].VectorStatus)
	}
}

func testGetBatch(t *testing.T, s meta.Store) {
	a0, a1, missing := anchorAt(0), anchorAt(1), anchorAt(2)
	mustInit(t, s, a0)
	mustInit(t, s, a1)

	got := mustGet(t, s, []memory.Anchor{a0, a1, missing})
	if len(got) != 2 {
		t.Fatalf("get returned %d states, want 2 (missing omitted)", len(got))
	}
	if got[a0].VectorStatus != meta.StatusPending || got[a0].EpisodeStatus != meta.StatusPending ||
		got[a0].ConsolidationStatus != meta.StatusNotStarted {
		t.Fatalf("init defaults wrong: %+v", got[a0])
	}
	if _, ok := got[missing]; ok {
		t.Fatal("missing anchor should be absent from the result")
	}
}

func testSetStageStatus(t *testing.T, s meta.Store) {
	ctx := context.Background()
	a := anchorAt(0)
	mustInit(t, s, a)

	if err := s.SetStageStatus(ctx, a, meta.StageVector, meta.StatusFailed, "embedder down"); err != nil {
		t.Fatalf("set failed: %v", err)
	}
	got := mustGet(t, s, []memory.Anchor{a})
	if got[a].VectorStatus != meta.StatusFailed || got[a].LastError != "embedder down" {
		t.Fatalf("failed status/lasterror not recorded: %+v", got[a])
	}
}

func testOldestPending(t *testing.T, s meta.Store) {
	ctx := context.Background()
	a0, a1, a2 := anchorAt(0), anchorAt(1), anchorAt(2)
	mustInit(t, s, a1) // insert out of order
	mustInit(t, s, a0)
	mustInit(t, s, a2)

	oldest, any, err := s.OldestPending(ctx, meta.StageVector)
	if err != nil || !any {
		t.Fatalf("oldest pending: any=%v err=%v", any, err)
	}
	if !oldest.Equal(a0.Time()) {
		t.Fatalf("oldest pending = %v, want %v", oldest, a0.Time())
	}

	// Clear the two oldest; the third becomes oldest.
	_ = s.SetStageStatus(ctx, a0, meta.StageVector, meta.StatusDone, "")
	_ = s.SetStageStatus(ctx, a1, meta.StageVector, meta.StatusDone, "")
	oldest, _, _ = s.OldestPending(ctx, meta.StageVector)
	if !oldest.Equal(a2.Time()) {
		t.Fatalf("after clearing, oldest = %v, want %v", oldest, a2.Time())
	}

	// None pending -> any=false.
	_ = s.SetStageStatus(ctx, a2, meta.StageVector, meta.StatusDone, "")
	if _, any, _ := s.OldestPending(ctx, meta.StageVector); any {
		t.Fatal("OldestPending reports pending after all done")
	}
}

func testListPending(t *testing.T, s meta.Store) {
	ctx := context.Background()
	var anchors []memory.Anchor
	for i := range 5 {
		a := anchorAt(i)
		anchors = append(anchors, a)
		mustInit(t, s, a)
	}
	_ = s.SetStageStatus(ctx, anchors[0], meta.StageVector, meta.StatusDone, "")

	got, err := s.ListPending(ctx, meta.StageVector, 10)
	if err != nil {
		t.Fatalf("list pending: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("list pending returned %d, want 4 (one done)", len(got))
	}
	// Oldest-first, the done one excluded, full order verified (anchors[1..4]).
	for i, a := range got {
		if a != anchors[i+1] {
			t.Fatalf("list pending[%d] = %v, want %v", i, a, anchors[i+1])
		}
	}
	limited, _ := s.ListPending(ctx, meta.StageVector, 2)
	if len(limited) != 2 {
		t.Fatalf("limit not honored: got %d", len(limited))
	}
}

// testListPendingReady pins the non-starvation property beliefd relies on: a record
// pending the downstream stage but still BLOCKED upstream is excluded, so an OLDER
// blocked record cannot fill the window and shadow a NEWER ready one.
func testListPendingReady(t *testing.T, s meta.Store) {
	ctx := context.Background()
	// older (blocked): extraction still pending. newer (ready): extraction done.
	blocked := anchorAt(0)
	ready := anchorAt(1)
	mustInit(t, s, blocked)
	mustInit(t, s, ready)
	if err := s.SetStageStatus(ctx, ready, meta.StageExtraction, meta.StatusDone, ""); err != nil {
		t.Fatalf("set ready extraction done: %v", err)
	}
	// A plain belief-pending list returns BOTH (both belief-pending), oldest first —
	// so with limit 1 it would return only the blocked one (the starvation bug).
	plain, _ := s.ListPending(ctx, meta.StageBelief, 1)
	if len(plain) != 1 || plain[0] != blocked {
		t.Fatalf("precondition: ListPending(belief,1) = %v, want [blocked] (oldest)", plain)
	}
	// ListPendingReady excludes the blocked record entirely, so the ready one surfaces
	// even though it is newer — no starvation.
	got, err := s.ListPendingReady(ctx, meta.StageBelief, meta.StageExtraction, 1)
	if err != nil {
		t.Fatalf("list pending ready: %v", err)
	}
	if len(got) != 1 || got[0] != ready {
		t.Fatalf("ListPendingReady = %v, want [ready] (blocked excluded, no starvation)", got)
	}
	// Once the blocked record's extraction completes, it too becomes ready.
	if err := s.SetStageStatus(ctx, blocked, meta.StageExtraction, meta.StatusDone, ""); err != nil {
		t.Fatalf("unblock: %v", err)
	}
	got, _ = s.ListPendingReady(ctx, meta.StageBelief, meta.StageExtraction, 10)
	if len(got) != 2 {
		t.Fatalf("after unblock ListPendingReady = %d, want 2", len(got))
	}
}

// --- helpers ---

var base = time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC)

func anchorAt(minute int) memory.Anchor {
	return memory.NewAnchor(uuid.New(), base.Add(time.Duration(minute)*time.Minute))
}

func mustInit(t *testing.T, s meta.Store, a memory.Anchor) {
	t.Helper()
	if err := s.InitProcessing(context.Background(), a, meta.PriorityNormal); err != nil {
		t.Fatalf("init processing: %v", err)
	}
}

func mustGet(t *testing.T, s meta.Store, anchors []memory.Anchor) map[memory.Anchor]meta.ProcessingState {
	t.Helper()
	got, err := s.GetProcessingState(context.Background(), anchors)
	if err != nil {
		t.Fatalf("get processing state: %v", err)
	}
	return got
}
