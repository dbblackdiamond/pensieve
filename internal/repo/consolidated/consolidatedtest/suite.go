// Package consolidatedtest provides the shared consolidated.Store contract suite, run
// against every adapter (mem, postgres). It pins the Phase-5 correctness invariants the
// red-team found (spec §13): generation-monotonic idempotency (a changed-then-reverted
// content state advances generation and never collides with the superseded row — B2),
// UPDATE-old-before-INSERT-new under the partial unique index (re-consolidation never
// aborts / leaves two active rows — B1), supersede-never-delete (the old row stays,
// status=superseded, superseded_by_id set, content unchanged), and same-generation
// idempotency (a crash-retry of the same generation is a no-op).
package consolidatedtest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// Backend bundles the store under test with inspectors over its full row set.
type Backend struct {
	Store       consolidated.Store
	Count       func() int
	ActiveCount func(episodeID uuid.UUID) int
	All         func() []consolidated.ConsolidatedMemory
}

var base = time.Date(2026, 6, 26, 9, 0, 0, 0, time.UTC)

// RunSuite executes the contract against a backend factory. Each call to newBackend must
// return a fresh, empty backend.
func RunSuite(t *testing.T, newBackend func(t *testing.T) Backend) {
	t.Run("WriteAndActive", func(t *testing.T) { testWriteActive(t, newBackend(t)) })
	t.Run("SupersedeNeverDelete", func(t *testing.T) { testSupersede(t, newBackend(t)) })
	t.Run("SameGenerationIdempotent", func(t *testing.T) { testSameGen(t, newBackend(t)) })
	t.Run("GenerationMonotonicNoCollision", func(t *testing.T) { testMonotonic(t, newBackend(t)) })
	t.Run("ActivePerEpisodeUnique", func(t *testing.T) { testActiveUnique(t, newBackend(t)) })
}

func testWriteActive(t *testing.T, b Backend) {
	ctx := context.Background()
	ep := uuid.New()
	cm := mkCM(ep, 1, "sigA")
	if err := b.Store.WriteConsolidation(ctx, cm, nil); err != nil {
		t.Fatalf("write: %v", err)
	}
	got, ok, err := b.Store.ActiveForEpisode(ctx, ep)
	if err != nil || !ok {
		t.Fatalf("active for episode: ok=%v err=%v", ok, err)
	}
	if got.ConsolidatedMemoryID != cm.ConsolidatedMemoryID || got.Generation != 1 || got.ContentSignature != "sigA" {
		t.Fatalf("active row = %+v, want gen 1 sigA id %s", got, cm.ConsolidatedMemoryID)
	}
	if b.Count() != 1 {
		t.Fatalf("count = %d, want 1", b.Count())
	}
}

func testSupersede(t *testing.T, b Backend) {
	ctx := context.Background()
	ep := uuid.New()
	gen1 := mkCM(ep, 1, "sigA")
	gen2 := mkCM(ep, 2, "sigB")
	mustWrite(t, b, gen1)
	mustWrite(t, b, gen2)

	// Both rows retained; gen1 superseded (never deleted), content unchanged.
	if b.Count() != 2 {
		t.Fatalf("count = %d, want 2 (supersede never deletes)", b.Count())
	}
	old := findByID(b.All(), gen1.ConsolidatedMemoryID)
	if old == nil {
		t.Fatal("gen1 row missing (was deleted?)")
	}
	if old.Status != consolidated.StatusSuperseded {
		t.Fatalf("gen1 status = %q, want superseded", old.Status)
	}
	if old.SupersededByID == nil || *old.SupersededByID != gen2.ConsolidatedMemoryID {
		t.Fatalf("gen1 superseded_by = %v, want %s", old.SupersededByID, gen2.ConsolidatedMemoryID)
	}
	if old.ContentSignature != "sigA" {
		t.Fatalf("gen1 content_signature = %q, want unchanged sigA", old.ContentSignature)
	}
	active, _, _ := b.Store.ActiveForEpisode(ctx, ep)
	if active.Generation != 2 {
		t.Fatalf("active generation = %d, want 2", active.Generation)
	}
}

func testSameGen(t *testing.T, b Backend) {
	ctx := context.Background()
	ep := uuid.New()
	cm := mkCM(ep, 1, "sigA")
	mustWrite(t, b, cm)
	// Crash-retry of the SAME generation: ON CONFLICT DO NOTHING — no second row, no
	// self-supersession.
	if err := b.Store.WriteConsolidation(ctx, cm, nil); err != nil {
		t.Fatalf("re-write same gen: %v", err)
	}
	if b.Count() != 1 {
		t.Fatalf("count = %d after same-gen re-drive, want 1", b.Count())
	}
	if b.ActiveCount(ep) != 1 {
		t.Fatalf("active count = %d, want 1", b.ActiveCount(ep))
	}
	got, ok, _ := b.Store.ActiveForEpisode(ctx, ep)
	if !ok || got.Status != consolidated.StatusActive {
		t.Fatalf("row not active after same-gen re-drive: %+v", got)
	}
}

// testMonotonic is the §13/B2 regression: a content state that recurs (gen1's sigA) must
// NOT resurrect or collide with the superseded gen1 row — a fresh generation always wins.
func testMonotonic(t *testing.T, b Backend) {
	ctx := context.Background()
	ep := uuid.New()
	mustWrite(t, b, mkCM(ep, 1, "sigA")) // active gen1
	mustWrite(t, b, mkCM(ep, 2, "sigB")) // supersede gen1, active gen2
	// Revert: content returns to sigA, but as a NEW generation (3), NOT a resurrected gen1.
	gen3 := mkCM(ep, 3, "sigA")
	mustWrite(t, b, gen3)

	if b.ActiveCount(ep) != 1 {
		t.Fatalf("active count = %d after revert, want exactly 1", b.ActiveCount(ep))
	}
	active, ok, _ := b.Store.ActiveForEpisode(ctx, ep)
	if !ok || active.Generation != 3 || active.ConsolidatedMemoryID != gen3.ConsolidatedMemoryID {
		t.Fatalf("active = gen %d id %s, want gen 3 id %s (not a resurrected gen1)", active.Generation, active.ConsolidatedMemoryID, gen3.ConsolidatedMemoryID)
	}
	if b.Count() != 3 {
		t.Fatalf("count = %d, want 3 (gen1, gen2 superseded; gen3 active)", b.Count())
	}
	// gen1 (the recurred-content row) stays superseded — never resurrected.
	old := findByID(b.All(), consolidated.DeterministicID(ep, 1))
	if old == nil || old.Status != consolidated.StatusSuperseded {
		t.Fatalf("gen1 should remain superseded, got %+v", old)
	}
}

func testActiveUnique(t *testing.T, b Backend) {
	ctx := context.Background()
	ep := uuid.New()
	for g := 1; g <= 5; g++ {
		mustWrite(t, b, mkCM(ep, g, sig(g)))
		if b.ActiveCount(ep) != 1 {
			t.Fatalf("after gen %d: active count = %d, want exactly 1", g, b.ActiveCount(ep))
		}
	}
	active, _, _ := b.Store.ActiveForEpisode(ctx, ep)
	if active.Generation != 5 {
		t.Fatalf("final active generation = %d, want 5", active.Generation)
	}
}

// --- helpers ---

func mkCM(episodeID uuid.UUID, gen int, signature string) consolidated.ConsolidatedMemory {
	return consolidated.ConsolidatedMemory{
		ConsolidatedMemoryID: consolidated.DeterministicID(episodeID, gen),
		EpisodeID:            episodeID,
		Generation:           gen,
		ParticipantID:        uuid.New(),
		ConversationID:       uuid.New(),
		ContentSignature:     signature,
		SummaryAnchor:        memory.NewAnchor(uuid.New(), base.Add(time.Duration(gen)*time.Minute)),
		Topics:               []string{"t1", "t2"},
		RetentionTier:        consolidated.TierRecent,
		CreatedAt:            base.Add(time.Duration(gen) * time.Minute),
	}
}

func mustWrite(t *testing.T, b Backend, cm consolidated.ConsolidatedMemory) {
	t.Helper()
	if err := b.Store.WriteConsolidation(context.Background(), cm, nil); err != nil {
		t.Fatalf("write gen %d: %v", cm.Generation, err)
	}
}

func findByID(rows []consolidated.ConsolidatedMemory, id uuid.UUID) *consolidated.ConsolidatedMemory {
	for i := range rows {
		if rows[i].ConsolidatedMemoryID == id {
			return &rows[i]
		}
	}
	return nil
}

func sig(g int) string { return fmt.Sprintf("sig%d", g) }
