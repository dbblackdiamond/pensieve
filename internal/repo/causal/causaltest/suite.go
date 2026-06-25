// Package causaltest provides the shared causal.Store contract suite, run against
// every adapter (mem, postgres). It pins the Phase-4 correctness invariants:
// deterministic-id idempotency (re-write leaves one link), causal_link_status
// ownership (the store flips it, not a separate call), and a bounded, cycle-safe
// causal_chain_replay (depth/confidence/cursor/cycle termination).
package causaltest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// Backend bundles the store under test, the meta.Store it flips causal_link_status
// into (so the suite can InitProcessing and read freshness back), and a LinkCount
// inspector.
type Backend struct {
	Store     causal.Store
	Meta      meta.Store
	LinkCount func() int
}

const detectorVersion = "rules-causal-v1"

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

// RunSuite executes the contract against a backend factory. Each call to
// newBackend must return a fresh, empty backend.
func RunSuite(t *testing.T, newBackend func(t *testing.T) Backend) {
	t.Run("WriteFlipsStatusAndPersists", func(t *testing.T) { testWrite(t, newBackend(t)) })
	t.Run("DeterministicIdIsIdempotent", func(t *testing.T) { testIdempotent(t, newBackend(t)) })
	t.Run("EmptyLinksStillMarksDone", func(t *testing.T) { testEmptyDone(t, newBackend(t)) })
	t.Run("ChainDepthBounded", func(t *testing.T) { testChainDepth(t, newBackend(t)) })
	t.Run("ChainConfidenceCutoff", func(t *testing.T) { testChainConfidence(t, newBackend(t)) })
	t.Run("ChainCycleTerminates", func(t *testing.T) { testChainCycle(t, newBackend(t)) })
	t.Run("ChainLimitCursor", func(t *testing.T) { testChainLimit(t, newBackend(t)) })
}

func testWrite(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	src := anchorAt(b, t, 2)
	tgt := anchorAt(b, t, 1)
	link := mkLink(pid, src, tgt, causal.LinkBackReference, 0.9)

	if err := b.Store.WriteLinks(ctx, src, []causal.Link{link}, nil); err != nil {
		t.Fatalf("write links: %v", err)
	}
	if b.LinkCount() != 1 {
		t.Fatalf("link count = %d, want 1", b.LinkCount())
	}
	if st := statusOf(t, b, src); st != meta.StatusDone {
		t.Fatalf("causal_link_status = %q, want done (single-writer)", st)
	}
}

func testIdempotent(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	src := anchorAt(b, t, 2)
	tgt := anchorAt(b, t, 1)
	link := mkLink(pid, src, tgt, causal.LinkBackReference, 0.9)

	// Same logical link written twice (re-drive / fast+cold both detect it).
	if err := b.Store.WriteLinks(ctx, src, []causal.Link{link}, nil); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	if err := b.Store.WriteLinks(ctx, src, []causal.Link{link}, nil); err != nil {
		t.Fatalf("write 2: %v", err)
	}
	if b.LinkCount() != 1 {
		t.Fatalf("deterministic-id re-write left %d links, want 1 (no duplicate)", b.LinkCount())
	}
}

func testEmptyDone(t *testing.T, b Backend) {
	ctx := context.Background()
	src := anchorAt(b, t, 1)
	if err := b.Store.WriteLinks(ctx, src, nil, nil); err != nil {
		t.Fatalf("write empty: %v", err)
	}
	if st := statusOf(t, b, src); st != meta.StatusDone {
		t.Fatalf("no-link record causal_link_status = %q, want done", st)
	}
	if b.LinkCount() != 0 {
		t.Fatalf("link count = %d, want 0", b.LinkCount())
	}
}

// testChainDepth builds a chain c3 -> c2 -> c1 -> c0 (each source links its
// immediate predecessor) and checks MaxDepth bounds the walk.
func testChainDepth(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	a := chainAnchors(b, t, 4)
	for i := 1; i < 4; i++ {
		writeLink(t, b, pid, a[i], a[i-1], causal.LinkContinuation, 0.9)
	}

	// Depth 1 from a[3]: only the first hop (a[3] -> a[2]).
	got, err := b.Store.Chain(ctx, a[3], causal.ChainOptions{MaxDepth: 1, Limit: 100})
	if err != nil {
		t.Fatalf("chain depth 1: %v", err)
	}
	if len(got) != 1 || got[0].Target != a[2] {
		t.Fatalf("depth-1 walk = %d links (%+v), want 1 hop to a[2]", len(got), got)
	}
	// Full depth: all three hops.
	got, _ = b.Store.Chain(ctx, a[3], causal.ChainOptions{MaxDepth: 10, Limit: 100})
	if len(got) != 3 {
		t.Fatalf("full walk = %d links, want 3", len(got))
	}
}

func testChainConfidence(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	a := chainAnchors(b, t, 3)
	writeLink(t, b, pid, a[2], a[1], causal.LinkContinuation, 0.95) // strong
	writeLink(t, b, pid, a[1], a[0], causal.LinkContinuation, 0.30) // weak

	got, err := b.Store.Chain(ctx, a[2], causal.ChainOptions{MaxDepth: 10, MinConfidence: 0.5, Limit: 100})
	if err != nil {
		t.Fatalf("chain: %v", err)
	}
	if len(got) != 1 || got[0].Target != a[1] {
		t.Fatalf("confidence-cut walk = %+v, want only the strong hop", got)
	}
}

// testChainCycle builds A -> B -> A and asserts the walk terminates.
func testChainCycle(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	a := chainAnchors(b, t, 2) // a[0] earlier, a[1] later
	writeLink(t, b, pid, a[1], a[0], causal.LinkContinuation, 0.9)
	// A back-edge a[0] -> a[1] (e.g. retrospective correction) forms a cycle.
	writeLink(t, b, pid, a[0], a[1], causal.LinkContinuation, 0.9)

	done := make(chan []causal.Link, 1)
	go func() {
		got, _ := b.Store.Chain(ctx, a[1], causal.ChainOptions{MaxDepth: 100, Limit: 100})
		done <- got
	}()
	select {
	case got := <-done:
		if len(got) == 0 {
			t.Fatal("cyclic walk returned no links")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cyclic walk did not terminate (cycle guard missing)")
	}
}

func testChainLimit(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	a := chainAnchors(b, t, 5)
	for i := 1; i < 5; i++ {
		writeLink(t, b, pid, a[i], a[i-1], causal.LinkContinuation, 0.9)
	}
	got, err := b.Store.Chain(ctx, a[4], causal.ChainOptions{MaxDepth: 100, Limit: 2})
	if err != nil {
		t.Fatalf("chain: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("limited walk = %d links, want exactly 2", len(got))
	}
}

// --- helpers ---

func mkLink(pid uuid.UUID, src, tgt memory.Anchor, lt causal.LinkType, conf float64) causal.Link {
	return causal.Link{
		CausalLinkID:  causal.DeterministicID(src, tgt, lt, detectorVersion),
		Source:        src,
		Target:        tgt,
		ParticipantID: pid,
		LinkType:      lt,
		Confidence:    conf,
		CreatedAt:     base,
	}
}

func writeLink(t *testing.T, b Backend, pid uuid.UUID, src, tgt memory.Anchor, lt causal.LinkType, conf float64) {
	t.Helper()
	if err := b.Store.WriteLinks(context.Background(), src, []causal.Link{mkLink(pid, src, tgt, lt, conf)}, nil); err != nil {
		t.Fatalf("write link: %v", err)
	}
}

func anchorAt(b Backend, t *testing.T, minute int) memory.Anchor {
	t.Helper()
	a := memory.NewAnchor(uuid.New(), base.Add(time.Duration(minute)*time.Minute))
	if err := b.Meta.InitProcessing(context.Background(), a, meta.PriorityNormal); err != nil {
		t.Fatalf("init processing: %v", err)
	}
	return a
}

// chainAnchors returns n anchors at minute 0..n-1 (index i is later than i-1).
func chainAnchors(b Backend, t *testing.T, n int) []memory.Anchor {
	out := make([]memory.Anchor, n)
	for i := range out {
		out[i] = anchorAt(b, t, i)
	}
	return out
}

func statusOf(t *testing.T, b Backend, a memory.Anchor) meta.StageStatus {
	t.Helper()
	got, err := b.Meta.GetProcessingState(context.Background(), []memory.Anchor{a})
	if err != nil {
		t.Fatalf("get processing state: %v", err)
	}
	return got[a].CausalLinkStatus
}
