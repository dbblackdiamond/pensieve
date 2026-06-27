package retrieval_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// TestKeysetCursorNoDupNoSkip pages through a window in limit-2 steps; with a concurrent
// append landing AFTER the cursor mid-iteration, the keyset cursor neither duplicates nor
// skips records.
func TestKeysetCursorNoDupNoSkip(t *testing.T) {
	r := newNRig(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		r.put(i, memory.RecordTypeRawTurn, string(rune('a'+i)))
	}

	seen := map[uuid.UUID]int{}
	cursor := ""
	pages := 0
	for {
		page, err := r.ret.TimelineWindow(ctx, r.pid, time.Time{}, time.Time{}, 2, cursor)
		if err != nil {
			t.Fatalf("page: %v", err)
		}
		for _, ev := range page.Evidence {
			seen[ev.Anchor.RecordID]++
		}
		pages++
		if pages == 1 {
			// Concurrent append after the first page (lands at the end, after the cursor).
			r.put(10, memory.RecordTypeRawTurn, "late")
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
		if pages > 20 {
			t.Fatal("cursor did not terminate")
		}
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("record %s seen %d times, want exactly 1 (no dup/skip)", id, n)
		}
	}
	if len(seen) < 5 {
		t.Fatalf("saw %d records, want >= 5", len(seen))
	}
}

func TestCursorCrossStrategyRejected(t *testing.T) {
	r := newNRig(t)
	ctx := context.Background()
	r.put(0, memory.RecordTypeRawTurn, "a")
	r.put(1, memory.RecordTypeRawTurn, "b")

	page, err := r.ret.TimelineWindow(ctx, r.pid, time.Time{}, time.Time{}, 1, "")
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	if page.NextCursor == "" {
		t.Fatal("expected a next cursor")
	}
	// Feeding a timeline_window cursor to conversation_replay must be rejected.
	if _, err := r.ret.ConversationReplay(ctx, r.pid, r.conv, time.Time{}, time.Time{}, 1, page.NextCursor); err == nil {
		t.Fatal("cross-strategy cursor accepted, want ErrBadCursor")
	}
	// A garbage cursor is rejected too.
	if _, err := r.ret.TimelineWindow(ctx, r.pid, time.Time{}, time.Time{}, 1, "!!!not-base64!!!"); err == nil {
		t.Fatal("malformed cursor accepted, want ErrBadCursor")
	}
}

// TestCausalCursorBoundedOnCycle pages a cyclic causal graph; the cursor stays a small fixed
// size across pages (it is a keyset, never a serialized visited set — §13/M5).
func TestCausalCursorBoundedOnCycle(t *testing.T) {
	r := newNRig(t)
	ctx := context.Background()
	a := r.put(0, memory.RecordTypeRawTurn, "a")
	b := r.put(1, memory.RecordTypeRawTurn, "b")
	c := r.put(2, memory.RecordTypeRawTurn, "c")
	mkLink := func(src, tgt memory.Anchor) causal.Link {
		return causal.Link{
			CausalLinkID: causal.DeterministicID(src, tgt, causal.LinkContinuation, "v1"),
			Source:       src, Target: tgt, ParticipantID: r.pid, LinkType: causal.LinkContinuation, Confidence: 0.9,
		}
	}
	// A cycle: c->b->a->c.
	for _, l := range []causal.Link{mkLink(c, b), mkLink(b, a), mkLink(a, c)} {
		if err := r.causal.WriteLinks(ctx, l.Source, []causal.Link{l}, nil); err != nil {
			t.Fatalf("write: %v", err)
		}
	}

	cursor := ""
	maxCursorLen := 0
	pages := 0
	total := 0
	for {
		page, err := r.ret.CausalChainReplay(ctx, c, causal.ChainOptions{MaxDepth: 100, Limit: 1}, cursor)
		if err != nil {
			t.Fatalf("chain page: %v", err)
		}
		total += len(page.Evidence)
		if len(page.NextCursor) > maxCursorLen {
			maxCursorLen = len(page.NextCursor)
		}
		pages++
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
		if pages > 50 {
			t.Fatal("causal cursor did not terminate on a cycle")
		}
	}
	if total == 0 {
		t.Fatal("cyclic chain returned nothing")
	}
	// The cursor is a small keyset (strategy + ts + uuid ~ <120 bytes base64), bounded
	// regardless of chain depth — never an O(n) visited set.
	if maxCursorLen > 160 {
		t.Fatalf("cursor grew to %d bytes — looks like a serialized visited set (§13/M5)", maxCursorLen)
	}
}
