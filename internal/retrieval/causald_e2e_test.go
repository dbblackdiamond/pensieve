package retrieval_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	causalrules "github.com/dbblackdiamond/pensieve/internal/causald/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/causald"
	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/queue"
)

// TestCausaldThenChainReplay wires the live-like local stack (rules detector + causald +
// shared causal store + retriever) and verifies a real detected link is walkable via
// causal_chain_replay — the path the e3 script exercises, which no other test covered.
func TestCausaldThenChainReplay(t *testing.T) {
	ctx := context.Background()
	r := newNRig(t) // ledger + procs + causal store + retriever, all sharing instances

	a1 := r.put(0, memory.RecordTypeRawTurn, "I think we should use TimescaleDB as the backbone.")
	a2 := r.put(1, memory.RecordTypeRawTurn, "As I said earlier, TimescaleDB is the right call.")

	cd := causald.New(causald.Config{
		Timeline: r.ledger, Store: r.causal, Proc: r.procs, Detector: causalrules.New(),
		Clock: func() time.Time { return tbase.Add(time.Hour) },
	})
	if err := cd.ProcessBatch(ctx, []queue.EnrichmentTask{{Anchor: a1}, {Anchor: a2}}); err != nil {
		t.Fatalf("causald: %v", err)
	}

	// Sanity: the link was actually written to the shared store.
	if n := r.causal.LinkCount(); n == 0 {
		t.Fatal("causald wrote no links — detector did not fire")
	}

	page, err := r.ret.CausalChainReplay(ctx, a2, causal.ChainOptions{MaxDepth: 5, Limit: 50}, "")
	if err != nil {
		t.Fatalf("causal_chain_replay: %v", err)
	}
	if len(page.Evidence) == 0 {
		t.Fatalf("chain empty — Chain(seed=%s/%d) found no link though LinkCount=%d", a2.RecordID, a2.TSMicros, r.causal.LinkCount())
	}
	var sawEarlier, sawRole bool
	for _, ev := range page.Evidence {
		if ev.Anchor.RecordID == a1.RecordID {
			sawEarlier = true
		}
		if ev.CausalRole.Kind == memory.FieldPresent {
			sawRole = true
		}
	}
	if !sawEarlier {
		t.Fatal("chain did not reach the earlier referenced record")
	}
	if !sawRole {
		t.Fatal("no hop carried a present causal_role")
	}
	_ = uuid.Nil
}
