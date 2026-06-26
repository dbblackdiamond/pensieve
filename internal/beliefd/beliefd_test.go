package beliefd_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/beliefd"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	beliefmem "github.com/dbblackdiamond/pensieve/internal/repo/belief/mem"
	enmem "github.com/dbblackdiamond/pensieve/internal/repo/enrichment/mem"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

type fixture struct {
	ledger *memledger.Store
	meta   *metamem.Store
	enrich *enmem.Store
	belief *beliefmem.Store
	d      *beliefd.Daemon
	pid    uuid.UUID
	conv   uuid.UUID
}

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ledger := memledger.New()
	m := metamem.New()
	en := enmem.New(m)
	bel := beliefmem.New(m)
	d := beliefd.New(beliefd.Config{
		Timeline: ledger, Claims: en, Store: bel, Proc: m,
		Clock: func() time.Time { return base.Add(24 * time.Hour) },
	})
	return &fixture{ledger: ledger, meta: m, enrich: en, belief: bel, d: d, pid: uuid.New(), conv: uuid.New()}
}

// appendTurn writes a raw turn and inits its processing row (extraction still pending).
func (f *fixture) appendTurn(t *testing.T, minute int, content string) memory.Anchor {
	t.Helper()
	rec := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: base.Add(time.Duration(minute) * time.Minute),
		ParticipantID:  f.pid,
		ConversationID: f.conv,
		TurnID:         uuid.New(),
		RecordType:     memory.RecordTypeRawTurn,
		Content:        content,
	}
	a, err := f.ledger.Append(context.Background(), rec)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := f.meta.InitProcessing(context.Background(), a, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	return a
}

// extract simulates enrichd: claims persisted + extraction_status flipped to done.
func (f *fixture) extract(t *testing.T, a memory.Anchor, claims ...enrichment.Claim) {
	t.Helper()
	ctx := context.Background()
	key := enrichment.JobKey{Anchor: a, Type: enrichment.JobExtract, ModelVersion: "stub"}
	job, claimed, err := f.enrich.ClaimJob(ctx, key, f.pid, base, time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim job: claimed=%v err=%v", claimed, err)
	}
	if err := f.enrich.WriteExtraction(ctx, job.ID, a, enrichment.Extraction{Claims: claims}, nil); err != nil {
		t.Fatalf("write extraction: %v", err)
	}
}

func (f *fixture) process(t *testing.T, anchors ...memory.Anchor) {
	t.Helper()
	tasks := make([]queue.EnrichmentTask, len(anchors))
	for i, a := range anchors {
		tasks[i] = queue.EnrichmentTask{Anchor: a}
	}
	if err := f.d.ProcessBatch(context.Background(), tasks); err != nil {
		t.Fatalf("process batch: %v", err)
	}
}

func (f *fixture) beliefStatus(t *testing.T, a memory.Anchor) meta.StageStatus {
	t.Helper()
	got, _ := f.meta.GetProcessingState(context.Background(), []memory.Anchor{a})
	return got[a].BeliefStatus
}

func claim(subj, pred, obj string) enrichment.Claim {
	return enrichment.Claim{Subject: subj, Predicate: pred, Object: obj, Confidence: 0.9}
}

func TestPromoteFunctionalClaim(t *testing.T) {
	f := newFixture(t)
	a := f.appendTurn(t, 0, "I live in Paris.")
	f.extract(t, a, claim("user", "lives_in", "Paris"))
	f.process(t, a)

	if f.belief.AssertionCount() != 1 {
		t.Fatalf("got %d assertions, want 1", f.belief.AssertionCount())
	}
	cur, _ := f.belief.Current(context.Background(), f.pid, "user")
	if len(cur) != 1 || cur[0].Object != "Paris" {
		t.Fatalf("current = %+v, want [Paris]", cur)
	}
	if st := f.beliefStatus(t, a); st != meta.StatusDone {
		t.Fatalf("belief_status = %q, want done", st)
	}
}

func TestGateDefersUntilExtractionDone(t *testing.T) {
	f := newFixture(t)
	a := f.appendTurn(t, 0, "I live in Paris.") // extraction still pending
	f.process(t, a)                             // gate: must NOT promote yet

	if f.belief.AssertionCount() != 0 {
		t.Fatalf("promoted %d assertions before extraction done, want 0", f.belief.AssertionCount())
	}
	if st := f.beliefStatus(t, a); st != meta.StatusPending {
		t.Fatalf("belief_status = %q, want pending (deferred)", st)
	}

	// Extraction completes; the pending-sweep re-drives it.
	f.extract(t, a, claim("user", "lives_in", "Paris"))
	if err := f.d.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if f.belief.AssertionCount() != 1 {
		t.Fatalf("after sweep got %d assertions, want 1", f.belief.AssertionCount())
	}
}

// TestSweepDoesNotStarveBehindBlockedRecord reproduces the dev-mode starvation: an
// OLDER record whose extraction is still pending must not block the sweep from
// promoting a NEWER record whose extraction is done. The dependency-aware sweep
// (ListPendingReady) excludes the blocked record entirely, so the ready one promotes.
func TestSweepDoesNotStarveBehindBlockedRecord(t *testing.T) {
	f := newFixture(t)
	blocked := f.appendTurn(t, 0, "I live in Paris.") // older, extraction NEVER completes
	ready := f.appendTurn(t, 1, "I work at Anthropic.")
	f.extract(t, ready, claim("user", "works_at", "Anthropic")) // newer, extraction done

	if err := f.d.Sweep(context.Background()); err != nil {
		t.Fatalf("sweep: %v", err)
	}

	// The ready record promoted despite the older blocked one ahead of it.
	if f.belief.AssertionCount() != 1 {
		t.Fatalf("got %d assertions, want 1 (ready promoted, not starved)", f.belief.AssertionCount())
	}
	if st := f.beliefStatus(t, ready); st != meta.StatusDone {
		t.Fatalf("ready belief_status = %q, want done", st)
	}
	// The blocked record is untouched (still pending; its extraction never finished).
	if st := f.beliefStatus(t, blocked); st != meta.StatusPending {
		t.Fatalf("blocked belief_status = %q, want pending (gated upstream)", st)
	}
}

func TestSupersessionOfFunctionalPredicate(t *testing.T) {
	f := newFixture(t)
	a1 := f.appendTurn(t, 0, "I live in Paris.")
	f.extract(t, a1, claim("user", "lives_in", "Paris"))
	f.process(t, a1)

	a2 := f.appendTurn(t, 120, "Actually I moved to Lyon.")
	f.extract(t, a2, claim("user", "lives_in", "Lyon"))
	f.process(t, a2)

	// Old kept (never deleted), current = Lyon.
	if f.belief.AssertionCount() != 2 {
		t.Fatalf("got %d assertions, want 2 (old kept)", f.belief.AssertionCount())
	}
	cur, _ := f.belief.Current(context.Background(), f.pid, "user")
	if len(cur) != 1 || cur[0].Object != "Lyon" {
		t.Fatalf("current = %+v, want [Lyon]", cur)
	}
	// Historical divergence: as-of a time inside the old interval -> Paris.
	t1 := base.Add(time.Hour)
	hist, _ := f.belief.AsOfValidTime(context.Background(), f.pid, "user", t1)
	if len(hist) != 1 || hist[0].Object != "Paris" {
		t.Fatalf("as-of T1 = %+v, want [Paris]", hist)
	}
}

// TestNonFunctionalIsAdditive: a multi-valued predicate ("likes") must NOT supersede
// (§13/F7) — liking coffee does not unset liking tea.
// TestMultipleClaimsAllPromotedStatusOnce: a record with several claims promotes
// every claim and flips belief_status=done exactly once, after all are written
// (the multi-claim status-flip fix).
func TestMultipleClaimsAllPromotedStatusOnce(t *testing.T) {
	f := newFixture(t)
	a := f.appendTurn(t, 0, "I like tea and I like coffee.")
	f.extract(t, a, claim("user", "likes", "tea"), claim("user", "likes", "coffee"))
	f.process(t, a)

	if f.belief.AssertionCount() != 2 {
		t.Fatalf("got %d assertions, want 2 (both claims promoted)", f.belief.AssertionCount())
	}
	if st := f.beliefStatus(t, a); st != meta.StatusDone {
		t.Fatalf("belief_status = %q, want done", st)
	}
}

func TestNonFunctionalIsAdditive(t *testing.T) {
	f := newFixture(t)
	a1 := f.appendTurn(t, 0, "I like tea.")
	f.extract(t, a1, claim("user", "likes", "tea"))
	f.process(t, a1)

	a2 := f.appendTurn(t, 60, "I like coffee.")
	f.extract(t, a2, claim("user", "likes", "coffee"))
	f.process(t, a2)

	cur, _ := f.belief.Current(context.Background(), f.pid, "user")
	if len(cur) != 2 {
		t.Fatalf("non-functional predicate: got %d active beliefs, want 2 (both kept)", len(cur))
	}
}
