package causald_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/causal"
	"github.com/dbblackdiamond/pensieve/internal/causald"
	"github.com/dbblackdiamond/pensieve/internal/causald/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/graphsync"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	causalmem "github.com/dbblackdiamond/pensieve/internal/repo/causal/mem"
	epmem "github.com/dbblackdiamond/pensieve/internal/repo/episode/mem"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

type fixture struct {
	ledger *memledger.Store
	meta   *metamem.Store
	causal *causalmem.Store
	outbox *graphsync.MemOutbox
	d      *causald.Daemon
	pid    uuid.UUID
	conv   uuid.UUID
}

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ledger := memledger.New()
	m := metamem.New()
	cs := causalmem.New(m)
	outbox := graphsync.NewMemOutbox()
	cs.SetOutbox(outbox)
	eps := epmem.New()
	d := causald.New(causald.Config{
		Timeline: ledger, Episodes: eps, Store: cs, Proc: m, Detector: rules.New(),
		Clock: func() time.Time { return base.Add(time.Hour) },
	})
	return &fixture{ledger: ledger, meta: m, causal: cs, outbox: outbox, d: d, pid: uuid.New(), conv: uuid.New()}
}

func (f *fixture) pendingEvents(t *testing.T) int {
	t.Helper()
	evs, err := f.outbox.Pending(context.Background(), 100)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	return len(evs)
}

// append writes a raw turn at the given minute and inits its processing row.
func (f *fixture) append(t *testing.T, minute int, content string) memory.Anchor {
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
		t.Fatalf("init processing: %v", err)
	}
	return a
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

func (f *fixture) causalStatus(t *testing.T, a memory.Anchor) meta.StageStatus {
	t.Helper()
	got, err := f.meta.GetProcessingState(context.Background(), []memory.Anchor{a})
	if err != nil {
		t.Fatalf("get state: %v", err)
	}
	return got[a].CausalLinkStatus
}

func TestFastPathBackReference(t *testing.T) {
	f := newFixture(t)
	a1 := f.append(t, 0, "I think we should use TimescaleDB as the backbone.")
	a2 := f.append(t, 1, "As I said earlier, TimescaleDB is the right call.")

	f.process(t, a1, a2)

	links := f.causal.All()
	if len(links) != 1 {
		t.Fatalf("got %d links, want 1: %+v", len(links), links)
	}
	l := links[0]
	if l.LinkType != causal.LinkBackReference {
		t.Fatalf("link type = %q, want back_reference", l.LinkType)
	}
	if l.Source != a2 || l.Target != a1 {
		t.Fatalf("direction wrong: source=%v target=%v (want source=a2 target=a1)", l.Source, l.Target)
	}
	if l.Source.TSMicros < l.Target.TSMicros {
		t.Fatal("direction invariant violated: source must be the later record")
	}
	if st := f.causalStatus(t, a2); st != meta.StatusDone {
		t.Fatalf("causal_link_status(a2) = %q, want done", st)
	}
	// Ledger-first: a causal_link_created record was appended.
	if n := countType(t, f, memory.RecordTypeCausalLink); n != 1 {
		t.Fatalf("got %d causal_link_created records, want 1", n)
	}
}

func TestNoSignalNoLink(t *testing.T) {
	f := newFixture(t)
	a1 := f.append(t, 0, "Let's talk about the weather.")
	a2 := f.append(t, 1, "It is sunny today.")
	f.process(t, a1, a2)

	if n := f.causal.LinkCount(); n != 0 {
		t.Fatalf("got %d links, want 0 (no explicit signal)", n)
	}
	if st := f.causalStatus(t, a2); st != meta.StatusDone {
		t.Fatalf("causal_link_status = %q, want done even with zero links", st)
	}
}

// TestOutOfOrderTargetHealsViaRevisit: B references A but B is processed before A is
// visible -> no link; once A lands, the cold-path Revisit links them (the §3 regression).
func TestOutOfOrderTargetHealsViaRevisit(t *testing.T) {
	f := newFixture(t)
	// B (later) referencing an earlier turn, processed while A is absent.
	b := f.append(t, 5, "As we discussed, the plan is set.")
	f.process(t, b)
	if n := f.causal.LinkCount(); n != 0 {
		t.Fatalf("got %d links before A is visible, want 0", n)
	}

	// A (earlier) now lands.
	a := f.append(t, 1, "The plan is to ship Phase 4.")
	_ = a

	// Cold-path revisit over the horizon re-examines B and now finds A.
	if err := f.d.Revisit(context.Background(), f.pid, base, base.Add(time.Hour)); err != nil {
		t.Fatalf("revisit: %v", err)
	}
	links := f.causal.All()
	if len(links) != 1 {
		t.Fatalf("after revisit got %d links, want 1", len(links))
	}
	if links[0].Source != b || links[0].Target != a {
		t.Fatalf("revisit linked wrong pair: %+v", links[0])
	}
}

func TestSyntheticSkip(t *testing.T) {
	f := newFixture(t)
	// A synthetic record (episode_start) appended directly; it is not a causal source.
	eid := uuid.New()
	rec := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: base,
		ParticipantID:  f.pid,
		ConversationID: f.conv,
		EpisodeID:      &eid,
		RecordType:     memory.RecordTypeEpisodeStart,
	}
	a, err := f.ledger.Append(context.Background(), rec)
	if err != nil {
		t.Fatalf("append synthetic: %v", err)
	}
	if err := f.meta.InitProcessing(context.Background(), a, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	f.process(t, a)

	if n := f.causal.LinkCount(); n != 0 {
		t.Fatalf("synthetic record produced %d links, want 0", n)
	}
	if st := f.causalStatus(t, a); st != meta.StatusDone {
		t.Fatalf("synthetic causal_link_status = %q, want done", st)
	}
}

func TestIdempotentReprocess(t *testing.T) {
	f := newFixture(t)
	a1 := f.append(t, 0, "Original point about backbones.")
	a2 := f.append(t, 1, "As I said earlier, backbones matter.")
	f.process(t, a1, a2)
	f.process(t, a1, a2) // re-process: done records skipped; deterministic id dedups
	if n := f.causal.LinkCount(); n != 1 {
		t.Fatalf("re-process left %d links, want 1", n)
	}
}

// TestRevisitDoesNotDuplicate: the cold-path Revisit must not re-append the
// causal_link_created record or re-emit the outbox event for a link it already wrote
// (else the graph churns and the outbox grows every sweep).
func TestRevisitDoesNotDuplicate(t *testing.T) {
	f := newFixture(t)
	a1 := f.append(t, 0, "We should use TimescaleDB.")
	a2 := f.append(t, 1, "As I said earlier, TimescaleDB it is.")
	f.process(t, a1, a2)

	if got := f.causal.LinkCount(); got != 1 {
		t.Fatalf("after fast path: %d links, want 1", got)
	}
	if got := f.pendingEvents(t); got != 1 {
		t.Fatalf("after fast path: %d outbox events, want 1", got)
	}
	markersBefore := countType(t, f, memory.RecordTypeCausalLink)

	// Two cold-path revisits over the whole window must add nothing.
	for i := range 2 {
		if err := f.d.Revisit(context.Background(), f.pid, base, base.Add(time.Hour)); err != nil {
			t.Fatalf("revisit %d: %v", i, err)
		}
	}
	if got := f.causal.LinkCount(); got != 1 {
		t.Fatalf("after revisits: %d links, want 1 (no duplicate)", got)
	}
	if got := f.pendingEvents(t); got != 1 {
		t.Fatalf("after revisits: %d outbox events, want 1 (no re-emit)", got)
	}
	if got := countType(t, f, memory.RecordTypeCausalLink); got != markersBefore {
		t.Fatalf("revisit appended %d extra causal_link_created records", got-markersBefore)
	}
}

// TestConcurrentFastAndColdNoDuplicate runs the fast path and the cold-path Revisit
// concurrently for the same record; the write mutex must keep Has+WriteLinks atomic
// so exactly one link and one outbox event result (no race-induced duplicate event).
func TestConcurrentFastAndColdNoDuplicate(t *testing.T) {
	f := newFixture(t)
	a1 := f.append(t, 0, "We should use TimescaleDB.")
	a2 := f.append(t, 1, "As I said earlier, TimescaleDB it is.")

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = f.d.ProcessBatch(context.Background(), []queue.EnrichmentTask{{Anchor: a1}, {Anchor: a2}})
		}()
		go func() { defer wg.Done(); _ = f.d.Revisit(context.Background(), f.pid, base, base.Add(time.Hour)) }()
	}
	wg.Wait()

	if got := f.causal.LinkCount(); got != 1 {
		t.Fatalf("concurrent runs left %d links, want 1", got)
	}
	if got := f.pendingEvents(t); got != 1 {
		t.Fatalf("concurrent runs left %d outbox events, want 1 (race not closed)", got)
	}
}

func countType(t *testing.T, f *fixture, rt memory.RecordType) int {
	t.Helper()
	recs, err := f.ledger.Window(context.Background(), f.pid, base.Add(-time.Hour), base.Add(2*time.Hour))
	if err != nil {
		t.Fatalf("window: %v", err)
	}
	n := 0
	for _, r := range recs {
		if r.RecordType == rt {
			n++
		}
	}
	return n
}
