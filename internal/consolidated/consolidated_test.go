package consolidated_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	stubsum "github.com/dbblackdiamond/pensieve/internal/consolidated/summarizer/stub"
	"github.com/dbblackdiamond/pensieve/internal/enrichment"
	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	conmem "github.com/dbblackdiamond/pensieve/internal/repo/consolidated/mem"
	epmem "github.com/dbblackdiamond/pensieve/internal/repo/episode/mem"
	tlmem "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

var base = time.Date(2026, 6, 26, 9, 0, 0, 0, time.UTC)

type harness struct {
	ledger *tlmem.Store
	eps    *epmem.Store
	cons   *conmem.Store
	daemon *consolidated.Daemon
	pid    uuid.UUID
	conv   uuid.UUID
	t      *testing.T
}

func newHarness(t *testing.T, sum consolidated.Summarizer, store consolidated.Store) *harness {
	t.Helper()
	ledger := tlmem.New()
	eps := epmem.New()
	cons, _ := store.(*conmem.Store)
	if store == nil {
		c := conmem.New()
		store = c
		cons = c
	}
	d := consolidated.New(consolidated.Config{
		Episodes:   eps,
		Timeline:   ledger,
		Store:      store,
		Summarizer: sum,
		Lease:      consolidated.NewMemLease(),
		Watermark:  30 * time.Minute,
		Clock:      func() time.Time { return base.Add(24 * time.Hour) }, // "now" well past the episode
	})
	return &harness{ledger: ledger, eps: eps, cons: cons, daemon: d, pid: uuid.New(), conv: uuid.New(), t: t}
}

// appendTurn appends a raw_turn at minute `min` and returns its anchor.
func (h *harness) appendTurn(min int, content string) memory.Anchor {
	h.t.Helper()
	a, err := h.ledger.Append(context.Background(), &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: base.Add(time.Duration(min) * time.Minute),
		ParticipantID:  h.pid,
		ConversationID: h.conv,
		TurnID:         uuid.New(),
		RecordType:     memory.RecordTypeRawTurn,
		Role:           "user",
		Content:        content,
	})
	if err != nil {
		h.t.Fatalf("append turn: %v", err)
	}
	return a
}

// closedEpisode creates a closed episode spanning [startMin, endMin).
func (h *harness) closedEpisode(startMin, endMin int) uuid.UUID {
	h.t.Helper()
	id := uuid.New()
	start := base.Add(time.Duration(startMin) * time.Minute)
	end := base.Add(time.Duration(endMin) * time.Minute)
	if err := h.eps.Create(context.Background(), &episode.Episode{
		EpisodeID:      id,
		ParticipantID:  h.pid,
		ConversationID: h.conv,
		StartTime:      start,
		EndTime:        end,
		LastActivity:   end.Add(-time.Minute),
		Status:         episode.StatusClosed,
		CreatedAt:      base,
		UpdatedAt:      base,
	}); err != nil {
		h.t.Fatalf("create episode: %v", err)
	}
	return id
}

func (h *harness) ledgerRecords() []*memory.TimelineRecord {
	recs, err := h.ledger.Window(context.Background(), h.pid, time.Time{}, time.Time{})
	if err != nil {
		h.t.Fatalf("window: %v", err)
	}
	return recs
}

func (h *harness) countType(rt memory.RecordType) int {
	n := 0
	for _, r := range h.ledgerRecords() {
		if r.RecordType == rt {
			n++
		}
	}
	return n
}

func (h *harness) active(ep uuid.UUID) consolidated.ConsolidatedMemory {
	h.t.Helper()
	cm, ok, err := h.cons.ActiveForEpisode(context.Background(), ep)
	if err != nil || !ok {
		h.t.Fatalf("active for episode: ok=%v err=%v", ok, err)
	}
	return cm
}

func TestClosedEpisodeConsolidates(t *testing.T) {
	h := newHarness(t, stubsum.New(), nil)
	h.appendTurn(0, "let's discuss the timeseries backbone")
	h.appendTurn(1, "we decided the timeline is the source of truth")
	ep := h.closedEpisode(0, 5)

	if err := h.daemon.ConsolidateEpisode(context.Background(), ep); err != nil {
		t.Fatalf("consolidate: %v", err)
	}
	if h.cons.Count() != 1 {
		t.Fatalf("consolidated count = %d, want 1", h.cons.Count())
	}
	cm := h.active(ep)
	if cm.Generation != 1 {
		t.Fatalf("generation = %d, want 1", cm.Generation)
	}
	if h.countType(memory.RecordTypeEpisodeSummary) != 1 {
		t.Fatalf("episode_summary records = %d, want 1", h.countType(memory.RecordTypeEpisodeSummary))
	}
	if h.countType(memory.RecordTypeConsolidatedMemory) != 1 {
		t.Fatalf("consolidated_memory_created records = %d, want 1", h.countType(memory.RecordTypeConsolidatedMemory))
	}
	// The projection points to a resolvable ledger summary record (the SOLE narrative home).
	res, err := h.ledger.Resolve(context.Background(), []memory.Anchor{cm.SummaryAnchor})
	if err != nil || res[0].Kind != memory.ResolveFound {
		t.Fatalf("summary anchor not resolvable: %+v err=%v", res, err)
	}
	if res[0].Record.Content == "" {
		t.Fatal("summary record has empty narrative")
	}
}

func TestUnchangedReConsolidateIsNoop(t *testing.T) {
	h := newHarness(t, stubsum.New(), nil)
	h.appendTurn(0, "alpha")
	ep := h.closedEpisode(0, 5)
	mustConsolidate(t, h, ep)
	mustConsolidate(t, h, ep) // unchanged: signature match → no-op

	if h.cons.Count() != 1 {
		t.Fatalf("count = %d after unchanged re-consolidate, want 1", h.cons.Count())
	}
	if g := h.active(ep).Generation; g != 1 {
		t.Fatalf("generation = %d, want 1 (no spurious bump)", g)
	}
}

func TestChangeAdvancesGeneration(t *testing.T) {
	h := newHarness(t, stubsum.New(), nil)
	h.appendTurn(0, "alpha")
	ep := h.closedEpisode(0, 10)
	mustConsolidate(t, h, ep)
	gen1 := h.active(ep)

	// A new turn within the span changes the content signature.
	h.appendTurn(2, "beta added later")
	mustConsolidate(t, h, ep)

	gen2 := h.active(ep)
	if gen2.Generation != 2 {
		t.Fatalf("generation = %d, want 2", gen2.Generation)
	}
	if gen2.ContentSignature == gen1.ContentSignature {
		t.Fatal("signature unchanged after adding a turn")
	}
	if h.cons.Count() != 2 {
		t.Fatalf("count = %d, want 2 (gen1 superseded, gen2 active)", h.cons.Count())
	}
	if h.cons.ActiveCountForEpisode(ep) != 1 {
		t.Fatalf("active count = %d, want 1", h.cons.ActiveCountForEpisode(ep))
	}
}

// TestRevertMonotonic is the §13/B2 regression at the daemon level: reverting content (via
// a boundary move that excludes the added turn) must produce a FRESH generation, not
// resurrect the superseded gen1 row.
func TestRevertMonotonic(t *testing.T) {
	h := newHarness(t, stubsum.New(), nil)
	h.appendTurn(0, "alpha") // the only turn; nothing in [5,10)
	ep := h.closedEpisode(0, 10)
	mustConsolidate(t, h, ep)
	gen1ID := h.active(ep).ConsolidatedMemoryID
	gen1Sig := h.active(ep).ContentSignature

	// Shrink the boundary to [0,5): same members (just alpha) but different bounds → a new
	// signature, gen2.
	if err := h.daemon.MoveBoundary(context.Background(), ep, episode.Boundary{
		StartTime: base, EndTime: base.Add(5 * time.Minute),
	}); err != nil {
		t.Fatalf("move boundary shrink: %v", err)
	}

	// Restore the boundary to [0,10): the content_version RECURS (same members + bounds as
	// gen1), so its signature equals gen1's — yet it must be a FRESH generation, never a
	// resurrected gen1 id (§13/B2).
	if err := h.daemon.MoveBoundary(context.Background(), ep, episode.Boundary{
		StartTime: base, EndTime: base.Add(10 * time.Minute),
	}); err != nil {
		t.Fatalf("move boundary restore: %v", err)
	}

	gen3 := h.active(ep)
	if gen3.Generation != 3 {
		t.Fatalf("generation = %d, want 3 after revert", gen3.Generation)
	}
	if gen3.ConsolidatedMemoryID == gen1ID {
		t.Fatal("revert RESURRECTED gen1 id — must be a fresh generation (§13/B2)")
	}
	if gen3.ContentSignature != gen1Sig {
		t.Fatalf("reverted signature = %q, want gen1 signature %q", gen3.ContentSignature, gen1Sig)
	}
	if h.cons.ActiveCountForEpisode(ep) != 1 {
		t.Fatalf("active count = %d, want exactly 1", h.cons.ActiveCountForEpisode(ep))
	}
	// gen1 stays superseded — never resurrected.
	for _, row := range h.cons.All() {
		if row.ConsolidatedMemoryID == gen1ID && row.Status != consolidated.StatusSuperseded {
			t.Fatalf("gen1 status = %q, want superseded", row.Status)
		}
	}
}

// flakyStore fails WriteConsolidation on its first call, simulating a crash between the
// ledger append and the projection tx.
type flakyStore struct {
	consolidated.Store
	calls int
}

func (f *flakyStore) WriteConsolidation(ctx context.Context, cm consolidated.ConsolidatedMemory, ev []enrichment.GraphSyncEvent) error {
	f.calls++
	if f.calls == 1 {
		return errors.New("simulated crash before projection commit")
	}
	return f.Store.WriteConsolidation(ctx, cm, ev)
}

// driftSummarizer returns a DIFFERENT narrative each call (non-deterministic model).
type driftSummarizer struct {
	mu    sync.Mutex
	calls int
}

func (d *driftSummarizer) Version() string { return "drift" }
func (d *driftSummarizer) Summarize(ctx context.Context, in consolidated.SummarizerInput) (consolidated.Summary, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls++
	return consolidated.Summary{Text: "summary-version-" + string(rune('0'+d.calls)), RetentionTier: consolidated.TierRecent}, nil
}

// TestSplitBrainHeal is the §13/B4 regression: after a crash between the ledger append and
// the projection tx, a retry with a NON-deterministic summarizer must leave the projection
// pointing at the ORIGINAL ledger narrative (read-back), never the retry's fresh output.
func TestSplitBrainHeal(t *testing.T) {
	conMem := conmem.New()
	flaky := &flakyStore{Store: conMem}
	drift := &driftSummarizer{}
	h := newHarness(t, drift, flaky)
	h.cons = conMem // inspect the underlying store
	h.appendTurn(0, "alpha")
	ep := h.closedEpisode(0, 5)

	// 1st attempt: summarize -> S1, append ledger-first, projection FAILS.
	if err := h.daemon.ConsolidateEpisode(context.Background(), ep); err == nil {
		t.Fatal("expected first consolidate to fail (simulated crash)")
	}
	// 2nd attempt: summarize -> S2, append dedups to S1's record, projection succeeds.
	if err := h.daemon.ConsolidateEpisode(context.Background(), ep); err != nil {
		t.Fatalf("heal consolidate: %v", err)
	}

	cm := h.active(ep)
	res, err := h.ledger.Resolve(context.Background(), []memory.Anchor{cm.SummaryAnchor})
	if err != nil || res[0].Kind != memory.ResolveFound {
		t.Fatalf("summary not resolvable: %v", err)
	}
	if got := res[0].Record.Content; got != "summary-version-1" {
		t.Fatalf("projection summary = %q, want the original S1 'summary-version-1' (no split-brain)", got)
	}
	if h.countType(memory.RecordTypeEpisodeSummary) != 1 {
		t.Fatalf("episode_summary ledger records = %d, want 1 (idempotent append)", h.countType(memory.RecordTypeEpisodeSummary))
	}
}

// countingSummarizer counts Summarize calls.
type countingSummarizer struct {
	inner consolidated.Summarizer
	calls int
}

func (c *countingSummarizer) Version() string { return c.inner.Version() }
func (c *countingSummarizer) Summarize(ctx context.Context, in consolidated.SummarizerInput) (consolidated.Summary, error) {
	c.calls++
	return c.inner.Summarize(ctx, in)
}

// TestStatusExcludedNoRerun is the §13/M8 regression: an open→closed flip with identical
// content must NOT re-run the model (status is excluded from the content signature).
func TestStatusExcludedNoRerun(t *testing.T) {
	counting := &countingSummarizer{inner: stubsum.New()}
	h := newHarness(t, counting, nil)
	h.appendTurn(0, "alpha")

	// An OPEN episode idle past the watermark (so the soft-close gate admits it).
	id := uuid.New()
	if err := h.eps.Create(context.Background(), &episode.Episode{
		EpisodeID: id, ParticipantID: h.pid, ConversationID: h.conv,
		StartTime: base, EndTime: memory.MaxTime, LastActivity: base.Add(time.Minute),
		Status: episode.StatusOpen, CreatedAt: base, UpdatedAt: base,
	}); err != nil {
		t.Fatalf("create open episode: %v", err)
	}
	mustConsolidate(t, h, id)
	if counting.calls != 1 {
		t.Fatalf("summarizer calls = %d after first consolidate, want 1", counting.calls)
	}

	// Close the episode with identical content. The consolidation span is bounded at the
	// soft-close edge (last_activity + 1µs) for BOTH the open and the closed state, so only
	// `status` differs — which is excluded from the signature. The model must NOT re-run.
	ep, _, _ := h.eps.Get(context.Background(), id)
	ep.Status = episode.StatusClosed
	ep.EndTime = ep.LastActivity.Add(time.Microsecond) // matches CloseIdle's collapse
	if err := h.eps.Update(context.Background(), ep); err != nil {
		t.Fatalf("close episode: %v", err)
	}
	mustConsolidate(t, h, id)
	if counting.calls != 1 {
		t.Fatalf("summarizer calls = %d after open→closed flip, want 1 (status excluded, §13/M8)", counting.calls)
	}
	if g := h.active(id).Generation; g != 1 {
		t.Fatalf("generation = %d after pure status flip, want 1 (no re-consolidation)", g)
	}
}

func TestPivotalFlagged(t *testing.T) {
	h := newHarness(t, stubsum.New(), nil)
	plain := h.appendTurn(0, "some ordinary chatter")
	pivot := h.appendTurn(1, "we decided to use the timeline as the backbone")
	ep := h.closedEpisode(0, 5)
	mustConsolidate(t, h, ep)

	cm := h.active(ep)
	if !containsAnchor(cm.PivotalAnchors, pivot) {
		t.Fatalf("pivotal anchors %+v missing the decision turn %s", cm.PivotalAnchors, pivot.RecordID)
	}
	if containsAnchor(cm.PivotalAnchors, plain) {
		t.Fatal("plain chatter turn wrongly flagged pivotal")
	}
}

// TestReconcileFlagsOrphan is the §13/M2 regression: an abandoned-generation episode_summary
// record (no projection row) is flagged by the ledger→projection reconciliation, while the
// active generation's summary record is not.
func TestReconcileFlagsOrphan(t *testing.T) {
	h := newHarness(t, stubsum.New(), nil)
	h.appendTurn(0, "alpha")
	ep := h.closedEpisode(0, 10)
	mustConsolidate(t, h, ep)
	activeSummary := h.active(ep).SummaryAnchor

	// Inject an abandoned episode_summary record in the span (no projection references it).
	epID := ep
	orphan, err := h.ledger.Append(context.Background(), &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: base.Add(3 * time.Minute),
		ParticipantID:  h.pid,
		ConversationID: h.conv,
		EpisodeID:      &epID,
		RecordType:     memory.RecordTypeEpisodeSummary,
		Content:        "abandoned generation summary",
		IdempotencyKey: "orphan-summary",
	})
	if err != nil {
		t.Fatalf("append orphan: %v", err)
	}

	orphans, err := h.daemon.Reconcile(context.Background(), ep)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if !containsAnchor(orphans, orphan) {
		t.Fatalf("reconcile orphans %+v missing the abandoned summary %s", orphans, orphan.RecordID)
	}
	if containsAnchor(orphans, activeSummary) {
		t.Fatal("reconcile wrongly flagged the active summary as an orphan")
	}
}

// TestBoundaryMoveNoLedgerMutation is the §13/B3 regression: a boundary move is a pure
// episodes update — existing ledger records are untouched (no mutation); a synthetic record
// that leaves the span gets an append-only episode_reassigned audit.
func TestBoundaryMoveNoLedgerMutation(t *testing.T) {
	h := newHarness(t, stubsum.New(), nil)
	h.appendTurn(0, "alpha")
	keepTurn := h.appendTurn(1, "beta")
	// A synthetic causal_link_created stamped into the episode at minute 8 (will leave span).
	epID := h.closedEpisode(0, 10)
	synthAnchor, err := h.ledger.Append(context.Background(), &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: base.Add(8 * time.Minute),
		ParticipantID:  h.pid,
		ConversationID: h.conv,
		EpisodeID:      &epID,
		RecordType:     memory.RecordTypeCausalLink,
		Content:        "link",
		IdempotencyKey: "synth-link",
	})
	if err != nil {
		t.Fatalf("append synthetic: %v", err)
	}
	mustConsolidate(t, h, epID)
	before := snapshotContents(h.ledgerRecords())

	// Move boundary to [0,2): the minute-8 synthetic leaves the span.
	if err := h.daemon.MoveBoundary(context.Background(), epID, episode.Boundary{
		StartTime: base, EndTime: base.Add(2 * time.Minute),
	}); err != nil {
		t.Fatalf("move boundary: %v", err)
	}

	// Existing records are byte-for-byte unchanged (no ledger mutation).
	after := snapshotContents(h.ledgerRecords())
	for id, content := range before {
		if after[id] != content {
			t.Fatalf("ledger record %s mutated by boundary move: %q -> %q", id, content, after[id])
		}
	}
	// The kept turn is still resolvable unchanged.
	if res, _ := h.ledger.Resolve(context.Background(), []memory.Anchor{keepTurn}); res[0].Kind != memory.ResolveFound {
		t.Fatal("kept turn no longer resolvable after move")
	}
	// An episode_reassigned audit was appended for the synthetic that left the span.
	if h.countType(memory.RecordTypeEpisodeReassigned) < 1 {
		t.Fatal("no episode_reassigned audit appended for the departed synthetic")
	}
	_ = synthAnchor
}

// --- helpers ---

func mustConsolidate(t *testing.T, h *harness, ep uuid.UUID) {
	t.Helper()
	if err := h.daemon.ConsolidateEpisode(context.Background(), ep); err != nil {
		t.Fatalf("consolidate: %v", err)
	}
}

func containsAnchor(as []memory.Anchor, a memory.Anchor) bool {
	for _, x := range as {
		if x.RecordID == a.RecordID {
			return true
		}
	}
	return false
}

func snapshotContents(recs []*memory.TimelineRecord) map[uuid.UUID]string {
	m := make(map[uuid.UUID]string, len(recs))
	for _, r := range recs {
		m[r.RecordID] = string(r.RecordType) + ":" + r.Content
	}
	return m
}
