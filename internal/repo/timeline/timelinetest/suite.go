// Package timelinetest provides the shared TimelineStore contract suite. Every
// ledger adapter (mem, sqlite, timescaledb, questdb) runs the SAME suite, so the
// portability claim is verified by construction. Engine-backed adapters
// additionally assert partition pruning (see the integration tests).
package timelinetest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/timeline"
)

// Harness lets the suite build and "restart" the adapter under test.
type Harness interface {
	// New returns a fresh, empty store.
	New(t *testing.T) timeline.Store
	// Reopen returns a new store handle over the SAME underlying data as s,
	// simulating a process restart. In-memory adapters may return s unchanged.
	Reopen(t *testing.T, s timeline.Store) timeline.Store
}

// RunSuite executes the full TimelineStore contract against the harness.
func RunSuite(t *testing.T, h Harness) {
	t.Run("AppendResolveAndAnchorIdentity", func(t *testing.T) { testAppendResolve(t, h) })
	t.Run("SynchronousVisibility", func(t *testing.T) { testSyncVisibility(t, h) })
	t.Run("Idempotency", func(t *testing.T) { testIdempotency(t, h) })
	t.Run("IdempotencyAcrossRestart", func(t *testing.T) { testIdempotencyAcrossRestart(t, h) })
	t.Run("OrderedReplayWithTies", func(t *testing.T) { testOrderedReplay(t, h) })
	t.Run("ParticipantIsolation", func(t *testing.T) { testParticipantIsolation(t, h) })
	t.Run("HalfOpenBounds", func(t *testing.T) { testHalfOpenBounds(t, h) })
	t.Run("LatestN", func(t *testing.T) { testLatestN(t, h) })
	t.Run("RangeAround", func(t *testing.T) { testRangeAround(t, h) })
	t.Run("ResolveOutcomesAndAudit", func(t *testing.T) { testResolveOutcomesAndAudit(t, h) })
}

func testAppendResolve(t *testing.T, h Harness) {
	s := h.New(t)
	p, c := uuid.New(), uuid.New()

	r := rawTurn(p, c, baseTime, "")
	a := mustAppend(t, s, r)

	// The Anchor must be usable as a map key and equal across construction paths.
	if a != memory.NewAnchor(r.RecordID, baseTime) {
		t.Fatalf("anchor mismatch: append=%v constructed=%v", a, memory.NewAnchor(r.RecordID, baseTime))
	}
	seen := map[memory.Anchor]bool{a: true}
	if !seen[memory.NewAnchor(r.RecordID, baseTime)] {
		t.Fatal("Anchor failed as a map key")
	}

	res := mustResolve(t, s, []memory.Anchor{a})
	if res[0].Kind != memory.ResolveFound {
		t.Fatalf("resolve kind = %v, want Found", res[0].Kind)
	}
	if res[0].Record.RecordID != r.RecordID {
		t.Fatalf("resolved record_id = %v, want %v", res[0].Record.RecordID, r.RecordID)
	}
	if !res[0].Record.TimestampStart.Equal(baseTime) {
		t.Fatalf("resolved ts = %v, want %v", res[0].Record.TimestampStart, baseTime)
	}
}

func testSyncVisibility(t *testing.T, h Harness) {
	s := h.New(t)
	p, c := uuid.New(), uuid.New()
	a := mustAppend(t, s, rawTurn(p, c, baseTime, ""))
	// Immediately resolvable in the same session (fails on async ingest paths).
	res := mustResolve(t, s, []memory.Anchor{a})
	if res[0].Kind != memory.ResolveFound {
		t.Fatalf("record not visible immediately after Append: kind=%v", res[0].Kind)
	}
}

func testIdempotency(t *testing.T, h Harness) {
	s := h.New(t)
	p, c := uuid.New(), uuid.New()

	first := rawTurn(p, c, baseTime, "dup-key")
	a1 := mustAppend(t, s, first)

	dup := rawTurn(p, c, baseTime.Add(time.Second), "dup-key") // different record_id, same key
	a2 := mustAppend(t, s, dup)

	if a1 != a2 {
		t.Fatalf("idempotency: anchors differ %v != %v", a1, a2)
	}
	got := mustReplay(t, s, p, c)
	if len(got) != 1 {
		t.Fatalf("idempotency: %d rows, want 1", len(got))
	}
}

func testIdempotencyAcrossRestart(t *testing.T, h Harness) {
	s := h.New(t)
	p, c := uuid.New(), uuid.New()

	a1 := mustAppend(t, s, rawTurn(p, c, baseTime, "restart-key"))

	s2 := h.Reopen(t, s)
	a2 := mustAppend(t, s2, rawTurn(p, c, baseTime.Add(time.Second), "restart-key"))

	if a1 != a2 {
		t.Fatalf("idempotency across restart: anchors differ %v != %v", a1, a2)
	}
	if got := mustReplay(t, s2, p, c); len(got) != 1 {
		t.Fatalf("idempotency across restart: %d rows, want 1", len(got))
	}
}

func testOrderedReplay(t *testing.T, h Harness) {
	s := h.New(t)
	p, c := uuid.New(), uuid.New()

	// Append out of order; include a same-instant tie to exercise the (ts,id) order.
	t1 := baseTime.Add(2 * time.Minute)
	t2 := baseTime.Add(1 * time.Minute)
	tieA := rawTurn(p, c, baseTime, "")
	tieB := rawTurn(p, c, baseTime, "")
	mustAppend(t, s, rawTurn(p, c, t1, ""))
	mustAppend(t, s, rawTurn(p, c, t2, ""))
	mustAppend(t, s, tieA)
	mustAppend(t, s, tieB)

	got := mustReplay(t, s, p, c)
	if !isSortedByTotalOrder(got) {
		t.Fatalf("replay not in (timestamp_start, record_id) order: %v", tsList(got))
	}
	// The two same-instant records must order by record_id, deterministically.
	if got[0].TimestampStart.Equal(got[1].TimestampStart) {
		if got[0].RecordID.String() > got[1].RecordID.String() {
			t.Fatal("same-instant tie not broken by record_id ascending")
		}
	}
}

func testParticipantIsolation(t *testing.T, h Harness) {
	s := h.New(t)
	p1, p2, c := uuid.New(), uuid.New(), uuid.New()
	mustAppend(t, s, rawTurn(p1, c, baseTime, ""))
	mustAppend(t, s, rawTurn(p2, c, baseTime.Add(time.Minute), ""))

	for _, rec := range mustReplay(t, s, p1, c) {
		if rec.ParticipantID != p1 {
			t.Fatalf("replay leaked participant %v into p1's results", rec.ParticipantID)
		}
	}
	if got := mustWindow(t, s, p1); len(got) != 1 {
		t.Fatalf("window for p1 returned %d, want 1 (no cross-participant leak)", len(got))
	}
}

func testHalfOpenBounds(t *testing.T, h Harness) {
	ctx := context.Background()
	s := h.New(t)
	p, c := uuid.New(), uuid.New()
	t0 := baseTime
	t1 := baseTime.Add(time.Minute)
	t2 := baseTime.Add(2 * time.Minute)
	mustAppend(t, s, rawTurn(p, c, t0, ""))
	mustAppend(t, s, rawTurn(p, c, t1, ""))
	mustAppend(t, s, rawTurn(p, c, t2, ""))

	got, err := s.Replay(ctx, p, c, t0, t2) // [t0, t2): includes t0,t1; excludes t2
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("half-open [t0,t2) returned %d rows, want 2 (%v)", len(got), tsList(got))
	}
	if !got[0].TimestampStart.Equal(t0) || !got[1].TimestampStart.Equal(t1) {
		t.Fatalf("half-open bounds wrong: %v", tsList(got))
	}
}

func testLatestN(t *testing.T, h Harness) {
	ctx := context.Background()
	s := h.New(t)
	p, c := uuid.New(), uuid.New()
	for i := range 5 {
		mustAppend(t, s, rawTurn(p, c, baseTime.Add(time.Duration(i)*time.Minute), ""))
	}
	got, err := s.Latest(ctx, p, 3)
	if err != nil {
		t.Fatalf("latest: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("latest(3) returned %d", len(got))
	}
	// Newest first.
	if !got[0].TimestampStart.After(got[1].TimestampStart) || !got[1].TimestampStart.After(got[2].TimestampStart) {
		t.Fatalf("latest not newest-first: %v", tsList(got))
	}
	if !got[0].TimestampStart.Equal(baseTime.Add(4 * time.Minute)) {
		t.Fatalf("latest[0] = %v, want newest", got[0].TimestampStart)
	}
}

func testRangeAround(t *testing.T, h Harness) {
	ctx := context.Background()
	s := h.New(t)
	p, c := uuid.New(), uuid.New()
	var anchors []memory.Anchor
	for i := range 5 {
		anchors = append(anchors, mustAppend(t, s, rawTurn(p, c, baseTime.Add(time.Duration(i)*time.Minute), "")))
	}
	mid := anchors[2]
	got, err := s.RangeAround(ctx, mid, 1, 1)
	if err != nil {
		t.Fatalf("range around: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("rangeAround(1,1) returned %d, want 3", len(got))
	}
	if got[1].RecordID != mid.RecordID {
		t.Fatal("anchored record not centered / not included once")
	}
	if !isSortedByTotalOrder(got) {
		t.Fatalf("rangeAround not time-ordered: %v", tsList(got))
	}

	// Boundary cases: pivot at the start (no `before`), pivot at the end (no
	// `after`), zero radius (pivot only), and a radius larger than available.
	if got := mustRangeAround(t, s, anchors[0], 2, 1); len(got) != 2 || got[0].RecordID != anchors[0].RecordID {
		t.Fatalf("rangeAround at start: got %d, want pivot + 1 after", len(got))
	}
	if got := mustRangeAround(t, s, anchors[4], 1, 2); len(got) != 2 || got[1].RecordID != anchors[4].RecordID {
		t.Fatalf("rangeAround at end: got %d, want 1 before + pivot", len(got))
	}
	if got := mustRangeAround(t, s, mid, 0, 0); len(got) != 1 || got[0].RecordID != mid.RecordID {
		t.Fatalf("rangeAround(0,0) returned %d, want just the pivot", len(got))
	}
	if got := mustRangeAround(t, s, mid, 99, 99); len(got) != 5 {
		t.Fatalf("rangeAround with oversized radius returned %d, want all 5", len(got))
	}
}

func testResolveOutcomesAndAudit(t *testing.T, h Harness) {
	ctx := context.Background()
	s := h.New(t)
	tomb, ok := s.(timeline.Tombstoner)
	if !ok {
		t.Skip("adapter does not implement Tombstoner")
	}
	p, c := uuid.New(), uuid.New()

	now := baseTime.Add(48 * time.Hour)
	horizon := now.Add(-1 * time.Hour)
	horizonMicros := horizon.UTC().UnixMicro()

	found := mustAppend(t, s, rawTurn(p, c, now, ""))
	tombed := mustAppend(t, s, rawTurn(p, c, now.Add(time.Minute), ""))
	if err := tomb.Tombstone(ctx, tombed, "dropped"); err != nil {
		t.Fatalf("tombstone: %v", err)
	}
	belowMissing := memory.NewAnchor(uuid.New(), now.Add(-2*time.Hour)) // missing, below horizon
	aboveBogus := memory.NewAnchor(uuid.New(), now)                     // missing, above horizon -> orphan

	res := mustResolve(t, s, []memory.Anchor{found, tombed, belowMissing, aboveBogus})
	if res[0].Kind != memory.ResolveFound {
		t.Fatalf("found anchor: kind=%v", res[0].Kind)
	}
	if res[1].Kind != memory.ResolveTombstoned || res[1].Tier != "dropped" {
		t.Fatalf("tombstoned anchor: kind=%v tier=%q", res[1].Kind, res[1].Tier)
	}
	if res[2].Kind != memory.ResolveMissing || res[3].Kind != memory.ResolveMissing {
		t.Fatalf("missing anchors: %v %v", res[2].Kind, res[3].Kind)
	}

	orphans, err := timeline.Audit(ctx, s, []memory.Anchor{found, tombed, belowMissing, aboveBogus}, horizonMicros)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	if len(orphans) != 1 || orphans[0] != aboveBogus {
		t.Fatalf("audit orphans = %v, want exactly the above-horizon bogus anchor", orphans)
	}

	// A tombstoned anchor ABOVE the horizon is a legitimate retention event, not
	// an orphan: the auditor must not report it.
	aboveTomb := mustAppend(t, s, rawTurn(p, c, now.Add(2*time.Minute), ""))
	if err := tomb.Tombstone(ctx, aboveTomb, "archived"); err != nil {
		t.Fatalf("tombstone above horizon: %v", err)
	}
	orphans, err = timeline.Audit(ctx, s, []memory.Anchor{aboveTomb}, horizonMicros)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	if len(orphans) != 0 {
		t.Fatalf("audit flagged a tombstoned above-horizon anchor as orphan: %v", orphans)
	}

	// An empty tier is rejected.
	if err := tomb.Tombstone(ctx, found, ""); err == nil {
		t.Fatal("Tombstone with empty tier should error")
	}
}

func mustRangeAround(t *testing.T, s timeline.Store, a memory.Anchor, before, after int) []*memory.TimelineRecord {
	t.Helper()
	got, err := s.RangeAround(context.Background(), a, before, after)
	if err != nil {
		t.Fatalf("range around: %v", err)
	}
	return got
}

// --- helpers ---

// baseTime anchors the suite's records near the present, reflecting the fact that
// ingest server-stamps timestamp_start at receive time — so records always fall
// inside the adapter's now()-anchored idempotency dedup window. All assertions are
// relative to baseTime (ordering, counts), so they remain wall-clock independent.
var baseTime = time.Now().UTC().Truncate(time.Microsecond).Add(-10 * time.Minute)

func rawTurn(participant, conversation uuid.UUID, ts time.Time, key string) *memory.TimelineRecord {
	return &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: ts,
		ParticipantID:  participant,
		ConversationID: conversation,
		TurnID:         uuid.New(),
		RecordType:     memory.RecordTypeRawTurn,
		Role:           "user",
		Content:        "hello",
		IdempotencyKey: key,
	}
}

func mustAppend(t *testing.T, s timeline.Store, r *memory.TimelineRecord) memory.Anchor {
	t.Helper()
	a, err := s.Append(context.Background(), r)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	return a
}

func mustResolve(t *testing.T, s timeline.Store, anchors []memory.Anchor) []memory.ResolveResult {
	t.Helper()
	res, err := s.Resolve(context.Background(), anchors)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if len(res) != len(anchors) {
		t.Fatalf("resolve returned %d results for %d anchors", len(res), len(anchors))
	}
	return res
}

func mustReplay(t *testing.T, s timeline.Store, p, c uuid.UUID) []*memory.TimelineRecord {
	t.Helper()
	got, err := s.Replay(context.Background(), p, c, time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	return got
}

func mustWindow(t *testing.T, s timeline.Store, p uuid.UUID) []*memory.TimelineRecord {
	t.Helper()
	got, err := s.Window(context.Background(), p, time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("window: %v", err)
	}
	return got
}

func isSortedByTotalOrder(rs []*memory.TimelineRecord) bool {
	for i := 1; i < len(rs); i++ {
		prev, cur := rs[i-1], rs[i]
		if cur.TimestampStart.Before(prev.TimestampStart) {
			return false
		}
		if cur.TimestampStart.Equal(prev.TimestampStart) && cur.RecordID.String() < prev.RecordID.String() {
			return false
		}
	}
	return true
}

func tsList(rs []*memory.TimelineRecord) []time.Time {
	out := make([]time.Time, len(rs))
	for i, r := range rs {
		out[i] = r.TimestampStart
	}
	return out
}
