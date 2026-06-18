package episoded_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/episode"
	"github.com/dbblackdiamond/pensieve/internal/episoded"
	"github.com/dbblackdiamond/pensieve/internal/episoded/detector/rules"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	"github.com/dbblackdiamond/pensieve/internal/queue"
	epmem "github.com/dbblackdiamond/pensieve/internal/repo/episode/mem"
	memmeta "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	memledger "github.com/dbblackdiamond/pensieve/internal/repo/timeline/mem"
)

type harness struct {
	ledger *memledger.Store
	eps    *epmem.Store
	proc   *memmeta.Store
	d      *episoded.Daemon
	p, c   uuid.UUID
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	ledger := memledger.New()
	eps := epmem.New()
	proc := memmeta.New()
	d := episoded.New(episoded.Config{
		Resolver:    ledger,
		Ledger:      ledger,
		Episodes:    eps,
		Proc:        proc,
		Detector:    rules.New(),
		IdleTimeout: 30 * time.Minute,
		Clock:       func() time.Time { return time.Date(2026, 5, 11, 12, 0, 0, 0, time.UTC) },
	})
	return &harness{ledger: ledger, eps: eps, proc: proc, d: d, p: uuid.New(), c: uuid.New()}
}

// turn appends a raw turn at ts and runs it through one ProcessBatch.
func (h *harness) turn(t *testing.T, ts time.Time, content string) memory.Anchor {
	t.Helper()
	ctx := context.Background()
	rec := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: ts,
		ParticipantID:  h.p,
		ConversationID: h.c,
		RecordType:     memory.RecordTypeRawTurn,
		Role:           "user",
		Content:        content,
	}
	anchor, err := h.ledger.Append(ctx, rec)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := h.proc.InitProcessing(ctx, anchor, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	if err := h.d.ProcessBatch(ctx, []queue.EnrichmentTask{{Anchor: anchor}}); err != nil {
		t.Fatalf("process: %v", err)
	}
	return anchor
}

func (h *harness) openCount(t *testing.T) (open, total int) {
	t.Helper()
	ctx := context.Background()
	// Count via the ledger markers is indirect; inspect the store through Member at
	// far future (open) and the episode rows directly is not exposed, so we infer
	// from OpenEpisode + markers. Simpler: scan ledger markers.
	rows, err := h.ledger.Window(ctx, h.p, time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("window: %v", err)
	}
	starts := 0
	for _, r := range rows {
		if r.RecordType == memory.RecordTypeEpisodeStart {
			starts++
		}
	}
	_, ok, _ := h.eps.OpenEpisode(ctx, h.p, h.c)
	if ok {
		open = 1
	}
	return open, starts
}

func TestConversationStartOpensEpisode(t *testing.T) {
	h := newHarness(t)
	base := time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC)
	h.turn(t, base, "hello")

	open, starts := h.openCount(t)
	if open != 1 || starts != 1 {
		t.Fatalf("conversation start: open=%d starts=%d, want 1/1", open, starts)
	}
}

func TestWithinIdleExtendsSameEpisode(t *testing.T) {
	h := newHarness(t)
	base := time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC)
	h.turn(t, base, "let's discuss architecture")
	h.turn(t, base.Add(5*time.Minute), "more about architecture")

	_, starts := h.openCount(t)
	if starts != 1 {
		t.Fatalf("within-idle continuation created %d episodes, want 1", starts)
	}
	open, _, _ := h.eps.OpenEpisode(context.Background(), h.p, h.c)
	if !open.LastActivity.Equal(base.Add(5 * time.Minute)) {
		t.Fatalf("last_activity not advanced: %v", open.LastActivity)
	}
}

func TestTemporalGapStartsNewEpisode(t *testing.T) {
	h := newHarness(t)
	base := time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC)
	h.turn(t, base, "topic one")
	h.turn(t, base.Add(45*time.Minute), "much later, topic two") // gap > 30m

	open, starts := h.openCount(t)
	if starts != 2 {
		t.Fatalf("temporal gap created %d episodes, want 2", starts)
	}
	if open != 1 {
		t.Fatalf("want exactly one open episode after gap, got %d", open)
	}
	// The first episode must be closed at its last_activity (= base), with an end marker.
	rows, _ := h.ledger.Window(context.Background(), h.p, time.Time{}, time.Time{})
	ends := 0
	for _, r := range rows {
		if r.RecordType == memory.RecordTypeEpisodeEnd {
			ends++
			if !r.TimestampStart.Equal(base) {
				t.Fatalf("episode_end stamped at %v, want base %v", r.TimestampStart, base)
			}
		}
	}
	if ends != 1 {
		t.Fatalf("got %d episode_end markers, want 1", ends)
	}
}

func TestExplicitMarkerStartsNewEpisode(t *testing.T) {
	h := newHarness(t)
	base := time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC)
	h.turn(t, base, "discussing the design")
	h.turn(t, base.Add(2*time.Minute), "ok, let's switch topics to deployment") // within idle, but explicit

	_, starts := h.openCount(t)
	if starts != 2 {
		t.Fatalf("explicit marker created %d episodes, want 2", starts)
	}
}

func TestProcessIsIdempotent(t *testing.T) {
	h := newHarness(t)
	base := time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC)
	anchor := h.turn(t, base, "hello")

	// Re-process the same task: episode_status is done, so nothing changes.
	if err := h.d.ProcessBatch(context.Background(), []queue.EnrichmentTask{{Anchor: anchor}}); err != nil {
		t.Fatalf("reprocess: %v", err)
	}
	_, starts := h.openCount(t)
	if starts != 1 {
		t.Fatalf("idempotency: reprocess created %d episodes, want 1", starts)
	}
	ps, _ := h.proc.GetProcessingState(context.Background(), []memory.Anchor{anchor})
	if ps[anchor].EpisodeStatus != meta.StatusDone {
		t.Fatalf("episode_status = %v, want done", ps[anchor].EpisodeStatus)
	}
}

// A synthetic episode marker (not a raw turn) must be marked done without driving
// boundary detection or creating an episode.
func TestSyntheticRecordSkipped(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	episodeID := uuid.New()
	marker := &memory.TimelineRecord{
		RecordID:       uuid.New(),
		TimestampStart: time.Date(2026, 5, 11, 10, 0, 0, 0, time.UTC),
		ParticipantID:  h.p,
		ConversationID: h.c,
		EpisodeID:      &episodeID,
		RecordType:     memory.RecordTypeEpisodeStart,
	}
	anchor, err := h.ledger.Append(ctx, marker)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := h.proc.InitProcessing(ctx, anchor, meta.PriorityNormal); err != nil {
		t.Fatalf("init: %v", err)
	}
	if err := h.d.ProcessBatch(ctx, []queue.EnrichmentTask{{Anchor: anchor}}); err != nil {
		t.Fatalf("process: %v", err)
	}

	if _, ok, _ := h.eps.OpenEpisode(ctx, h.p, h.c); ok {
		t.Fatal("synthetic marker created an episode")
	}
	ps, _ := h.proc.GetProcessingState(ctx, []memory.Anchor{anchor})
	if ps[anchor].EpisodeStatus != meta.StatusDone {
		t.Fatalf("synthetic marker episode_status = %v, want done", ps[anchor].EpisodeStatus)
	}
}

func TestSweepIdleClosesOpenEpisode(t *testing.T) {
	h := newHarness(t)
	// A turn far in the past (clock is fixed at 12:00); its episode is idle.
	base := time.Date(2026, 5, 11, 9, 0, 0, 0, time.UTC)
	h.turn(t, base, "old conversation")

	n, err := h.d.SweepIdle(context.Background())
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if n != 1 {
		t.Fatalf("swept %d, want 1", n)
	}
	if _, ok, _ := h.eps.OpenEpisode(context.Background(), h.p, h.c); ok {
		t.Fatal("episode still open after soft-close sweep")
	}
	_ = episode.StatusClosed
}
