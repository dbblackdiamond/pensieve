package retrieval_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
	metamem "github.com/dbblackdiamond/pensieve/internal/repo/meta/mem"
	"github.com/dbblackdiamond/pensieve/internal/retrieval"
)

// keepingLedger simulates the sqlledger retention model: a tombstoned record STAYS in the
// scan results (the physical row is not removed) but Resolve reports it Tombstoned. The mem
// ledger instead deletes on tombstone, so this fake is needed to exercise the §13/M4 scan
// branch that the mem adapter masks.
type keepingLedger struct {
	recs map[memory.Anchor]*memory.TimelineRecord
	tomb map[memory.Anchor]string
	pid  uuid.UUID
}

func (l *keepingLedger) Resolve(_ context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error) {
	out := make([]memory.ResolveResult, len(anchors))
	for i, a := range anchors {
		r := memory.ResolveResult{Anchor: a, Kind: memory.ResolveMissing}
		if tier, ok := l.tomb[a]; ok {
			r.Kind, r.Tier = memory.ResolveTombstoned, tier
		} else if rec, ok := l.recs[a]; ok {
			r.Kind, r.Record = memory.ResolveFound, rec
		}
		out[i] = r
	}
	return out, nil
}

func (l *keepingLedger) ordered() []*memory.TimelineRecord {
	var out []*memory.TimelineRecord
	for _, r := range l.recs {
		out = append(out, r)
	}
	// (ts, id) order
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && less(out[j], out[j-1]); j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func less(a, b *memory.TimelineRecord) bool {
	if !a.TimestampStart.Equal(b.TimestampStart) {
		return a.TimestampStart.Before(b.TimestampStart)
	}
	return a.RecordID.String() < b.RecordID.String()
}

func (l *keepingLedger) Window(_ context.Context, _ uuid.UUID, _, _ time.Time) ([]*memory.TimelineRecord, error) {
	return l.ordered(), nil
}
func (l *keepingLedger) Replay(_ context.Context, _, _ uuid.UUID, _, _ time.Time) ([]*memory.TimelineRecord, error) {
	return l.ordered(), nil
}
func (l *keepingLedger) Latest(_ context.Context, _ uuid.UUID, _ int) ([]*memory.TimelineRecord, error) {
	return l.ordered(), nil
}
func (l *keepingLedger) RangeAround(_ context.Context, _ memory.Anchor, _, _ int) ([]*memory.TimelineRecord, error) {
	return l.ordered(), nil
}

// TestTimelineWindowSurfacesTombstoned is the §13/M4 + B2 regression: a scan adapter that
// returns a tombstoned record must surface it as AbsentTombstoned (empty snippet,
// ResolveKind=Tombstoned), never as live content.
func TestTimelineWindowSurfacesTombstoned(t *testing.T) {
	ctx := context.Background()
	pid := uuid.New()
	base := time.Date(2026, 6, 26, 9, 0, 0, 0, time.UTC)
	live := memory.NewAnchor(uuid.New(), base)
	tiered := memory.NewAnchor(uuid.New(), base.Add(time.Minute))
	led := &keepingLedger{
		pid:  pid,
		recs: map[memory.Anchor]*memory.TimelineRecord{
			live:   {RecordID: live.RecordID, TimestampStart: base, ParticipantID: pid, RecordType: memory.RecordTypeRawTurn, Content: "live"},
			tiered: {RecordID: tiered.RecordID, TimestampStart: base.Add(time.Minute), ParticipantID: pid, RecordType: memory.RecordTypeRawTurn, Content: "SHOULD NOT LEAK"},
		},
		tomb: map[memory.Anchor]string{tiered: "old"},
	}
	procs := metamem.New()
	_ = procs.InitProcessing(ctx, live, meta.PriorityNormal)
	_ = procs.InitProcessing(ctx, tiered, meta.PriorityNormal)

	ret := retrieval.New(retrieval.Config{Timeline: led, Proc: procs})
	page, err := ret.TimelineWindow(ctx, pid, time.Time{}, time.Time{}, 10, "")
	if err != nil {
		t.Fatalf("timeline window: %v", err)
	}
	if len(page.Evidence) != 2 {
		t.Fatalf("evidence = %d, want 2 (tombstoned still surfaced)", len(page.Evidence))
	}
	for _, ev := range page.Evidence {
		if ev.Anchor == tiered {
			if ev.ResolveKind != memory.ResolveTombstoned {
				t.Fatalf("tiered record ResolveKind = %v, want Tombstoned", ev.ResolveKind)
			}
			if ev.Snippet != "" {
				t.Fatalf("tiered record leaked content %q (want empty)", ev.Snippet)
			}
		}
		if ev.Anchor == live && ev.Snippet != "live" {
			t.Fatalf("live record snippet = %q, want 'live'", ev.Snippet)
		}
	}
}
