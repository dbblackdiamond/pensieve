package consolidated_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/consolidated"
	"github.com/dbblackdiamond/pensieve/internal/memory"
)

// stubParticipation is a configurable participation index for the eligibility tests.
type stubParticipation struct {
	pivotal map[uuid.UUID]bool
	target  map[uuid.UUID]bool
	evid    map[uuid.UUID]bool
}

func (s *stubParticipation) IsPivotal(_ context.Context, a memory.Anchor) (bool, error) {
	return s.pivotal[a.RecordID], nil
}
func (s *stubParticipation) IsTarget(_ context.Context, a memory.Anchor) (bool, error) {
	return s.target[a.RecordID], nil
}
func (s *stubParticipation) HasActiveBySource(_ context.Context, a memory.Anchor) (bool, error) {
	return s.evid[a.RecordID], nil
}

func TestRetentionTierForAge(t *testing.T) {
	medium, old := 7*24*time.Hour, 30*24*time.Hour
	cases := []struct {
		age  time.Duration
		want consolidated.RetentionTier
	}{
		{1 * time.Hour, consolidated.TierRecent},
		{10 * 24 * time.Hour, consolidated.TierMedium},
		{40 * 24 * time.Hour, consolidated.TierOld},
	}
	for _, c := range cases {
		if got := consolidated.RetentionTierForAge(c.age, medium, old); got != c.want {
			t.Fatalf("age %v -> %q, want %q", c.age, got, c.want)
		}
	}
}

// TestTombstoneEligibilityGlobal is the §13/M4 regression: a globally-non-participating raw
// turn is tombstone-eligible (and gets tiered, never deleted — Resolve returns Tombstoned),
// while a pivotal / causal-target / assertion-evidence turn is NOT eligible.
func TestTombstoneEligibilityGlobal(t *testing.T) {
	ledger := newLedger()
	part := &stubParticipation{
		pivotal: map[uuid.UUID]bool{},
		target:  map[uuid.UUID]bool{},
		evid:    map[uuid.UUID]bool{},
	}
	ret := consolidated.NewRetention(part, part, part, ledger)
	ctx := context.Background()

	eligible := ledger.put("eligible")
	pivotal := ledger.put("pivotal")
	target := ledger.put("causal-target")
	evidence := ledger.put("assertion-evidence")
	part.pivotal[pivotal.RecordID] = true
	part.target[target.RecordID] = true
	part.evid[evidence.RecordID] = true

	for _, tc := range []struct {
		name     string
		anchor   memory.Anchor
		eligible bool
	}{
		{"non-participating", eligible, true},
		{"pivotal-anywhere", pivotal, false},
		{"causal-target", target, false},
		{"assertion-evidence", evidence, false},
	} {
		got, err := ret.Eligible(ctx, tc.anchor)
		if err != nil {
			t.Fatalf("%s: eligible err %v", tc.name, err)
		}
		if got != tc.eligible {
			t.Fatalf("%s: eligible=%v, want %v", tc.name, got, tc.eligible)
		}
	}

	// Tombstone the eligible turn → tiered, never deleted (Resolve returns Tombstoned).
	tiered, err := ret.Tombstone(ctx, eligible, consolidated.TierOld)
	if err != nil || !tiered {
		t.Fatalf("tombstone eligible: tiered=%v err=%v", tiered, err)
	}
	res, _ := ledger.Resolve(ctx, []memory.Anchor{eligible})
	if res[0].Kind != memory.ResolveTombstoned {
		t.Fatalf("eligible turn resolve = %v, want Tombstoned (never deleted)", res[0].Kind)
	}
	if res[0].Tier != string(consolidated.TierOld) {
		t.Fatalf("tombstone tier = %q, want old", res[0].Tier)
	}

	// A load-bearing turn is left intact (not tombstoned).
	tiered, err = ret.Tombstone(ctx, pivotal, consolidated.TierOld)
	if err != nil || tiered {
		t.Fatalf("pivotal turn wrongly tombstoned: tiered=%v err=%v", tiered, err)
	}
	res, _ = ledger.Resolve(ctx, []memory.Anchor{pivotal})
	if res[0].Kind != memory.ResolveFound {
		t.Fatalf("pivotal turn resolve = %v, want Found (untouched)", res[0].Kind)
	}
}

// tombLedger is a tiny in-memory ledger that supports put + Resolve + Tombstone, enough for
// the retention test without standing up the full mem adapter.
type tombLedger struct {
	recs map[memory.Anchor]string
	tomb map[memory.Anchor]string
	base time.Time
	seq  int
}

func newLedger() *tombLedger {
	return &tombLedger{recs: map[memory.Anchor]string{}, tomb: map[memory.Anchor]string{}, base: base}
}

func (l *tombLedger) put(content string) memory.Anchor {
	l.seq++
	a := memory.NewAnchor(uuid.New(), l.base.Add(time.Duration(l.seq)*time.Minute))
	l.recs[a] = content
	return a
}

func (l *tombLedger) Resolve(_ context.Context, anchors []memory.Anchor) ([]memory.ResolveResult, error) {
	out := make([]memory.ResolveResult, len(anchors))
	for i, a := range anchors {
		r := memory.ResolveResult{Anchor: a, Kind: memory.ResolveMissing}
		if tier, ok := l.tomb[a]; ok {
			r.Kind, r.Tier = memory.ResolveTombstoned, tier
		} else if _, ok := l.recs[a]; ok {
			r.Kind = memory.ResolveFound
		}
		out[i] = r
	}
	return out, nil
}

func (l *tombLedger) Tombstone(_ context.Context, anchor memory.Anchor, tier string) error {
	l.tomb[anchor] = tier
	delete(l.recs, anchor)
	return nil
}
