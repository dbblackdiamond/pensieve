// Package assertiontest provides the shared belief.Store (AssertionStore) contract
// suite, run against every adapter (mem, postgres). It pins the Phase-4 bi-temporal
// invariants: supersession never deletes, content is never mutated in place, ids are
// deterministic (re-drive is a no-op), and current/historical/bi-temporal reads
// diverge correctly.
package assertiontest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbblackdiamond/pensieve/internal/belief"
	"github.com/dbblackdiamond/pensieve/internal/memory"
	"github.com/dbblackdiamond/pensieve/internal/meta"
)

// Backend bundles the store under test, the meta.Store it flips belief_status into,
// and count inspectors.
type Backend struct {
	Store          belief.Store
	Meta           meta.Store
	AssertionCount func() int
	RevisionCount  func() int
}

var base = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

// RunSuite executes the contract against a backend factory.
func RunSuite(t *testing.T, newBackend func(t *testing.T) Backend) {
	t.Run("PromoteThenCompleteFlipsStatusAndReadsCurrent", func(t *testing.T) { testPromote(t, newBackend(t)) })
	t.Run("PromoteIsIdempotent", func(t *testing.T) { testPromoteIdempotent(t, newBackend(t)) })
	t.Run("SupersedeNeverDeletes", func(t *testing.T) { testSupersede(t, newBackend(t)) })
	t.Run("CurrentVsHistoricalDivergence", func(t *testing.T) { testDivergence(t, newBackend(t)) })
	t.Run("BiTemporalAsKnownAt", func(t *testing.T) { testBiTemporal(t, newBackend(t)) })
}

func testPromote(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	src := anchorAt(b, t, 0)
	a := mkAssertion(pid, src, "user", "lives_in", "Paris", base)
	rev := mkRevision(a, belief.ChangeCreated, "", belief.StatusActive, base)

	if err := b.Store.PromoteClaim(ctx, a, rev, nil); err != nil {
		t.Fatalf("promote: %v", err)
	}
	// PromoteClaim does NOT flip status; CompleteBelief (called once per record) does.
	if st := statusOf(t, b, src); st != meta.StatusPending {
		t.Fatalf("belief_status after promote = %q, want still pending (CompleteBelief owns it)", st)
	}
	if err := b.Store.CompleteBelief(ctx, src); err != nil {
		t.Fatalf("complete belief: %v", err)
	}
	if st := statusOf(t, b, src); st != meta.StatusDone {
		t.Fatalf("belief_status after complete = %q, want done", st)
	}
	cur, err := b.Store.Current(ctx, pid, "user")
	if err != nil {
		t.Fatalf("current: %v", err)
	}
	if len(cur) != 1 || cur[0].Object != "Paris" {
		t.Fatalf("current = %+v, want [lives_in Paris]", cur)
	}
}

func testPromoteIdempotent(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	src := anchorAt(b, t, 0)
	a := mkAssertion(pid, src, "user", "lives_in", "Paris", base)
	rev := mkRevision(a, belief.ChangeCreated, "", belief.StatusActive, base)

	_ = b.Store.PromoteClaim(ctx, a, rev, nil)
	_ = b.Store.PromoteClaim(ctx, a, rev, nil) // re-drive
	if n := b.AssertionCount(); n != 1 {
		t.Fatalf("re-promote left %d assertions, want 1", n)
	}
	if n := b.RevisionCount(); n != 1 {
		t.Fatalf("re-promote left %d revisions, want 1", n)
	}
}

func testSupersede(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	// Old belief: user lives_in Paris, valid from t0.
	src1 := anchorAt(b, t, 0)
	old := mkAssertion(pid, src1, "user", "lives_in", "Paris", base)
	_ = b.Store.PromoteClaim(ctx, old, mkRevision(old, belief.ChangeCreated, "", belief.StatusActive, base), nil)

	// New belief at t2: user lives_in Lyon. decision_time = t2.
	t2 := base.Add(2 * time.Hour)
	src2 := anchorAt(b, t, 120)
	newA := mkAssertion(pid, src2, "user", "lives_in", "Lyon", t2)
	rev := mkRevisionSuperseded(old, newA, t2)
	if err := b.Store.Supersede(ctx, old.ClaimID, t2, newA, rev, nil); err != nil {
		t.Fatalf("supersede: %v", err)
	}

	// Old row still exists (never deleted), now superseded, valid_until closed at t2.
	if n := b.AssertionCount(); n != 2 {
		t.Fatalf("after supersede %d assertions, want 2 (old kept)", n)
	}
	cur, _ := b.Store.Current(ctx, pid, "user")
	if len(cur) != 1 || cur[0].Object != "Lyon" {
		t.Fatalf("current after supersede = %+v, want [Lyon]", cur)
	}
}

// testDivergence is the headline bi-temporal test: current returns the new belief,
// historical-as-of-T (T inside the old valid interval) returns the OLD one — read
// off the immutable rows, with no log fallback.
func testDivergence(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	src1 := anchorAt(b, t, 0)
	old := mkAssertion(pid, src1, "user", "lives_in", "Paris", base)
	_ = b.Store.PromoteClaim(ctx, old, mkRevision(old, belief.ChangeCreated, "", belief.StatusActive, base), nil)

	t2 := base.Add(2 * time.Hour)
	src2 := anchorAt(b, t, 120)
	newA := mkAssertion(pid, src2, "user", "lives_in", "Lyon", t2)
	_ = b.Store.Supersede(ctx, old.ClaimID, t2, newA, mkRevisionSuperseded(old, newA, t2), nil)

	// As of T1 (inside the old interval): Paris.
	t1 := base.Add(time.Hour)
	hist, err := b.Store.AsOfValidTime(ctx, pid, "user", t1)
	if err != nil {
		t.Fatalf("as-of: %v", err)
	}
	if len(hist) != 1 || hist[0].Object != "Paris" {
		t.Fatalf("as-of T1 = %+v, want [Paris]", hist)
	}
	// As of T3 (after supersession): Lyon.
	t3 := base.Add(3 * time.Hour)
	hist, _ = b.Store.AsOfValidTime(ctx, pid, "user", t3)
	if len(hist) != 1 || hist[0].Object != "Lyon" {
		t.Fatalf("as-of T3 = %+v, want [Lyon]", hist)
	}
}

// testBiTemporal checks AsKnownAt replays only revisions decided at/<= K — answering
// "what we believed at T1, before the T2 correction was known".
func testBiTemporal(t *testing.T, b Backend) {
	ctx := context.Background()
	pid := uuid.New()
	src1 := anchorAt(b, t, 0)
	old := mkAssertion(pid, src1, "user", "lives_in", "Paris", base)
	_ = b.Store.PromoteClaim(ctx, old, mkRevision(old, belief.ChangeCreated, "", belief.StatusActive, base), nil)

	t2 := base.Add(2 * time.Hour)
	src2 := anchorAt(b, t, 120)
	newA := mkAssertion(pid, src2, "user", "lives_in", "Lyon", t2)
	_ = b.Store.Supersede(ctx, old.ClaimID, t2, newA, mkRevisionSuperseded(old, newA, t2), nil)

	// Known at t1 (before the t2 correction): only the 'created' Paris revision.
	t1 := base.Add(time.Hour)
	revs, err := b.Store.AsKnownAt(ctx, pid, "user", t1)
	if err != nil {
		t.Fatalf("as-known-at: %v", err)
	}
	if len(revs) != 1 || revs[0].Object != "Paris" {
		t.Fatalf("as-known-at t1 = %+v, want [created Paris]", revs)
	}
	// Known at t3: both revisions.
	t3 := base.Add(3 * time.Hour)
	revs, _ = b.Store.AsKnownAt(ctx, pid, "user", t3)
	if len(revs) != 2 {
		t.Fatalf("as-known-at t3 = %d revisions, want 2", len(revs))
	}
}

// --- helpers ---

func mkAssertion(pid uuid.UUID, src memory.Anchor, subj, pred, obj string, validFrom time.Time) belief.Assertion {
	return belief.Assertion{
		ClaimID:       belief.DeterministicClaimID(pid, subj, pred, obj, src),
		Source:        src,
		ParticipantID: pid,
		Subject:       subj,
		Predicate:     pred,
		Object:        obj,
		Confidence:    0.9,
		ValidFrom:     validFrom,
		ValidUntil:    memory.MaxTime,
		Status:        belief.StatusActive,
		CreatedAt:     validFrom,
	}
}

func mkRevision(a belief.Assertion, ct belief.ChangeType, prior, next belief.Status, decision time.Time) belief.Revision {
	return belief.Revision{
		RevisionID:     belief.DeterministicRevisionID(a.ClaimID, uuid.Nil, ct),
		ClaimID:        a.ClaimID,
		ParticipantID:  a.ParticipantID,
		Subject:        a.Subject,
		Predicate:      a.Predicate,
		Object:         a.Object,
		ChangeType:     ct,
		PriorStatus:    prior,
		NewStatus:      next,
		ValidFrom:      a.ValidFrom,
		ValidUntil:     a.ValidUntil,
		DecisionTime:   decision,
		EvidenceAnchor: a.Source,
		Confidence:     a.Confidence,
		CreatedAt:      decision,
	}
}

// mkRevisionSuperseded builds the 'superseded' revision for the OLD assertion,
// snapshotting the old content and stamping the new claim as superseding.
func mkRevisionSuperseded(old, newA belief.Assertion, decision time.Time) belief.Revision {
	return belief.Revision{
		RevisionID:     belief.DeterministicRevisionID(old.ClaimID, newA.ClaimID, belief.ChangeSuperseded),
		ClaimID:        old.ClaimID,
		ParticipantID:  old.ParticipantID,
		Subject:        old.Subject,
		Predicate:      old.Predicate,
		Object:         old.Object, // content snapshot AS OF this change (the OLD value)
		ChangeType:     belief.ChangeSuperseded,
		PriorStatus:    belief.StatusActive,
		NewStatus:      belief.StatusSuperseded,
		ValidFrom:      old.ValidFrom,
		ValidUntil:     decision,
		DecisionTime:   decision,
		EvidenceAnchor: newA.Source,
		Confidence:     old.Confidence,
		CreatedAt:      decision,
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

func statusOf(t *testing.T, b Backend, a memory.Anchor) meta.StageStatus {
	t.Helper()
	got, err := b.Meta.GetProcessingState(context.Background(), []memory.Anchor{a})
	if err != nil {
		t.Fatalf("get processing state: %v", err)
	}
	return got[a].BeliefStatus
}
